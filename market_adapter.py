"""只读 TqSdk 行情进程，通过独立的共享内存通道服务引擎。"""

import argparse
import asyncio
import json
import math
import os
import stat
import sys
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone

from etf_mom import portfolio
from etf_mom.market_store import SERIAL_LIMIT, TAILS, retention_limits
from etf_mom.project_config import (
    MARKET_CHECK_DEFAULTS,
    OPTION_DATA_DEFAULTS,
    merge_settings,
    pick_option_month,
    read_config,
    strategy_id,
    validate_option_data,
    warn_dependency_versions,
)
from etf_mom.shm_protocol import ShmRing, channels, usable_put_delta, valid_volume_multiple

MARKET_TZ = timezone(timedelta(hours=8))
EXCHANGE = {"SH": "SSE", "SHO": "SSE", "SZ": "SZSE", "SZO": "SZSE"}
BAR_SETTLE_SEC = 2  # 只用于部署自检的静态样本筛选
LIVE_COUNTS = {60: 512, 86400: 3}
QUOTE_HOLD_SEC = 5
GREEKS_BATCH_SIZE = 50
ARCHIVE_DELAYS = (30, 60, 120)
_OPTION_COLUMNS = {"instrument_id", "underlying_symbol", "option_class", "expired",
                   "exercise_year", "exercise_month", "strike_price", "last_exercise_datetime"}
_MARKET_DEFAULTS = {"TQ_AUTH_USER": "", "TQ_AUTH_PASSWORD": "",
                    "minute_history_days": 30, "daily_history_days": 365}


class MarketDataError(RuntimeError):
    """可直接报告的行情契约或预检错误。"""


def _parent_pipe(stdin):
    if stdin is None or not stdin.readable():
        raise MarketDataError("托管行情需要可读的父进程管道")
    fd = stdin.fileno()
    if not stat.S_ISFIFO(os.fstat(fd).st_mode):
        raise MarketDataError("托管行情的标准输入不是管道")
    return fd


def _watch_parent(fd, stopped, failures):
    try:
        while os.read(fd, 4096):
            continue
    except OSError as exc:
        failures.append(type(exc).__name__)
        print(f"[行情] 父进程管道读取失败 ({failures[-1]})", file=sys.stderr)
    finally:
        stopped.set()


def _require_columns(frame, required, operation):
    missing = required.difference(getattr(frame, "columns", ()))
    if missing:
        raise MarketDataError(f"{operation} 缺少字段 {', '.join(sorted(missing))}")


def _bar_serial(api, code, duration, count):
    frame = api.get_kline_serial(tq_symbol(code), duration, count)
    columns = {"datetime", "open", "high", "low", "close", "volume"}
    _require_columns(frame, columns, f"{code} {duration}s K 线")
    return frame


def _put_deltas(frame):
    _require_columns(frame, {"instrument_id", "option_class", "delta"}, "query_option_greeks")
    return {row.instrument_id: usable_put_delta(row.delta) for row in frame.itertuples(index=False)
            if row.option_class == "PUT"}


def load_tq_auth(config=None):
    """整对凭据从环境变量或本地文件读取，保留原始密码内容。"""
    keys = ("TQ_AUTH_USER", "TQ_AUTH_PASSWORD")
    user, password = (os.getenv(key, "") for key in keys)
    if user and password:
        return user, password
    if config is None:
        config = read_config()
    market = merge_settings(_MARKET_DEFAULTS, config["market"], "market")
    return market[keys[0]], market[keys[1]]


def _history_windows(config):
    market = merge_settings(_MARKET_DEFAULTS, config["market"], "market")
    try:
        days = (int(os.getenv("IM_MINUTE_HIST_DAYS", market["minute_history_days"])),
                int(os.getenv("IM_DAILY_HIST_DAYS", market["daily_history_days"])))
    except ValueError:
        raise ValueError("行情回补天数必须为正整数") from None
    if min(days) <= 0:
        raise ValueError("行情回补天数必须为正整数")
    return days


def tq_symbol(code):
    instrument, sep, suffix = str(code).partition(".")
    if not sep or suffix not in EXCHANGE or not instrument.isascii() or not instrument.isdigit():
        raise ValueError("无效的 QMT 行情代码")
    return f"{EXCHANGE[suffix]}.{instrument}"


def option_code(symbol):
    exchange, _, instrument = symbol.partition(".")
    if exchange not in ("SSE", "SZSE") or len(instrument) != 8 or not instrument.isdigit():
        raise ValueError("无效的 TqSdk ETF 期权代码")
    return f"{instrument}.{'SHO' if exchange == 'SSE' else 'SZO'}"


def _candle(source, period):
    """保留 SDK 原始 OHLCV，统一以北京时间结束时刻标记分钟线。"""
    try:
        start = int(source.datetime) // 1_000_000_000
        if start <= 0:
            return None
        stamp = datetime.fromtimestamp(start, MARKET_TZ)
        values = tuple(float(getattr(source, field)) for field in ("open", "high", "low", "close", "volume"))
    except (TypeError, ValueError, OverflowError, OSError, AttributeError):
        return None
    if any(not 0 < price < math.inf for price in values[:-1]) or not 0 <= values[-1] < math.inf:
        return None
    if period == 86400:
        end = stamp.replace(hour=15, minute=0, second=0, microsecond=0)
        label = end.strftime("%Y%m%d")
    else:
        minute = stamp.hour * 60 + stamp.minute
        if stamp.second or not (570 <= minute < 690 or 780 <= minute < 900):
            return None
        end = stamp + timedelta(minutes=1)
        label = end.strftime("%Y%m%d%H%M")
    return start, end.timestamp(), (label, *values)


def bar_row(row, duration, now):
    """部署预检读取静态样本；实时定稿由同标的后续柱确认。"""
    parsed = _candle(row, duration)
    if parsed is None or now < parsed[1] + BAR_SETTLE_SEC:
        return None
    row = parsed[2]
    return row if duration == 60 else (row[0], row[1], row[4])


def _history_rows(sources, period, now, start, end):
    today = datetime.fromtimestamp(now, MARKET_TZ).strftime("%Y%m%d")
    candles = [bar for source in sources if (bar := _candle(source, period)) and bar[0] <= now]
    latest = max((bar[0] for bar in candles), default=0)
    return [row for stamp, stop, row in candles
            if start <= row[0] <= end and stop <= now and (row[0][:8] < today or stamp < latest)]


BOOK_FIELDS = ("bid_price1", "ask_price1", "bid_volume1", "ask_volume1", "price_tick")


def _book_value(quote, name):
    try:
        value = float(getattr(quote, name))
    except (AttributeError, TypeError, ValueError, OverflowError):
        return 0.0
    return value if 0 < value < math.inf else 0.0


def quote_event(code, quote, now):
    try:
        source = datetime.fromisoformat(quote.datetime)
        stamp = (source if source.tzinfo else source.replace(tzinfo=MARKET_TZ)).timestamp()
        price = float(quote.last_price)
    except (AttributeError, TypeError, ValueError, OverflowError):
        return None
    if stamp > now or not 0 < price < math.inf:
        return None
    return {"t": "QUOTE", "code": code, "price": price, "source_at": stamp,
            **{name: _book_value(quote, name) for name in BOOK_FIELDS},
            "volume_multiple": valid_volume_multiple(getattr(quote, "volume_multiple", None))}


def option_query_args(command):
    month = command["month"]
    if not isinstance(month, str) or len(month) != 4 or not month.isdigit() or not 1 <= int(month[2:]) <= 12:
        raise ValueError("无效的到期月份")
    return (tq_symbol(command["underlying"]), {"C": "CALL", "P": "PUT"}[command["kind"]],
            2000 + int(month[:2]), int(month[2:]))


def option_rows(frame, underlying, kind, year, month):
    rows = {}
    for row in frame.itertuples(index=False):
        if (row.underlying_symbol != underlying or row.option_class != kind or row.expired
                or row.exercise_year != year or row.exercise_month != month):
            continue
        try:
            strike = float(row.strike_price)
            expiry = float(row.last_exercise_datetime)
            if not 0 < strike < math.inf or not 0 < expiry < math.inf:
                continue
            code = option_code(row.instrument_id)
            date = datetime.fromtimestamp(expiry, MARKET_TZ).strftime("%Y%m%d")
        except (TypeError, ValueError, OSError, OverflowError):
            continue
        rows[code] = {"code": code, "strike": strike, "expiry": date}
    return sorted(rows.values(), key=lambda row: (row["strike"], row["code"]))


def split_rows(base, field, rows, limit):
    """按共享内存 UTF-8 字节容量拆包，预留分片序号的大小。"""
    def size(obj):
        return len(json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))

    overhead = size(dict(base, **{field: [], "part": 999999, "total": 999999}))
    chunks = [[]]
    used = overhead
    for row in rows:
        length = size(row)
        if overhead + length > limit:
            raise ValueError("行情报文单行超出共享内存槽位")
        if used + length + bool(chunks[-1]) > limit:
            chunks.append([])
            used = overhead
        used += length + bool(chunks[-1])
        chunks[-1].append(row)
    return [dict(base, **{field: chunk, "part": part, "total": len(chunks)})
            for part, chunk in enumerate(chunks)]


class MarketAdapter:
    def __init__(self, api, rings, index, etf, session=None, history_days=None, risk_free_rate=0.02,
                 history_factory=None, quote_max_age=None, transient_errors=(), symbols=None,
                 etfs=None, option_data=None):
        self.api = api
        self.cmd, self.md, self.rpt = (rings[key] for key in ("cmd", "md", "rpt"))
        self.index, self.etf = index, etf
        self.symbols = tuple(dict.fromkeys(symbols or (index, etf)))
        self.etfs = frozenset(etfs or self.symbols[1::2])
        self.etf_quotes = {}
        self.session = session or uuid.uuid4().hex
        self.minute_days, self.daily_days = history_days or _history_windows(read_config())
        self.series = {}
        self.quotes = {}
        self.underlying_quotes = {}
        self.last_bars = {}
        self.last_forming = {}
        self.forming_after = 0.0
        self.history_factory = history_factory
        self.archive_available = True
        self.archive_rows = {}
        self.archive_retry = {}
        self.archive_day = ""
        self.history_worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="tq-history")
        self.history_cancel = threading.Event()
        self.history_future = None
        self.history_future_id = None
        self.last_quotes = {}
        self.pending_quotes = {}
        self.risk_free_rate = risk_free_rate
        self.option_data = dict(OPTION_DATA_DEFAULTS)
        if option_data:
            self.option_data.update({k: option_data[k] for k in OPTION_DATA_DEFAULTS if k in option_data})
        validate_option_data(self.option_data)
        self.quote_max_age = min(quote_max_age or math.inf, self.option_data["delta_max_age"])
        self.transient_errors = (TimeoutError, ConnectionError, *transient_errors)
        self.greeks_task = None
        self.greeks_poll_after = 0.0
        self.greeks_sources = {}
        self.pending_greeks = {}
        self.history = None
        self.history_packets = deque()
        self.replies = deque()
        self.chain_tasks = {}
        self.chain_requests = {}
        self.subscribed = set()
        self.sub_tokens = {}
        self.sub_retry = {}
        self.health_pending = {}
        self.greek_errors = {}
        self.greek_metrics = deque(maxlen=64)
        self.greek_batches = 0
        self.greek_failures = 0
        self.greek_offset = 0
        self.last_status = float("-inf")
        self.running = True
        self.write_retry = {}

    def _try_publish(self, ring, msg, reserve=0):
        # 按通道和预留槽分开退避。盘口拥塞不能阻塞定稿 K 线、心跳或命令处理。
        key = (ring, reserve)
        now = time.monotonic()
        due, delay = self.write_retry.get(key, (0, 0))
        if now < due:
            return False
        if ring.push(msg, timeout=0, reserve=reserve):
            self.write_retry.pop(key, None)
            return True
        delay = min(0.1, delay * 2) if delay else 0.005
        self.write_retry[key] = (now + delay, delay)
        return False

    def _status(self):
        if self._try_publish(self.rpt, {"t": "MARKET_READY", "session": self.session}):
            self.last_status = time.monotonic()

    def _health(self, component, state, reason="", code="", **metrics):
        self.health_pending[component, code] = {
            "t": "MARKET_HEALTH", "session": self.session, "component": component,
            "state": state, "reason": reason, "code": code, **metrics,
        }

    def _flush_replies(self):
        for key in tuple(self.health_pending)[:32]:
            if not self._try_publish(self.rpt, self.health_pending[key]):
                return
            del self.health_pending[key]
        for _ in range(min(32, len(self.replies))):
            if not self._try_publish(self.rpt, self.replies[0]):
                break
            self.replies.popleft()
        for _ in range(min(32, len(self.greek_metrics))):
            if not self._try_publish(self.rpt, self.greek_metrics[0], reserve=4):
                break
            self.greek_metrics.popleft()

    async def _subscribe(self, code, token):
        if self.sub_tokens.get(code) is not token:
            return
        try:
            # 在 SDK 事件循环内注册，避免同步等待整个滚动序列就绪。
            if code in self.symbols:
                for duration, count in LIVE_COUNTS.items():
                    if (code, duration) not in self.series:
                        self.series[code, duration] = _bar_serial(self.api, code, duration, count)
                if code in self.etfs:
                    self.etf_quotes[code] = self.api.get_quote(tq_symbol(code))
            else:
                self.quotes[code] = self.api.get_quote(tq_symbol(code))
        except Exception as exc:
            self.sub_retry[code] = time.monotonic() + 5
            self._health("subscription", "degraded", type(exc).__name__, code)
        else:
            if self.sub_retry.pop(code, None) is not None:
                self._health("subscription", "recovered", code=code)

    def _unsubscribe(self, code):
        if code in self.symbols or code not in self.subscribed:
            return
        self.subscribed.discard(code)
        for cache in (self.sub_tokens, self.sub_retry, self.quotes, self.last_quotes,
                      self.pending_quotes, self.greeks_sources, self.pending_greeks, self.greek_errors):
            cache.pop(code, None)
        for component in ("subscription", "greeks"):
            self.health_pending.pop((component, code), None)
        underlyings = {getattr(quote, "underlying_symbol", "") for quote in self.quotes.values()}
        for symbol in self.underlying_quotes.keys() - underlyings:
            del self.underlying_quotes[symbol]

    async def _chain(self, command):
        base = {key: command[key] for key in ("request_id", "kind", "month")}
        base.update(t="OPTLIST", session=self.session, err="", underlying=command.get("underlying"))
        operation = "期权链参数校验"
        try:
            symbol, kind, year, month = option_query_args(command)
            operation = f"{symbol} {year:04d}-{month:02d} {kind} query_options"
            contracts = await asyncio.wait_for(self.api.query_options(
                symbol, option_class=kind, exercise_year=year, exercise_month=month, expired=False), 20)
            rows = []
            if len(contracts):
                operation = f"{symbol} {year:04d}-{month:02d} {kind} query_symbol_info"
                info = await asyncio.wait_for(self.api.query_symbol_info(list(contracts)), 20)
                _require_columns(info, _OPTION_COLUMNS, "期权元数据")
                rows = option_rows(info, symbol, kind, year, month)
            self.replies.extend(split_rows(base, "rows", rows, self.rpt.slot_size - 4))
        except Exception as exc:
            detail = str(exc) if isinstance(exc, MarketDataError) else type(exc).__name__
            error = f"期权链查询失败 [{operation}] {detail}"
            print(error, file=sys.stderr)
            self.replies.append(dict(base, rows=[], err=error))

    def _greek_health(self, code, reason="", **metrics):
        if reason and self.greek_errors.get(code) != reason:
            self.greek_errors[code] = reason
            self._health("greeks", "degraded", reason, code, **metrics)
        elif not reason and self.greek_errors.pop(code, None):
            self._health("greeks", "recovered", code=code, **metrics)

    async def _query_deltas(self):
        inputs = {}
        for code, quote in self.quotes.items():
            kind = getattr(quote, "option_class", None)
            if not kind:
                self._greek_health(code, "quote_stale")
            if code in self.pending_greeks or kind != "PUT":
                continue
            symbol = quote.underlying_symbol
            if not symbol:
                self._greek_health(code, "quote_stale")
                continue
            try:
                if symbol not in self.underlying_quotes:
                    self.underlying_quotes[symbol] = self.api.get_quote(symbol)
                underlying = self.underlying_quotes[symbol]
                sources = self._delta_sources(code, quote, underlying)
            except Exception as exc:
                self._greek_health(code, "sdk_error", error_type=type(exc).__name__)
                continue
            if sources is None:
                self._greek_health(code, "quote_stale")
            elif sources != self.greeks_sources.get(code):
                inputs[tq_symbol(code)] = (code, quote, underlying, sources, self.sub_tokens.get(code))
        symbols = list(inputs)
        if symbols:
            offset = self.greek_offset % len(symbols)
            symbols = symbols[offset:] + symbols[:offset]
            self.greek_offset = (offset + GREEKS_BATCH_SIZE) % len(symbols)
        for start in range(0, len(symbols), GREEKS_BATCH_SIZE):
            batch = []
            for symbol in symbols[start:start + GREEKS_BATCH_SIZE]:
                code, quote, underlying, _, token = inputs[symbol]
                if self.quotes.get(code) is quote and self.sub_tokens.get(code) is token:
                    sources = self._delta_sources(code, quote, underlying)
                    if sources and sources != self.greeks_sources.get(code):
                        inputs[symbol] = code, quote, underlying, sources, token
                        batch.append(symbol)
            if not batch:
                continue
            began = time.monotonic()
            reason = error_type = ""
            try:
                frame = await asyncio.wait_for(self.api.query_option_greeks(batch, r=self.risk_free_rate), 5)
                deltas = _put_deltas(frame)
            except Exception as exc:
                error_type = type(exc).__name__
                reason = "sdk_timeout" if isinstance(exc, TimeoutError) or error_type == "TqTimeoutError" else "sdk_error"
            elapsed_ms = round((time.monotonic() - began) * 1000, 1)
            self.greek_batches += 1
            self.greek_failures += bool(reason)
            if reason:
                print(f"[行情] Delta 批次 {len(batch)} 合约耗时 {elapsed_ms}ms ({reason}/{error_type})",
                      file=sys.stderr)
            self.greek_metrics.append({"t": "MARKET_HEALTH", "session": self.session,
                                       "component": "greeks_batch", "state": "sample", "reason": reason,
                                       "batches": self.greek_batches, "failures": self.greek_failures,
                                       "elapsed_ms": elapsed_ms, "size": len(batch), "error_type": error_type})
            for symbol in batch:
                code, quote, _, sources, token = inputs[symbol]
                if reason:
                    if self.quotes.get(code) is quote and self.sub_tokens.get(code) is token:
                        self._greek_health(code, reason, error_type=error_type)
                    continue
                if not self._greek_input_current(inputs[symbol]):
                    if self.quotes.get(code) is quote and self.sub_tokens.get(code) is token:
                        self._greek_health(code, "input_moved")
                    continue
                delta = deltas.get(symbol)
                self.pending_greeks[code] = {
                    "t": "GREEKS", "session": self.session, "code": code,
                    "option_at": sources[0], "underlying_at": sources[1], "delta": delta,
                    "option_px": sources[2], "underlying_px": sources[3],
                }

    def _greek_input_current(self, sample):
        code, quote, underlying, sources, token = sample
        # SDK 的报价引用在 await 期间会原地更新。保留查询前的时间和价格，不给旧值续期。
        if (self.quotes.get(code) is not quote or self.sub_tokens.get(code) is not token
                or self.underlying_quotes.get(quote.underlying_symbol) is not underlying
                or quote.option_class != "PUT"):
            return False
        current = self._delta_sources(code, quote, underlying)
        cfg = self.option_data
        return bool(current and all(
            0 <= current[i] - sources[i] <= cfg["delta_input_lag_sec"]
            and abs(current[i+2] / sources[i+2] - 1) <= cfg[key] + 1e-12
            for i, key in enumerate(("delta_option_move", "delta_etf_move"))))

    def _delta_sources(self, code, quote, underlying):
        now = time.time()
        cutoff = now + QUOTE_HOLD_SEC
        option_event = quote_event(code, quote, cutoff)
        underlying_event = quote_event("", underlying, cutoff)
        if option_event and underlying_event:
            sources = option_event["source_at"], underlying_event["source_at"]
            if all(now - source <= self.quote_max_age for source in sources):
                return (*sources, option_event["price"], underlying_event["price"])
        return None

    def _poll_greeks(self, now):
        for code, msg in list(self.pending_greeks.items()):
            sources = (msg["option_at"], msg["underlying_at"])
            if now - min(sources) > self.quote_max_age:
                del self.pending_greeks[code]
                continue
            if max(sources) <= now and self._try_publish(self.md, msg):
                self.greeks_sources[code] = (*sources, msg["option_px"], msg["underlying_px"])
                self._greek_health(code, "delta_invalid" if msg["delta"] is None else "")
                del self.pending_greeks[code]
        clock = time.monotonic()
        if (self.quotes and clock >= self.greeks_poll_after
                and (self.greeks_task is None or self.greeks_task.done())):
            self.greeks_poll_after = clock + self.option_data["delta_refresh_sec"]
            self.greeks_task = self.api.create_task(self._query_deltas())

    def _commands(self):
        for command in self.cmd.pop_all(limit=32):
            kind = command["t"]
            if kind == "STOP":
                self.running = False
            elif kind == "PING":
                self._status()
            elif command.get("session") != self.session:
                continue
            elif kind in ("SUB", "UNSUB"):
                codes = command.get("codes")
                if not isinstance(codes, list):
                    continue
                for code in codes:
                    if not isinstance(code, str):
                        continue
                    try:
                        tq_symbol(code)
                    except ValueError:
                        continue
                    if kind == "UNSUB":
                        self._unsubscribe(code)
                    elif code not in self.subscribed:
                        self.subscribed.add(code)
                        token = self.sub_tokens[code] = object()
                        self.api.create_task(self._subscribe(code, token))
            elif kind == "HIST_REQ" and isinstance(command.get("request_id"), str):
                if self.history is None or command["request_id"] != self.history["request_id"]:
                    self.history = command
                    self.history_packets.clear()
            elif kind == "OPTLIST" and all(isinstance(command.get(key), str)
                                           for key in ("request_id", "kind", "month", "underlying")):
                rid = command["request_id"]
                if rid not in self.chain_tasks:
                    self.chain_requests[rid] = command
                    self.chain_tasks[rid] = self.api.create_task(self._chain(command))

    def _history_ranges(self, command, now):
        keys = [(code, period) for code in self.symbols for period in LIVE_COUNTS]
        today = datetime.fromtimestamp(now, MARKET_TZ).date()
        if "ranges" not in command:
            # 兼容本地离线调用使用的原始四序列请求。
            return [(code, period, (today - timedelta(days=self.minute_days if period == 60 else self.daily_days))
                     .strftime("%Y%m%d"), "999999999999", LIVE_COUNTS[period]) for code, period in keys]
        ranges = command["ranges"]
        if not isinstance(ranges, list) or len(ranges) > len(keys):
            raise ValueError("历史范围无效")
        for spec in ranges:
            if (not isinstance(spec, (tuple, list)) or len(spec) != 5
                    or not isinstance(spec[0], str) or type(spec[1]) is not int
                    or tuple(spec[:2]) not in keys
                    or not all(isinstance(d, str) and d.isascii() and d.isdigit() and len(d) in (8, 12)
                               for d in spec[2:4])
                    or spec[2] > spec[3] or type(spec[4]) is not int or not 1 <= spec[4] <= SERIAL_LIMIT):
                raise ValueError("历史范围无效")
        if len({tuple(spec[:2]) for spec in ranges}) != len(ranges):
            raise ValueError("历史范围重复")
        return ranges

    def _history_batch(self, base, ranges, snapshots, now, calendar_requested):
        calendar = []
        deep = [spec for spec in ranges if spec[4] > LIVE_COUNTS[spec[1]]]
        error = ""
        packets = []
        with ExitStack() as session:
            api = None

            def history_api():
                nonlocal api
                if api is None:
                    if self.history_factory is None:
                        raise MarketDataError("历史会话不可用")
                    api = session.enter_context(self.history_factory())
                return api

            if deep or calendar_requested:
                try:
                    api = history_api()
                    if calendar_requested:
                        today = datetime.fromtimestamp(now, MARKET_TZ).date()
                        start = today - timedelta(days=calendar_requested)
                        try:
                            try:
                                frame = api.get_trading_calendar(start, today + timedelta(days=21))
                            except Exception:
                                frame = api.get_trading_calendar(start, today)
                            calendar = [row.date.strftime("%Y%m%d") for row in frame.itertuples(index=False)
                                        if row.trading]
                        except Exception as exc:
                            error = type(exc).__name__
                    if deep:
                        frames = {}

                        async def subscribe_history():
                            for code, period, _, _, count in deep:
                                frames[code, period] = _bar_serial(api, code, period, count)

                        task = api.create_task(subscribe_history())
                        deadline = time.time() + 60
                        while not task.done() or not all(api.is_serial_ready(f) for f in frames.values()):
                            if self.history_cancel.is_set():
                                return []
                            if time.time() >= deadline:
                                raise TimeoutError("历史行情未就绪")
                            api.wait_update(deadline=min(deadline, time.time() + 1))
                        task.result()
                        for key, frame in frames.items():
                            snapshots[key] = tuple(frame.itertuples(index=False))
                except Exception as exc:
                    error = type(exc).__name__
            for code, period, start, end, _ in ranges:
                if self.history_cancel.is_set():
                    return []
                rows = _history_rows(snapshots.get((code, period), ()), period, now, start, end)
                kind = "HIST" if period == 60 else "HIST_D"
                if not base.get("legacy"):
                    try:
                        rows.extend(self._archive_tails(history_api, code, period, start, end, rows, now))
                    except Exception as exc:
                        error = type(exc).__name__
                elif period == 86400:
                    rows = [(r[0], r[1], r[4]) for r in rows]
                packets.extend(split_rows(dict(base, t=kind, code=code, sampled_at=now),
                                          "bars", rows, self.md.slot_size - 4))
        calendar_packets = split_rows(dict(base, t="HIST_CAL"), "days", calendar, self.md.slot_size - 4) if calendar else []
        packets.extend(calendar_packets)
        packets.append(dict(base, t="HIST_DONE", error=error, calendar_parts=len(calendar_packets)))
        return packets

    def _archive_tails(self, api_factory, code, period, start, end, rows, now):
        """没有后续柱时，请求静态历史接口确认末根。普通权限随后续柱补齐。"""
        if self.history_factory is None:
            return []
        wall = datetime.fromtimestamp(now, MARKET_TZ)
        day, minute = wall.strftime("%Y%m%d"), wall.strftime("%H%M")
        if self.archive_day != day:
            self.archive_day = day
            self.archive_rows.clear()
            self.archive_retry.clear()
        candidates = ((day + "1130", "1132"), (day + "1500", "1530")) if period == 60 else ((day, "1530"),)
        existing = {row[0] for row in rows}
        result = []
        for label, ready_at in candidates:
            if self.history_cancel.is_set():
                break
            key = code, period, label
            if minute < ready_at or not start <= label <= end or label in existing:
                continue
            if key in self.archive_rows:
                result.append(self.archive_rows[key])
                continue
            attempts, next_at = self.archive_retry.get(key, (0, 0))
            if not self.archive_available or time.monotonic() < next_at:
                continue
            if attempts > len(ARCHIVE_DELAYS) and (minute < "1535" or label.endswith("1130") and period == 60):
                continue
            if period == 60:
                stop = datetime.strptime(label, "%Y%m%d%H%M").replace(tzinfo=MARKET_TZ)
                first, last = stop - timedelta(minutes=1), stop - timedelta(microseconds=1)
            else:
                first = last = wall.date()
            try:
                frame = api_factory().get_kline_data_series(tq_symbol(code), period, first, last)
            except Exception as exc:
                if "仅限专业版" in str(exc):
                    self.archive_available = False
                    print("[历史行情] 静态历史权限不可用，末根随后续 K 线补齐", file=sys.stderr)
                    continue
                reason = type(exc).__name__
            else:
                for source in frame.itertuples(index=False):
                    bar = _candle(source, period)
                    if bar and bar[1] <= now and bar[2][0] == label:
                        self.archive_rows[key] = bar[2]
                        self.archive_retry.pop(key, None)
                        result.append(bar[2])
                        break
                if key in self.archive_rows:
                    continue
                reason = "empty"
            delay = ARCHIVE_DELAYS[attempts] if attempts < len(ARCHIVE_DELAYS) else 300
            self.archive_retry[key] = attempts + 1, time.monotonic() + delay
            print(f"[历史行情] {code}/{period}/{label} 静态回补第 {attempts + 1} 次未完成 ({reason})",
                  file=sys.stderr)
        return result

    def _history(self, now):
        if self.history_future is not None:
            if not self.history_future.done():
                return
            try:
                packets = self.history_future.result()
            except Exception as exc:
                packets = [{"t": "HIST_DONE", "request_id": self.history_future_id,
                            "session": self.session, "error": type(exc).__name__}]
            self.history_future = None
            if self.history and self.history["request_id"] == self.history_future_id:
                self.history_packets.extend(packets)
        if self.history is None:
            return
        if not self.history_packets:
            base = {"request_id": self.history["request_id"], "session": self.session}
            try:
                ranges = self._history_ranges(self.history, now)
            except ValueError:
                self.history_packets.append(dict(base, t="HIST_DONE", error="历史范围无效"))
            else:
                keys = {(c, p) for c, p, _, _, count in ranges if count <= LIVE_COUNTS[p]}
                if not all(key in self.series and self.api.is_serial_ready(self.series[key]) for key in keys):
                    return
                snapshots = {key: tuple(self.series[key].itertuples(index=False)) for key in keys}
                if "ranges" not in self.history:
                    self.history_packets.extend(self._history_batch(dict(base, legacy=True), ranges, snapshots, now, 0))
                else:
                    days = self.history.get("calendar_days", 0)
                    days = min(days, 20000) if type(days) is int and days > 0 else 0
                    self.history_future_id = self.history["request_id"]
                    self.history_future = self.history_worker.submit(
                        self._history_batch, base, ranges, snapshots, now, days)
                    return
        for _ in range(min(32, len(self.history_packets))):
            if not self._try_publish(self.md, self.history_packets[0]):
                return
            self.history_packets.popleft()
        if not self.history_packets:
            self.history = None

    def _live(self, now):
        # 同一轮更新可能同时定稿分钟线，先送盘口供随后触发的补单使用。
        for quotes in (self.etf_quotes, self.quotes):
            for code, quote in quotes.items():
                self._publish_quote(code, quote, now)
        wall = datetime.fromtimestamp(now, MARKET_TZ)
        today = wall.strftime("%Y%m%d")
        minute = wall.hour * 60 + wall.minute
        live_session = 570 <= minute < 690 or 780 <= minute < 900
        forming = []
        finished = []
        for (code, period), frame in self.series.items():
            if not self.api.is_serial_ready(frame):
                continue
            bars = [item for source in frame.tail(4).itertuples(index=False)
                    if (item := _candle(source, period)) and item[0] <= now]
            if not bars:
                continue
            latest = max(item[0] for item in bars)
            last_confirmed = max((stamp for stamp, end, row in bars if end <= now and stamp < latest),
                                 default=0)
            key = (code, period)
            for stamp, end, row in bars:
                if stamp == latest and row[0][:8] == today:
                    if self.last_forming.get(key) != row:
                        forming.append((key, row))
                    continue
                if end > now or row[0] <= self.last_bars.get(key, ""):
                    continue
                historical = (period != 60 or row[0][8:] in TAILS
                              or not live_session or row[0][:8] != today
                              or now - end > 120 or stamp != last_confirmed)
                msg = {"t": "BAR_HISTORY", "code": code, "period": period, "row": row} if historical else dict(
                    zip(("ts", "o", "h", "l", "c", "v"), row), t="BAR", code=code)
                msg["received"] = now
                finished.append((not historical, key, row[0], msg))
        for _, key, label, msg in sorted(finished, key=lambda event: event[:3]):
            if not self._try_publish(self.md, dict(msg, session=self.session)):
                # 同一通道按序送达，历史末根未入环时推迟后续实时 bar。
                return
            self.last_bars[key] = label
        clock = time.monotonic()
        if forming and clock >= self.forming_after:
            self.forming_after = clock + 1
            for (code, period), row in forming:
                msg = {"t": "BAR_UPDATE", "code": code, "period": period, "row": row,
                       "session": self.session, "received": now}
                if self._try_publish(self.md, msg, reserve=16):
                    self.last_forming[code, period] = row

    def close(self):
        self.history_cancel.set()
        self.history_worker.shutdown(wait=False, cancel_futures=True)

    def _publish_quote(self, code, quote, now):
        previous = self.last_quotes.get(code, (0, 0))
        latest = quote_event(code, quote, now + QUOTE_HOLD_SEC)
        pending = self.pending_quotes.get(code)
        ready = pending if pending and pending["source_at"] <= now else None
        multiple = valid_volume_multiple(getattr(quote, "volume_multiple", None))
        if latest and latest["source_at"] < previous[0]:
            latest = None
            multiple = ready["volume_multiple"] if ready else previous[1]
        if latest and latest["source_at"] <= now and (
                ready is None or latest["source_at"] >= ready["source_at"]):
            ready = latest
        # 行情对象会被 SDK 持续覆盖。保留首条小幅超前的报价，等源时间到达再发。
        if ready and ready["source_at"] >= previous[0]:
            msg = dict(ready, volume_multiple=multiple)
        else:
            msg = {"t": "QUOTE", "code": code, "volume_multiple": multiple}
        # TqSdk 可在相同时间戳和成交价下更新盘口。乘数单独变化时保留盘口去重键。
        fields = tuple(msg[k] for k in ("price", *BOOK_FIELDS)) if "price" in msg else previous[2:]
        state = (msg.get("source_at", previous[0]), multiple, *fields)
        if state != previous:
            if not self._try_publish(self.md, dict(msg, session=self.session), reserve=16):
                if "source_at" in msg:
                    self.pending_quotes[code] = msg
                return
            self.last_quotes[code] = state
        if pending and pending["source_at"] <= now:
            del self.pending_quotes[code]
        if latest and latest["source_at"] > now:
            if code not in self.pending_quotes or latest["source_at"] == self.pending_quotes[code]["source_at"]:
                self.pending_quotes[code] = latest

    def _abort_requests(self, stage, error_type):
        self.write_retry.clear()  # 退出前最后一次冲刷不受常规退避限制。
        self._health("loop", "fatal", error_type, stage=stage)
        if self.rpt.push(self.health_pending["loop", ""], timeout=0):
            del self.health_pending["loop", ""]
        for rid, task in self.chain_tasks.items():
            if not task.done():
                task.cancel()
                request = self.chain_requests[rid]
                self.replies.append({"t": "OPTLIST", "session": self.session, "request_id": rid,
                                     "kind": request["kind"], "month": request["month"],
                                     "rows": [], "err": f"行情会话中断 ({error_type})"})
        if self.history:
            self.md.push({"t": "HIST_DONE", "session": self.session, "request_id": self.history["request_id"],
                          "aborted": True, "error": error_type}, timeout=0)
        self._flush_replies()

    def run(self, parent_stopped):
        failures = 0
        stage = "commands"
        try:
            while self.running and not parent_stopped.is_set():
                stage = "commands"
                self._commands()
                if not self.running:
                    break
                for code, due in tuple(self.sub_retry.items()):
                    if time.monotonic() >= due and code in self.sub_tokens:
                        self.sub_retry[code] = math.inf
                        self.api.create_task(self._subscribe(code, self.sub_tokens[code]))
                stage = "wait_update"
                try:
                    self.api.wait_update(deadline=time.time() + 0.1)
                except self.transient_errors as exc:
                    failures += 1
                    if failures >= 3:
                        raise
                    self._health("loop", "degraded", type(exc).__name__, stage=stage)
                    self.rpt.heartbeat()
                    self._flush_replies()
                    parent_stopped.wait(0.2 * failures)
                    continue
                if failures:
                    self._health("loop", "recovered", stage=stage)
                    failures = 0
                self.rpt.heartbeat()
                if time.monotonic() - self.last_status >= 2:
                    self._status()
                now = time.time()
                stage = "history"
                self._history(now)
                stage = "quotes"
                self._live(now)
                self._poll_greeks(now)
                stage = "reports"
                self._flush_replies()
                for rid, task in tuple(self.chain_tasks.items()):
                    if task.done():
                        del self.chain_tasks[rid]
                        del self.chain_requests[rid]
        except Exception as exc:
            error_type = type(exc).__name__
            try:
                self._abort_requests(stage, error_type)
            except Exception:
                # 共享内存也可能已损坏，由父进程在退出后清理会话。
                pass
            raise MarketDataError(f"行情会话中断 ({stage}/{error_type})") from None


def _check_quote(api, code, require_multiple=False):
    quote = api.get_quote(tq_symbol(code))
    deadline = time.time() + 2 * QUOTE_HOLD_SEC
    while True:
        now = time.time()
        event = quote_event(code, quote, now + QUOTE_HOLD_SEC)
        if event and (not require_multiple or event["volume_multiple"]):
            stamp = event["source_at"]
            while time.time() < stamp:
                api.wait_update(deadline=stamp)
            return event
        if not api.wait_update(deadline=deadline):
            return None


def _check_trade_day(api, now):
    wall = datetime.fromtimestamp(now, MARKET_TZ)
    first = wall.date() + timedelta(days=wall.hour >= 15)
    for horizon in (21, 7, 0):
        try:
            frame = api.get_trading_calendar(first, first + timedelta(days=horizon))
            for row in frame.itertuples(index=False):
                if row.trading:
                    return row.date.date()
        except Exception:
            continue
    raise MarketDataError("部署预检无法确认目标交易日")


def check_market(api, index, etf, risk_free_rate=0.02, settings=None):
    """只读取行情，按策略配置检查历史和实际选约路径。"""
    settings = settings or MARKET_CHECK_DEFAULTS
    limits = retention_limits(settings)
    now = time.time()
    trade_day = _check_trade_day(api, now)
    historical_before = trade_day.strftime("%Y%m%d")
    for code in (index, etf):
        checks = ((60, (limits[60] + 2) * 240, settings["min_hist_days"]),
                  (86400, limits[86400] + 2, 20))
        for duration, count, minimum in checks:
            frame = _bar_serial(api, code, duration, min(SERIAL_LIMIT, count))
            days = {}
            for source in frame.itertuples(index=False):
                row = bar_row(source, duration, now)
                if row and row[0][:8] < historical_before:
                    days.setdefault(row[0][:8], set()).add(row[0])
            valid = sum(len(rows) >= (10 if duration == 60 else 1) for rows in days.values())
            full = sum(len(rows) == (240 if duration == 60 else 1) for rows in days.values())
            print(f"{code} {duration}s 有效历史 {valid}/{minimum} 日，完整缓存覆盖 {full}/{limits[duration]} 日")
            if valid < minimum:
                raise MarketDataError(f"{code} {duration}s 预热历史不足")
    underlying = tq_symbol(etf)
    override = settings["opt_contract_override"].get("P")
    if override:
        symbol = tq_symbol(override)
        metadata = api.query_symbol_info([symbol])
        _require_columns(metadata, _OPTION_COLUMNS, "期权元数据")
        rows = []
        for row in metadata.itertuples(index=False):
            if row.instrument_id == symbol:
                rows = option_rows(metadata, underlying, "PUT", row.exercise_year, row.exercise_month)
                rows = [r for r in rows if tq_symbol(r["code"]) == symbol]
                break
        target = override
    else:
        month = pick_option_month(trade_day, settings["opt_month_mode"], settings["min_days_expiry"])
        _, kind, year, number = option_query_args({"underlying": etf, "kind": "P", "month": month})
        symbols = list(api.query_options(underlying, option_class=kind, exercise_year=year,
                                         exercise_month=number, expired=False))
        if not symbols:
            raise MarketDataError(f"{underlying} {month} 未取得认沽期权链")
        metadata = api.query_symbol_info(symbols)
        _require_columns(metadata, _OPTION_COLUMNS, "期权元数据")
        rows = option_rows(metadata, underlying, kind, year, number)
        target = month
    rows = [row for row in rows if row["expiry"] >= historical_before]
    if not rows:
        raise MarketDataError(f"{underlying} {target} 未取得目标交易日可用的认沽合约")
    print(f"目标交易日 {historical_before}，认沽检查目标 {target}")
    etf_quote = _check_quote(api, etf)
    if not etf_quote:
        raise MarketDataError("未取得 ETF 报价")
    contract = override or min(rows, key=lambda row: abs(row["strike"] - etf_quote["price"]))["code"]
    quote = _check_quote(api, contract, require_multiple=True)
    if not quote:
        raise MarketDataError("未取得带源时间和有效合约乘数的期权报价")
    symbol = tq_symbol(contract)
    greeks = api.query_option_greeks(symbol, r=risk_free_rate)
    delta = _put_deltas(greeks).get(symbol)
    if delta is None:
        raise MarketDataError("未取得有效的认沽 Delta")
    stamp = datetime.fromtimestamp(quote["source_at"], MARKET_TZ).isoformat()
    print(f"期权编码 {contract}，合约乘数 {quote['volume_multiple']}，Delta {delta:.6f}，最近报价源时间 {stamp}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index")
    parser.add_argument("--etf")
    parser.add_argument("--session")
    parser.add_argument("--risk-free-rate", type=float)
    parser.add_argument("--quote-max-age", type=float, default=120.0, help=argparse.SUPPRESS)
    parser.add_argument("--managed", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    try:
        config = read_config()
        user, password = load_tq_auth(config)
        history_days = _history_windows(config)
        sid = strategy_id(config)
    except ValueError as exc:
        print("无法使用 config_local.py 或行情环境变量：" + str(exc), file=sys.stderr)
        return 2
    if not user or not password:
        print("请在 config_local.py 的 market 或环境变量中配置 TQ_AUTH_USER 和 TQ_AUTH_PASSWORD",
              file=sys.stderr)
        return 2
    rings = {}
    parent_stopped = threading.Event()
    parent_failures = []
    try:
        settings = merge_settings(MARKET_CHECK_DEFAULTS,
                                  {key: value for key, value in config["engine"].items()
                                   if key in MARKET_CHECK_DEFAULTS}, "engine")
        index = args.index or settings["index_code"]
        retention_limits(settings)
        validate_option_data(settings)
        etf = args.etf or settings["etf_code"]
        rows = portfolio.enabled(config["engine"])
        pairs = [(r["index_code"], r["etf_code"]) for r in rows]
        if not pairs or (not args.managed and (args.index or args.etf)):
            pairs = [(index, etf)]
        index, etf = pairs[0]
        rate = args.risk_free_rate if args.risk_free_rate is not None else settings["risk_free_rate"]
        # Windows 下管道的阻塞读取可能卡住 NumPy 动态库加载，先完成 SDK 导入。
        if not args.managed or args.check:  # 托管模式由引擎在前台统一告警
            warn_dependency_versions()
        from tqsdk import TqApi, TqAuth, TqTimeoutError
        from websockets.exceptions import ConnectionClosed

        if args.managed and not args.check:
            try:
                fd = _parent_pipe(sys.stdin)
            except (AttributeError, OSError, ValueError) as exc:
                raise MarketDataError(f"父进程管道校验失败 ({type(exc).__name__})") from None
            threading.Thread(target=_watch_parent, args=(fd, parent_stopped, parent_failures),
                             name="market-parent", daemon=True).start()
        if parent_stopped.is_set():
            return int(bool(parent_failures))
        if not args.check:
            for key, (name, size, count) in channels("mkt", sid).items():
                rings[key] = ShmRing(name, size, count, create=True)
            if args.managed:
                rings["rpt"].push({"t": "MARKET_HEALTH", "session": args.session,
                                   "component": "startup", "state": "connecting"}, timeout=0)
        with TqApi(auth=TqAuth(user, password), disable_print=True) as api:
            if args.check:
                for index, etf in pairs:
                    check_market(api, index, etf, rate, settings)
            else:
                adapter = MarketAdapter(api, rings, index, etf, args.session, history_days, rate,
                                        history_factory=lambda: TqApi(auth=TqAuth(user, password),
                                                                      disable_print=True),
                                        symbols=[c for pair in pairs for c in pair],
                                        etfs=[pair[1] for pair in pairs],
                                        quote_max_age=args.quote_max_age, option_data=settings,
                                        transient_errors=(TqTimeoutError, ConnectionClosed))
                try:
                    adapter.run(parent_stopped)
                finally:
                    adapter.close()
    except MarketDataError as exc:
        print(f"TqSdk 行情检查失败：{exc}", file=sys.stderr)
        return 1
    except Exception as exc:
        print(f"TqSdk 行情连接或读取失败 ({type(exc).__name__})", file=sys.stderr)
        return 1
    finally:
        for ring in rings.values():
            ring.close()
    return int(bool(parent_failures))


if __name__ == "__main__":
    raise SystemExit(main())
