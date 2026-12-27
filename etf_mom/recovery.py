#coding:utf-8
# ============================================================
# 状态恢复 / 持久化（P2 拆分：从 engine.py 抽出的「恢复逻辑」）
#
# 只负责三件事：把内存状态原子落盘（save_state）、从磁盘快照恢复
# （load_state）、以及快照解析/校验/事务性提交（_parse_snapshot /
# _commit_snapshot）。持仓真相的券商对账（_reconcile_* / on_position_*）
# 仍在 engine.py，本模块不碰。
#
# 调用方传入正在运行的引擎模块，读写都在调用时访问它的配置和状态。
# ============================================================
import datetime
import json
import math
import os
import tempfile
import threading
import time
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass, field
from functools import partial

from etf_mom import portfolio, trading_fees
from etf_mom.shm_protocol import valid_volume_multiple


@dataclass
class SnapshotJob:
    revision: int
    write: Callable[[], None]
    queued_at: float = field(default_factory=time.monotonic)
    done: threading.Event = field(default_factory=threading.Event)
    success: bool = False


class SnapshotWriter:
    """每个文件一个写线程，最多保留正在写和最新待写的两份快照。"""

    def __init__(self, name):
        self.name = name
        self.revision = 0                  # 只由策略线程修改
        self.last_submit = float("-inf")
        self.thread = None
        self._condition = threading.Condition()
        self._closing = False
        self._pending = None
        self._active = None
        self._committed = 0
        self._failures = 0
        self._last_error = None
        self._queue_sec = self._write_sec = 0.0
        self.reported_failures = 0

    def start(self):
        if self.thread is None:
            self.thread = threading.Thread(target=self._run, name="snapshot-" + self.name, daemon=True)
            self.thread.start()

    def needs_snapshot(self):
        with self._condition:
            return (self.revision > self._committed
                    and all(job is None or job.revision < self.revision
                            for job in (self._active, self._pending)))

    def submit(self, job):
        if self.thread is None:
            # 单独调用保存函数时仍提供同步的文件往返接口。
            self._write(job)
            return
        with self._condition:
            self._pending = job
            self._condition.notify()

    def _run(self):
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._pending is not None or self._closing)
                if self._pending is None:
                    return
                job = self._active = self._pending
                self._pending = None
            self._write(job)

    def _write(self, job):
        start = time.monotonic()
        error = None
        try:
            job.write()
        except Exception as exc:
            error = exc
        with self._condition:
            self._queue_sec = start - job.queued_at
            self._write_sec = time.monotonic() - start
            if error is None:
                self._committed = job.revision
                job.success = True
            else:
                self._record_failure(error)
            self._active = None
            job.done.set()

    def _record_failure(self, error):
        self._failures += 1
        self._last_error = str(error)

    def capture_failed(self, error):
        with self._condition:
            self._record_failure(error)

    def stats(self):
        with self._condition:
            return (self._committed, self._failures, self._last_error,
                    self._queue_sec, self._write_sec, int(self._pending is not None),
                    int(self._active is not None))

    def close(self):
        with self._condition:
            self._closing = True
            self._condition.notify()


def _writer(engine, kind):
    key = "_" + kind + "_writer"
    writer = getattr(engine.g, key, None)
    if writer is None:
        writer = SnapshotWriter(kind)
        setattr(engine.g, key, writer)
    return writer


def validate_paths(engine):
    if not engine.CFG["persist"]:
        return
    state = os.path.normcase(os.path.realpath(engine.CFG["state_file"]))
    history = os.path.normcase(os.path.realpath(_history_file(engine)))
    if state == history:
        raise ValueError("状态文件和历史缓存必须使用不同路径")


def start_writers(engine):
    if not _can_write(engine):
        return
    _writer(engine, "state").start()
    if not getattr(engine.g, "sqlite_market", False):
        _writer(engine, "history").start()


def _can_write(engine):
    return engine.CFG["persist"] and not getattr(engine.g, "state_foreign", False)


def mark_state_dirty(engine):
    if _can_write(engine):
        _writer(engine, "state").revision += 1


def mark_history_dirty(engine):
    if _can_write(engine) and not getattr(engine.g, "sqlite_market", False):
        _writer(engine, "history").revision += 1


def poll_writers(engine):
    """在策略线程应用写入结果，后台线程不访问引擎状态。"""
    for kind in ("state", "history"):
        writer = getattr(engine.g, "_" + kind + "_writer", None)
        if writer is None:
            continue
        committed, failures, error, *_ = writer.stats()
        if failures != writer.reported_failures:
            writer.reported_failures = failures
            if kind == "state":
                engine.g.state_failed = True
                engine.log("[警告] 状态保存失败，暂停新委托：%s" % error)
                engine._alert("CRITICAL", "state_save_failed", "状态保存失败，已暂停新委托",
                              error=error)
            else:
                engine.log("[历史缓存] 保存失败，保留上次完整缓存：%s" % error)
        if kind == "state" and engine.g.state_failed and committed >= writer.revision:
            engine.g.state_failed = False


def format_writer_stats(engine):
    samples = []
    for kind in ("state", "history"):
        writer = getattr(engine.g, "_" + kind + "_writer", None)
        if writer is not None:
            committed, failures, _, queued, written, pending, active = writer.stats()
            samples.append("%s 版本%d/%d 写入中%d 待写%d 等待%.1fms 耗时%.1fms 失败%d"
                           % (kind, committed, writer.revision, active, pending,
                              queued * 1000, written * 1000, failures))
    return " | ".join(samples)


def _submit_snapshot(engine, kind, interval, capture, *, flush=False):
    writer = _writer(engine, kind)
    now = time.monotonic()
    if not writer.needs_snapshot() or (not flush and now - writer.last_submit < interval):
        return None
    writer.last_submit = now
    try:
        job = SnapshotJob(writer.revision, capture(engine))
    except Exception as exc:
        writer.capture_failed(exc)
        poll_writers(engine)
        return None
    writer.submit(job)
    return job


def _atomic_write(path, data):
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=directory,
                                         prefix=os.path.basename(path) + ".", suffix=".tmp",
                                         delete=False) as f:
            tmp = f.name
            json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        tmp = None
    finally:
        if tmp is not None:
            try:
                os.unlink(tmp)
            except OSError:
                pass


def _capture_state(engine):
    g = engine.g
    cutoff = engine._order_keep_cutoff(engine._market_day(time.time()))
    data = {
        "v": 2,
        "wall": datetime.datetime.now().strftime("%Y%m%d%H%M%S"),
        "day": g.cur_day,
        "pos": g.pos,
        "target_exposure": g.target_exposure, "rebalance": g.rebalance,
        "optimized_day": g.optimized_day, "tail_day": g.tail_day, "last_decision": g.last_decision,
        "ledger": g.ledger,
        "orders": g.orders,
        "legacy_orders": g.legacy_orders,
        "reconcile_orders": g.restarting_orders or g.recovery_positions,
        "recovery_order_ids": g.recovery_order_ids,
        "day_trades": g.day_trades,
        "flat_tries": g.flat_tries,
        "realized": g.realized, "fill_conflicts": g.fill_conflicts,
        "realized_by_leg": g.realized_by_leg, "fees": g.fees,
        "rest_marks": g.rest_marks,
        "close_day": g.close_day,
        "close_pnl": g.close_pnl,
        "signal_seen": g.signal_seen,
        "day_start_equity": g.day_start_equity,
        "day_start_equity_day": g.day_start_equity_day,
        "trades": g.trades[-200:],
    }
    if g.ipc_recovery:
        data["ipc_recovery"] = {key: g.ipc_recovery[key] for key in ("profiles", "orders")}
    if getattr(g, "books", None):
        for k in portfolio.PERSIST:
            data.pop(k)
        books = {code: {k: book[k] for k in portfolio.PERSIST} for code, book in g.books.items()}
        data.update(v=3, strategy_id=engine.CFG["strategy_id"], books=books,
                    budgets=portfolio.display_budgets(engine))
    data = deepcopy(data)
    path = engine.CFG["state_file"]
    return partial(_write_state, path, data, cutoff, engine.ORDER_TERMINAL, engine.LEDGER_JOURNAL_MAX)


def _write_state(path, data, cutoff, terminal, journal_max):
    ids = data["recovery_order_ids"]
    data["orders"] = {
        oid: dict({k: v for k, v in order.items() if k != "query_wall"},
                  deal_ids=sorted(order.get("deal_ids", ()), key=str))
        for oid, order in data["orders"].items()
        if order["status"] not in terminal or order.get("day", "") >= cutoff or oid in ids
    }
    data["legacy_orders"] = {
        oid: {key: value for key, value in order.items()
              if key in ("day", "qty", "has_fills", "identity", "ambiguous")}
        for oid, order in data["legacy_orders"].items()
    }
    data["recovery_order_ids"] = sorted(ids)
    for book in data.get("books", {"default": data}).values():
        # 触线归零可以恢复，尚未通过同分钟确认的反转不能跨重启追发。
        plan = book.get("rebalance")
        if plan and plan.pop("pair_ts", ""):
            book["target_exposure"] = plan["target"] = 0
        book["ledger"]["journal"] = book["ledger"]["journal"][-journal_max:]
        book["signal_seen"] = {k: day for k, day in book["signal_seen"].items() if day >= cutoff}
        book["trades"] = book["trades"][-200:]
    if "ipc_recovery" in data:
        data["ipc_recovery"] = {key: sorted(value) for key, value in data["ipc_recovery"].items()}
    _atomic_write(path, data)


def save_state(engine, force=False):
    """常规调用调度待保存变更。force=True 等待本次状态原子提交。"""
    if not _can_write(engine):
        return not engine.CFG["persist"]
    if force:
        mark_state_dirty(engine)
    job = _submit_snapshot(engine, "state", float(engine.CFG["save_interval"]), _capture_state,
                           flush=force)
    if force and job is not None:
        job.done.wait()
    poll_writers(engine)
    if force:
        return job is not None and job.success
    return not engine.g.state_failed


def load_state(engine):
    """只有明确不存在的文件才走首次启动。失败时原件留在原路径，重启仍受保护。"""
    if not engine.CFG["persist"]:
        return False
    path = engine.CFG["state_file"]
    try:
        try:
            source = open(path, encoding="utf-8")
        except FileNotFoundError:
            if os.path.lexists(path):
                raise
            return False
        with source:
            snap = json.load(source)
        if not isinstance(snap, dict) or type(snap.get("v")) is not int or snap["v"] not in (1, 2, 3):
            raise ValueError("快照格式或版本无效")
        version = snap["v"]
        if version == 3 or getattr(engine.g, "books", None):
            _load_books(engine, snap, version)
        else:
            if (snap.get("ledger") or {}).get("strategy_id", engine.CFG["strategy_id"]) != engine.CFG["strategy_id"]:
                raise ValueError("策略标识不匹配")
            _commit_snapshot(engine, _parse_snapshot(engine, snap, version))
        return True
    except (OSError, KeyError, ValueError, TypeError, AttributeError, OverflowError, RecursionError) as exc:
        engine.g.state_foreign = True
        engine.g.pos_synced = False
        raise RuntimeError("交易快照 %s 异常（%s），停止启动并保留原文件；请核对归属、恢复有效快照后重启" %
                           (path, exc)) from exc


def _load_books(engine, snap, version):
    """先校验所有账本和订单的归属。旧快照只归入中证500，新增标的从空仓开始。"""
    sid = engine.CFG["strategy_id"]
    if version in (1, 2):
        books = {"510500.SH": snap}
    elif version == 3 and snap["strategy_id"] == sid:
        books = snap["books"]
    else:
        raise ValueError("策略或版本不匹配")
    if not books or not engine.g.books:
        raise ValueError("缺少标的配置或账本")
    orders = snap["orders"] if version == 3 else snap.get("orders", {})
    if not isinstance(orders, dict):
        raise ValueError("委托表无效")
    grouped = {code: {} for code in books}
    for oid, order in orders.items():
        code = order["instrument"] if version == 3 else "510500.SH"
        if version != 1:
            if not order.get("status") or not portfolio.matches(engine, code, order["leg"], order["contract"]):
                raise ValueError("委托标的不匹配")
        grouped[code][oid] = dict(order, instrument=code)
    parsed, combined, ids = {}, {}, set()
    for code, row in books.items():
        if (row.get("ledger") or {}).get("strategy_id", sid) != sid:
            raise ValueError("账本策略不匹配")
        if code not in engine.g.books:
            if (any(row["pos"].get(k) for k in ("qty", "etf_qty", "hedge_qty")) or row.get("rebalance")
                    or row.get("fill_conflicts")
                    or any(o.get("status") not in engine.ORDER_TERMINAL for o in grouped[code].values())
                    or (row.get("ledger") or {}).get("positions")):
                raise ValueError("未启用标的仍有持仓或委托")
            continue
        with portfolio.select(engine, code):
            merged = dict(snap, **row)
            merged["orders"] = grouped[code]
            state = _parse_snapshot(engine, merged, version)
            if version == 3:
                _validate_book(engine, code, state)
            for leg, (key, qty, _) in engine.OPTION_LEGS.items():
                p = state["pos"]
                if p[qty] and not portfolio.matches(engine, code, leg, p[key]):
                    raise ValueError("持仓合约与标的不匹配")
            for contract, entry in (state.get("ledger") or {}).get("positions", {}).items():
                if not portfolio.matches(engine, code, entry["leg"], contract):
                    raise ValueError("账本合约与标的不匹配")
            parsed[code] = state
            combined.update(state["orders"])
            ids.update(state["recovery_order_ids"])
    for code, state in parsed.items():
        state.update(orders=combined, recovery_order_ids=ids)
        with portfolio.select(engine, code):
            _commit_snapshot(engine, state)
    if version < 3:
        engine.log("[接管] 旧快照归入 510500.SH，新标的空仓，等待账户对账")


def _validate_book(engine, code, state):
    """v3 持仓和分腿账本必须相符，禁止用空账本掩盖缺失的持仓。"""
    p = state["pos"]
    expected = {}
    if p["etf_qty"]:
        expected[code, "ETF"] = p["etf_qty"]
    for leg, (contract, qty, _) in engine.OPTION_LEGS.items():
        if p[qty]:
            expected[p[contract], leg] = p[qty]
    actual = {}
    for contract, row in state["ledger"]["positions"].items():
        legs = row.get("legs", {row["leg"]: row["qty"]})
        if (not legs or any(type(n) is not int or n <= 0 for n in legs.values())
                or sum(legs.values()) != row["qty"]):
            raise ValueError("分腿账本数量无效")
        for leg, n in legs.items():
            actual[contract, leg] = n
    if actual != expected:
        raise ValueError("持仓与分腿账本不一致 " + code)


def _parse_snapshot(engine, snap, version):
    """把快照完整解析 + 校验成一个临时状态对象，不修改任何 g 字段。

    旧版缺少的可选字段仍按旧协议恢复。
    """
    p = snap.get("pos", {})
    if not isinstance(p, dict) or (version == 3 and not {"etf_qty", "qty", "hedge_qty"} <= p.keys()):
        raise ValueError("持仓结构不完整")
    for key in ("qty", "etf_qty", "hedge_qty", "locked_qty"):
        if key == "locked_qty" and p.get(key) is None:
            continue
        if type(p.get(key, 0)) is not int or p.get(key, 0) < 0:
            raise ValueError("持仓数量无效 " + key)
    for key in ("entry_px", "etf_px", "hedge_px"):
        if key in p and (type(p[key]) not in (int, float) or not 0 <= p[key] < math.inf):
            raise ValueError("持仓成本无效 " + key)
    for code, qty, price in engine.OPTION_LEGS.values():
        if p.get(qty) and (not engine._is_option_code(p.get(code, ""))
                           or (version == 3 and not p.get(price))):
            raise ValueError("期权持仓合约或成本无效")
    if version == 3 and p.get("etf_qty") and not p.get("etf_px"):
        raise ValueError("ETF 成本缺失")
    for name in ("etf_day", "entry_day"):
        if p.get(name):
            datetime.datetime.strptime(p[name], "%Y%m%d")
    if version == 3 and p.get("locked_qty") is not None and p["locked_qty"] > p["etf_qty"]:
        raise ValueError("锁定份额超过持仓")
    conflicts = snap.get("fill_conflicts", {})
    if not isinstance(conflicts, dict):
        raise ValueError("成交冲突记录无效")
    pos = {"dir": int(p.get("dir", 0) or 0),
           "qty": int(p.get("qty", 0) or 0),
           "entry_px": float(p.get("entry_px", 0.0) or 0.0),
           "volume_multiple": valid_volume_multiple(p.get("volume_multiple")),
           "tp_done": bool(p.get("tp_done", False)),
           "entry_ts": p.get("entry_ts", "") or "",
           "entry_day": p.get("entry_day", "") or "",
           "contract": p.get("contract", "") or "",
           "strike": float(p.get("strike", 0.0) or 0.0),
           "expiry": p.get("expiry", "") or "",
           "delta": 0.0,  # 持仓 Delta 只接受重连后的有效行情
           "etf_qty": int(p.get("etf_qty", 0) or 0),
           "etf_px": float(p.get("etf_px", 0.0) or 0.0),
           "etf_day": p.get("etf_day", "") or "",
           "locked_qty": None if p.get("locked_qty") is None else max(0, int(p["locked_qty"])),
           "hedge_expiry": p.get("hedge_expiry", "") or "",
           "hedge_qty": int(p.get("hedge_qty", 0) or 0),
           "hedge_px": float(p.get("hedge_px", 0.0) or 0.0),
           "hedge_volume_multiple": valid_volume_multiple(p.get("hedge_volume_multiple")),
           "hedge_contract": p.get("hedge_contract", "") or "",
           "hedge_strike": float(p.get("hedge_strike", 0.0) or 0.0),
           "overnight_exit": p.get("overnight_exit"),
           "hedge_done_qty": int(p.get("hedge_done_qty", 0) or 0),
           "odd_unhedged": int(p.get("odd_unhedged", 0) or 0)}
    if "premium_cost" in p:
        costs = p["premium_cost"]
        if (not isinstance(costs, dict) or any(
                k not in engine.OPTION_LEGS or type(v) not in (float, int) or not 0 < v < math.inf
                for k, v in costs.items())):
            raise ValueError("期权成本无效")
        pos["premium_cost"] = dict(costs)
    # 旧版全额对冲后会将不足一张的余量单独记账。升级不追补历史仓位。
    if "hedge_done_qty" not in p and pos["hedge_qty"]:
        old_cover = pos["hedge_qty"] * abs(float(p.get("delta") or 0)) * pos["hedge_volume_multiple"]
        if pos["dir"] == 0 or old_cover + pos["odd_unhedged"] >= pos["etf_qty"]:
            pos["hedge_done_qty"] = pos["etf_qty"]

    cur_day = snap.get("day", "") or ""
    day_trades = int(snap.get("day_trades", 0) or 0)
    flat_tries = int(snap.get("flat_tries", 0) or 0)
    realized = float(snap.get("realized", 0.0) or 0.0)
    if not math.isfinite(realized):
        raise ValueError("已实现盈亏无效")
    # 旧快照没有休市估值。忽略无效的可选缓存，不能影响持仓接管。
    marks = snap.get("rest_marks")
    rest_marks = {}
    if isinstance(marks, dict):
        for code, item in marks.items():
            if (isinstance(item, list) and len(item) == 2
                    and isinstance(item[0], str) and len(item[0]) == 12 and item[0].isdigit()
                    and type(item[1]) in (float, int) and 0 < item[1] < math.inf):
                rest_marks[code] = item
    close_day, close_pnl = snap.get("close_day"), snap.get("close_pnl")
    if not (isinstance(close_day, str) and len(close_day) == 8 and close_day.isdigit()
            and close_day <= cur_day and type(close_pnl) in (int, float) and -math.inf < close_pnl < math.inf):
        close_day, close_pnl = "", 0.0

    day_start_equity = 0.0
    day_start_equity_day = ""
    baseline_day = snap.get("day_start_equity_day")
    if baseline_day == engine._market_day(time.time()):
        try:
            baseline = float(snap.get("day_start_equity", 0.0))
        except (TypeError, ValueError, OverflowError):
            baseline = 0.0
        if 0 < baseline < math.inf:
            day_start_equity = baseline
            day_start_equity_day = baseline_day

    trades = snap.get("trades") or []
    by_leg = dict.fromkeys(("ETF", "OPT", "HEDGE"), 0.0)
    saved = snap.get("realized_by_leg")
    if isinstance(saved, dict):
        for leg in by_leg:
            by_leg[leg] = float(saved.get(leg, 0.0))
    else:
        # 旧快照最多保留 200 条，无法归属的差额只计入组合。
        for trade in trades:
            if isinstance(trade, dict) and trade.get("leg") in by_leg:
                by_leg[trade["leg"]] += float(trade.get("pnl", 0.0))
    signal_seen = dict(snap.get("signal_seen") or {})

    if not isinstance(snap.get("orders", {}), dict):
        raise ValueError("委托表无效")
    if version == 1:
        if any(not oid or not isinstance(o, dict) or type(o.get("qty")) is not int or o["qty"] <= 0
               for oid, o in snap.get("orders", {}).items()):
            raise ValueError("旧委托缺少有效数量")
        legacy_orders = {
            oid: {"day": cur_day, "qty": order["qty"]}
            for oid, order in (snap.get("orders") or {}).items()
            if isinstance(order, dict) and order.get("qty") is not None
        }
        orders, recovery_ids = {}, set()
    else:
        legacy_orders = snap.get("legacy_orders") or {}
        orders, recovery_ids = {}, set(snap.get("recovery_order_ids", ()))
        for oid, order in (snap.get("orders") or {}).items():
            if (not oid or not isinstance(order, dict)
                    or order.get("status") not in engine.ORDER_TERMINAL.union(
                        {"SENT", "ACK", "PARTIAL", "WAIT_DEALS", "CANCEL_PENDING", "UNKNOWN"})
                    or order.get("profile") != ("stk" if order.get("leg") == "ETF" else "opt")
                    or order.get("side") not in ("BUY", "SELL")
                    or not portfolio.matches(engine, engine.settings()["etf_code"],
                                             order.get("leg"), order.get("contract", ""))
                    or type(order.get("qty")) is not int or order["qty"] <= 0
                    or type(order.get("filled")) is not int or not 0 <= order["filled"] <= order["qty"]):
                raise ValueError("委托归属、状态或数量无效")
            order["deal_ids"] = set(order.get("deal_ids", ()))
            if order.get("instrument", engine.settings()["etf_code"]) != engine.settings()["etf_code"]:
                raise ValueError("委托所属标的无效")
            if order.get("status") not in engine.ORDER_TERMINAL and (
                    type(order.get("sent_wall")) not in (int, float) or not math.isfinite(order["sent_wall"])
                    or not order.get("day") or "ts" not in order or not order.get("action")):
                raise ValueError("未结委托缺少重放信息")
            ids = set(map(str, order["deal_ids"]))
            for key, fill in order.get("fill_fees", {}).items():
                if (key not in ids or type(fill.get("qty")) is not int
                        or fill["qty"] <= 0 or not 0 < fill["price"] < math.inf
                        or not 0 <= fill["fee"] < math.inf or fill["kind"] not in ("actual", "estimated")
                        or ("multiple" in fill and not valid_volume_multiple(fill["multiple"]))):
                    raise ValueError("逐笔成交证据无效")
            if "volume_multiple" in order:
                order["volume_multiple"] = valid_volume_multiple(order["volume_multiple"])
            if "deferred_deals" in order:
                waiting = order.pop("deferred_deals")
                if isinstance(waiting, dict):
                    order["deferred_deals"] = {key: deal for key, deal in waiting.items()
                                               if isinstance(deal, dict) and deal.get("oid") == oid
                                               and str(deal.get("deal_id")) == key}
            order["restored"] = True
            if order["status"] not in engine.ORDER_TERMINAL:
                order["recovering"] = True
                recovery_ids.add(oid)
            orders[oid] = order

    ipc = snap.get("ipc_recovery")
    if ipc is not None and (
            not isinstance(ipc, dict) or not isinstance(ipc.get("profiles"), list)
            or not isinstance(ipc.get("orders"), list) or not ipc["profiles"]
            or any(profile not in ("stk", "opt") for profile in ipc["profiles"])
            or any(not isinstance(oid, str) for oid in ipc["orders"])):
        raise ValueError("拥塞接管快照格式无效")
    goal = snap.get("target_exposure")
    plan = snap.get("rebalance")
    if goal is not None and goal not in engine.exposure.LEVELS:
        raise ValueError("未知目标敞口")
    if plan is not None:
        if (not isinstance(plan, dict) or not plan.get("id") or plan.get("target") != goal
                or plan.get("stage") not in engine.exposure.LEVELS or plan.get("day") != cur_day
                or not isinstance(plan.get("attempts"), dict)
                or not all(k in plan for k in ("previous", "trigger", "action", "wall", "reason",
                                               "counted", "wait", "signal_id"))):
            raise ValueError("调仓计划无效")
    if not pos["qty"] and pos["etf_qty"] and pos["hedge_done_qty"] >= pos["etf_qty"] and pos["hedge_qty"]:
        pos["dir"] = 0
    state = {
        "fill_conflicts": conflicts, "pos": pos, "cur_day": cur_day, "day_trades": day_trades,
        "target_exposure": goal, "rebalance": plan,
        "optimized_day": snap.get("optimized_day", ""), "tail_day": snap.get("tail_day", ""),
        "last_decision": snap.get("last_decision", ""),
        "flat_tries": flat_tries, "realized": realized,
        "realized_by_leg": by_leg,
        "rest_marks": rest_marks, "close_day": close_day, "close_pnl": close_pnl,
        "day_start_equity": day_start_equity,
        "day_start_equity_day": day_start_equity_day,
        "trades": trades, "signal_seen": signal_seen,
        "legacy_orders": legacy_orders, "orders": orders,
        "recovery_order_ids": recovery_ids,
        "ledger": snap.get("ledger"),
        "reconcile_orders": snap.get("reconcile_orders"),
        "ipc_recovery": ipc,
    }
    trading_fees.restore(engine, snap, state)
    return state


def _commit_snapshot(engine, new):
    """把解析校验通过的快照一次性提交到 g（事务性，中途不再解析/校验）。"""
    g = engine.g
    g.pos = new["pos"]
    g.fill_conflicts = new["fill_conflicts"]
    g.last_decision = new["last_decision"]
    g.target_exposure, g.rebalance = new["target_exposure"], new["rebalance"]
    g.optimized_day, g.tail_day = new["optimized_day"], new["tail_day"]
    g.cur_day = new["cur_day"]
    g.day_trades = new["day_trades"]
    g.flat_tries = new["flat_tries"]
    g.realized = new["realized"]
    g.fees = new["fees"]
    g.realized_by_leg = new["realized_by_leg"]
    g.rest_marks = new["rest_marks"]
    g.close_day, g.close_pnl = new["close_day"], new["close_pnl"]
    g.day_start_equity = new["day_start_equity"]
    g.day_start_equity_day = new["day_start_equity_day"]
    g.trades = new["trades"]
    g.signal_seen = new["signal_seen"]
    g.legacy_orders = new["legacy_orders"]
    g.orders = new["orders"]
    g.recovery_order_ids = new["recovery_order_ids"]
    if new["ipc_recovery"]:
        ipc = new["ipc_recovery"]
        g.ipc_recovery = engine._new_ipc_recovery(ipc["profiles"], ipc["orders"])
        g.recovery_order_ids.update(ipc["orders"])
    engine._restore_ledger(new["ledger"])
    g.restarting_orders = bool(g.recovery_order_ids or g.legacy_orders
                                or new["reconcile_orders"] or g.ipc_recovery)
    if g.restarting_orders:
        engine.log("[接管] 恢复委托对账，暂停新单")
    if (g.pos["etf_qty"] > 0 or g.pos["qty"] > 0 or g.pos["hedge_qty"] > 0):
        engine.log("[接管] 恢复本地持仓 dir=%+d ETF %d 份 认沽 %d 张 对冲 %d 张 "
                   "日期=%s tp_done=%s（待券商对账确认）"
                   % (g.pos["dir"], g.pos["etf_qty"], g.pos["qty"],
                      g.pos["hedge_qty"], g.cur_day, g.pos["tp_done"]))


# ============================================================
# 历史行情缓存（独立于 engine_state.json）
# 仅恢复 TqSdk 数据。回补完成日期由引擎核验分片和覆盖后设置，随缓存保存。
# ============================================================
def _history_file(engine):
    return engine.CFG.get("history_file") or engine.CFG["state_file"] + ".history"


def _capture_history(engine):
    g = engine.g
    today = engine._market_day(time.time())
    cutoff = engine._days_ago(today, int(engine.CFG.get("bar_keep_days", 60)))
    data = {
        "v": 2,
        "source": "tqsdk",
        "wall": datetime.datetime.now().strftime("%Y%m%d%H%M%S"),
        "day": g.hist_download_day,
        # 行情记录是不可变 tuple。只复制会被主线程修改的容器。
        "bars": {code: list(buf) for code, buf in g.bars.items() if buf},
        "daily": {code: dict(rows) for code, rows in g.daily.items() if rows},
    }
    return partial(_write_history, _history_file(engine), data, cutoff, engine.CFG["stop_rate_n"])


def _write_history(path, data, cutoff, daily_limit):
    data["bars"] = {code: [row for row in rows if row[0][:8] >= cutoff]
                    for code, rows in data["bars"].items()}
    data["daily"] = {code: {day: rows[day] for day in sorted(rows)[-daily_limit:]}
                     for code, rows in data["daily"].items()}
    _atomic_write(path, data)


def save_history(engine, force=False):
    """调度历史缓存写入。force=True 用于直接调用时等待文件写好。"""
    if not _can_write(engine):
        return not engine.CFG["persist"]
    if force:
        mark_history_dirty(engine)
    job = _submit_snapshot(engine, "history", float(engine.CFG["hist_save_sec"]), _capture_history,
                           flush=force)
    if job is not None:
        engine.g.history_live_dirty = False
        if force:
            job.done.wait()
    poll_writers(engine)
    return not force or (job is not None and job.success)


def stop_writers(engine, timeout=5.0):
    if not _can_write(engine):
        return not engine.CFG["persist"]
    deadline = time.monotonic() + timeout
    sqlite_market = getattr(engine.g, "sqlite_market", False)
    if not sqlite_market and getattr(engine.g, "history_live_dirty", False):
        mark_history_dirty(engine)
    _submit_snapshot(engine, "state", 0, _capture_state, flush=True)
    writers = [_writer(engine, "state")]
    if not sqlite_market:
        _submit_snapshot(engine, "history", 0, _capture_history, flush=True)
        writers.append(_writer(engine, "history"))
    for writer in writers:
        writer.close()
    for writer in writers:
        if writer.thread is not None:
            writer.thread.join(max(0.0, deadline - time.monotonic()))
    poll_writers(engine)
    for writer in writers:
        if writer.stats()[0] < writer.revision:
            engine.log("[落盘] 退出时 %s 版本 %d 尚未提交" % (writer.name, writer.revision))
    return writers[0].stats()[0] >= writers[0].revision


def load_history(engine):
    """恢复行情历史到 g.bars / g.day_rows / g.daily，并还原 hist_download_day。

    无缓存、旧来源或读取失败时，由引擎请求 TqSdk 回补。
    day_rows / bar_ts 由 bars 重建；sigma_map / stop_rate 不恢复，交给
    _refresh_index_history 按 index_history_revision 重算。
    """
    if not engine.CFG["persist"]:
        return False
    path = _history_file(engine)
    if not os.path.isfile(path):
        return False
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except Exception as exc:
        engine.log("[历史缓存] 读取失败，忽略：%s" % exc)
        return False
    if not isinstance(data, dict) or data.get("v") != 2 or data.get("source") != "tqsdk":
        return False
    bars = data.get("bars")
    daily = data.get("daily")
    if not isinstance(bars, dict) or not isinstance(daily, dict):
        return False

    g = engine.g
    clean_bars = {}
    for code, rows in bars.items():
        if not isinstance(rows, list):
            continue
        ok = {row[0]: row for item in rows if (row := engine._history_row(item, minute=True))}
        if ok:
            clean_bars[code] = [ok[stamp] for stamp in sorted(ok)]
    g.bars = clean_bars
    g.bar_ts = {code: {r[0] for r in rows}
                for code, rows in clean_bars.items()}
    g.day_rows = {}
    for code, rows in clean_bars.items():
        dd = {}
        for r in rows:
            dd.setdefault(r[0][:8], []).append(r)
        g.day_rows[code] = dd

    clean_daily = {}
    for code, rows in daily.items():
        if not isinstance(rows, dict):
            continue
        d2 = {day: row[1:] for day, values in rows.items() if isinstance(values, list)
              and (row := engine._history_row([day, *values], minute=False))}
        if d2:
            clean_daily[code] = d2
    g.daily = clean_daily

    def check_book():
        g.hist_download_day = str(data.get("day") or "")

        # 完整性校验：若缓存 day 是「今日」但指数有效历史日数不足，说明上次下载
        # 中途崩溃/不完整，丢弃缓存触发重新下载，避免「已下载」误判导致不交易。
        today = engine._market_day(time.time())
        index, etf = engine.settings()["index_code"], engine.settings()["etf_code"]
        if (g.hist_download_day == today and not engine._history_covered(
                g.day_rows.get(index, {}), g.daily.get(index, {}),
                g.day_rows.get(etf, {}), g.daily.get(etf, {}), today)):
            engine.log("[历史缓存] TqSdk 缓存覆盖不足，重新回补")
            g.hist_download_day = ""

    engine.each_book(check_book)
    # 让 _refresh_index_history 检测到缓存变化并重算 sigma_map/stop_rate。
    g.index_history_revision = getattr(g, "index_history_revision", 0) + 1
    engine.log("[历史缓存] 恢复 %d 只标的历史，day=%s"
               % (len(clean_bars), g.hist_download_day))
    return True
