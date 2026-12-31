#coding:utf-8
# ============================================================
# 外部引擎 —— 全链路事件驱动：行情 -> 特征 -> 信号 -> 组合
#               -> 订单 -> 风控 -> 下发 -> 回报 -> 持仓 -> 归因
#
# 与 QMT 的关系：
#   本进程不 import 任何 QMT 模块，只通过共享内存收发报文。
#   所有耦合集中在这里，改策略、加风控、换归因都不需要动 QMT 侧。
#
# 并发模型（单线程策略核）：
#   两个读线程只负责把共享内存里的报文取出来塞进 event_queue，
#   策略核main_loop 串行消费，因此状态不需要加锁。
#   这一点很关键：事件驱动的价值在于"顺序可推理"，
#   一旦多个线程直接改持仓，回测与实盘就永远对不上了。
# ============================================================
import base64
import datetime
import hashlib
import json
import math
import os
import queue
import shutil
import struct
import subprocess
import sys
import threading
import time
import traceback
import uuid
from bisect import bisect_right
from collections import deque
from functools import partial

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from etf_mom import (
    account_guard,
    console_view,
    exposure,
    market_store,
    operations,
    order_pricing,
    portfolio,
    recovery,
    trading_fees,
)
from etf_mom.alerts import AlertDispatcher
from etf_mom.project_config import (
    MARKET_CHECK_DEFAULTS,
    OPTION_DATA_DEFAULTS,
    merge_settings,
    pick_option_month,
    read_config,
    strategy_id,
    validate_option_data,
)
from etf_mom.shm_protocol import (
    ShmRing,
    channels,
    contract_identity,
    usable_put_delta,
    valid_volume_multiple,
)
from market_adapter import load_tq_auth

# ============================================================
# 配置默认值。部署参数填写在 config_local.py 的 engine 字典中。
# ============================================================
CFG = {
    # 两个资金账户：ETF 在股票账户、期权在期权账户，各跑一个 QMT 适配器
    "profiles":         ("stk", "opt"),

    # ---- 标的：信号看指数，交易看 ETF，仓位落在期权 ----
    "index_code":       MARKET_CHECK_DEFAULTS["index_code"],     # 信号源：中证500指数
    "etf_code":         MARKET_CHECK_DEFAULTS["etf_code"],     # 标的 ETF：只取价，不持仓
    "opt_underlying":   "510500.SH",     # 期权标的
    "risk_free_rate":   MARKET_CHECK_DEFAULTS["risk_free_rate"],            # 传给 TqSdk query_option_greeks 的年化无风险利率

    "lookback_days":    MARKET_CHECK_DEFAULTS["lookback_days"],
    "min_hist_days":    MARKET_CHECK_DEFAULTS["min_hist_days"],
    "m":                0.7,
    # 开仓决策时点（bar 结束时刻的 HHMM）。适配器已改用「时间门槛」在 bar 定稿后
    # 秒级推送（bar_settle_sec 缓冲），引擎在其后即刻决策，不再有「等下一根 bar 才
    # 推」带来的约 60s 滞后。这里填的是 bar 本身的时间戳，不是下单时刻。
    "decision_times":   ("1029", "1129", "1359"),

    # 盘中按目标敞口调仓，隔夜结构在首个决策点合并优化。
    "flat_time":        "1455",
    "exposure_tolerance": 0.02,
    "flat_max_tries":   4,      # 每阶段同一交易腿同方向最多下发轮数
    "stop_rate_n":      MARKET_CHECK_DEFAULTS["stop_rate_n"],
    "min_sigma":        0.0008,
    "allow_short":      True,

    # 空头额外缓冲：买认沽要付 theta，突破幅度不够时方向对了也亏钱。
    # 要求跌破 下界×(1-short_buffer_rate) 才做空，把时间价值和对冲成本先覆盖掉。
    "short_buffer_rate": 0.0015,

    # 期权合约选择
    "opt_month_mode":   MARKET_CHECK_DEFAULTS["opt_month_mode"],   # front=当月（临期切次月）/ next=固定次月
    "min_days_expiry":  MARKET_CHECK_DEFAULTS["min_days_expiry"],         # 剩余自然日少于此值，当月合约不再开新仓
    "opt_slip_pct":     0.02,      # 期权买入挂 last×1.02、卖出挂 last×0.98
    "opt_commission":   5.0,       # 元/张/边，来回按 2 边计
    "etf_slip_pct":     0.001,     # ETF 挂单价偏移 0.1%
    "retry_opponent_price": True, # 补单优先使用偏移范围内的对手价
    "order_book_max_age": 5.0,    # 盘口可用秒数，超时只使用有效参考价计算边界
    "etf_commission_rate": 0.00005,  # ETF 佣金占成交金额的小数比例
    # 认沽保护和方向仓分别记账，按逐腿 Delta 折合 ETF 份额。

    "target_notional":  0.8,       # 期权买方杠杆高，名义敞口别打满
    # 策略金额：>0 时作为固定仓位基准，覆盖动态账户权益。买入金额/权利金
    # 上限/名义敞口都按它算，不再随账户权益波动。0 表示不启用（用账户权益）。
    "strategy_capital": 0.0,
    "max_notional_x":   1.2,
    "daily_max_loss":   0.03,
    "max_trades_day":   4,
    "instruments": [], "stock_allocation_mode": "priority", "allow_hedge_budget_borrow": True,

    # 演练/回测模式下的初始本金（无账户回报时 _equity() 的兜底值）。
    # 实盘不会误用：开仓前 _directional_open_block() 强制等待"当日双账户
    # 资金快照 + 日初权益"，账户未就绪时到不了用 init_equity 算仓位那一步。
    "init_equity":      1000000.0,

    # 手工兜底：OPT 链查询失败时直接指定合约编码
    "opt_contract_override": MARKET_CHECK_DEFAULTS["opt_contract_override"],
    "heartbeat_timeout": 8.0,
    "order_timeout":    60.0,
    "order_query_sec":  5.0,
    "order_submit_sec": 30.0,
    "open_retry_sec":   180.0,
    "chain_retry_sec":  5.0,
    "chain_timeout":    75.0,
    **OPTION_DATA_DEFAULTS,
    "retry_quote_sec":  120.0,
    "quote_stale_sec":  180.0,   # 行情断流判定阈值（秒）：盘中 ETF 报价超此未更新则告警
    "decision_lag_warn_sec": 10.0,  # 决策延迟告警阈值（秒）：bar 定稿后超此未决策则告警
    "verbose":          True,

    # ---- 控制台周期性心跳（无人值守可观测）----
    # 引擎空闲时（无成交/无告警）长时间不打印，控制台会显得"卡死"，运维难以
    # 判断是活着还是挂了。心跳每 heartbeat_interval 秒分标的输出关键指标（状态/
    # 风控/进度/绩效），走 log()（受 verbose 控制，verbose=False 即静默）。
    # 环境变量 IM_HEARTBEAT_OFF=1 关闭；IM_HEARTBEAT_SEC 覆盖默认间隔（默认 60s）。
    "heartbeat_enabled": os.environ.get("IM_HEARTBEAT_OFF", "") not in ("1", "true"),
    "heartbeat_interval": float(os.environ.get("IM_HEARTBEAT_SEC", "60") or 60),

    # ---- 重启接管 ----
    # 引擎是外部进程，允许写文件（只有 QMT 内置解释器被禁）。
    # 每次持仓/成交变化落盘，重启后先恢复本地状态，再与券商对账。
    # 策略标识：策略持仓账本的归属主键。多策略共账户部署时，每个策略用
    # 独立 state_file + 不同 strategy_id，加载账本时会校验标识匹配，
    # 防止一个策略误读/覆盖另一个策略的持仓。
    "strategy_id":      os.environ.get("IM_STRATEGY_ID", "default"),
    "state_file":       os.environ.get("IM_STATE_FILE")
                        or os.path.join(HERE, "state", "engine_state.json"),
    # 旧 JSON 缓存的导入路径，SQLite 行情库在同一路径后追加 .sqlite3。
    "history_file":     os.environ.get("IM_HISTORY_FILE")
                        or os.path.join(HERE, "state", "engine_history_tqsdk.json"),
    "hist_save_sec":    float(os.environ.get("IM_HIST_SAVE_SEC", "30") or 30),
    "persist":          os.environ.get("IM_STATE_OFF", "") not in ("1", "true"),
    "save_interval":    2.0,      # 状态落盘最小间隔（秒）

    # ---- 决策审计日志（append-only JSONL，独立落盘，不进报单备注）----
    # 无人值守下，事后排查"为什么这一单会下 / 为什么没下"只能靠结构化事件流。
    # 审计事件与券商报单备注（order_remark / oid）完全解耦：备注有 24 字节
    # 上限，绝不能塞审计信息，否则 oid 被截断、成交回报对不上。审计走独立
    # 文件、独立异步线程，慢盘写入不阻塞策略核主循环。
    "audit_file":       os.environ.get("IM_AUDIT_FILE")
                        or os.path.join(HERE, "state", "engine_audit.jsonl"),
    "audit_enabled":    os.environ.get("IM_AUDIT_OFF", "") not in ("1", "true"),
    "audit_max_bytes":  32 * 1024 * 1024,   # 单文件上限，超限轮转备份

    # ---- 外部告警监控（统一邮件通道）----
    # 引擎是外部进程，允许用标准库 smtplib。告警异步发送、绝不阻塞策略核，
    # 失败只记录不中断交易。SMTP 参数可用本地配置或环境变量提供。
    # 未配置 SMTP 主机时告警通道自动降级为「仅记录、不发送」，不报错。
    "alerts_enabled":   os.environ.get("IM_ALERTS_ON", "") in ("1", "true"),
    "smtp_host":        os.environ.get("IM_SMTP_HOST", ""),
    "smtp_port":        465,
    "smtp_ssl":         True,
    "smtp_starttls":    False,
    "smtp_user":        os.environ.get("IM_SMTP_USER", ""),
    "smtp_password":    os.environ.get("IM_SMTP_PASSWORD", ""),
    "smtp_from":        os.environ.get("IM_SMTP_FROM", ""),
    "smtp_to":          os.environ.get("IM_SMTP_TO", ""),
    "alert_file":       os.environ.get("IM_ALERT_FILE")
                        or os.path.join(HERE, "state", "engine_alerts.jsonl"),
    "alert_cooldown":   300.0,

    # ---- 数据资产生命周期（P2）----
    # 内存：bars/day_rows/bar_ts/daily 只增不减，跨日持续运行时在换日处清理
    # 旧交易日数据，保留最近 bar_keep_days 个日历日，防长期无人值守内存耗尽。
    # 引擎某天重启时这些缓存从空重新回补，天然无需清理——故本清理不引入
    # 跨日重启需求，也不依赖引擎跨日持续运行。
    # 磁盘：定期检查状态目录剩余空间，低于阈值告警；不自动删 .corrupt 备份
    #（那是重要证据，人工确认后再清）。
    "bar_keep_days":    60,       # 分钟线/日线保留的日历日数（> min_hist_days）
    "order_keep_days":  7,        # 订单/信号幂等键保留的日历日数
    "disk_warn_free_mb": 200,     # 磁盘剩余空间告警阈值（MB）
    "disk_check_sec":   300,      # 磁盘水位检查间隔（秒）
    "max_seconds":      float(os.environ.get("IM_MAX_SECONDS", "0") or 0),

}

_ENV_SETTINGS = {
    "heartbeat_enabled": "IM_HEARTBEAT_OFF", "heartbeat_interval": "IM_HEARTBEAT_SEC",
    "strategy_id": "IM_STRATEGY_ID", "state_file": "IM_STATE_FILE", "history_file": "IM_HISTORY_FILE",
    "hist_save_sec": "IM_HIST_SAVE_SEC", "persist": "IM_STATE_OFF",
    "audit_file": "IM_AUDIT_FILE", "audit_enabled": "IM_AUDIT_OFF",
    "alerts_enabled": "IM_ALERTS_ON", "alert_file": "IM_ALERT_FILE",
    "max_seconds": "IM_MAX_SECONDS",
    **{key: "IM_" + key.upper() for key in ("smtp_host", "smtp_user", "smtp_password", "smtp_from", "smtp_to")},
}


def _apply_local_config():
    config = read_config()
    overrides = {key: value for key, value in config["engine"].items()
                 if _ENV_SETTINGS.get(key, "") not in os.environ}
    for key in ("option_mult", "assumed_delta", "implied_vol", "open_flat_time", "tp_frac", "premium_cap"):
        overrides.pop(key, None)  # 兼容旧配置，忽略已废弃的参数。
    if "short_buffer" in overrides:
        if "short_buffer_rate" in overrides:
            raise ValueError("做空缓冲请使用唯一的数字字段 short_buffer_rate")
        overrides["short_buffer_rate"] = overrides.pop("short_buffer")
    if "etf_commission_bp" in overrides:
        basis_points = overrides.pop("etf_commission_bp")
        if "etf_commission_rate" in overrides or type(basis_points) not in (int, float):
            raise ValueError("ETF 佣金请使用唯一的数字字段 etf_commission_rate")
        overrides["etf_commission_rate"] = basis_points / 10000
    # 读取旧版配置的邮件数字和开关，当前配置使用 JSON 数字和布尔值。
    for key, convert in (("smtp_port", int), ("alert_cooldown", float)):
        if isinstance(overrides.get(key), str):
            try:
                overrides[key] = convert(overrides[key])
            except ValueError:
                raise ValueError(f"配置的 engine.{key} 必须是数字") from None
    for key in ("smtp_ssl", "smtp_starttls"):
        value = overrides.get(key)
        if isinstance(value, str) and value.lower() in ("0", "1", "false", "true"):
            overrides[key] = value.lower() in ("1", "true")
    resolved = merge_settings(CFG, overrides, "engine")
    resolved["strategy_id"] = strategy_id(config)
    for key in ("state_file", "history_file", "audit_file", "alert_file"):
        if key in overrides:
            resolved[key] = os.path.join(HERE, resolved[key])
    CFG.update(resolved)

ORDER_TERMINAL = frozenset(("FILLED", "CANCELED", "REJECTED"))
OPTION_LEGS = {"OPT": ("contract", "qty", "entry_px"),
               "HEDGE": ("hedge_contract", "hedge_qty", "hedge_px")}
POSITION_MULTIPLIER = {"OPT": "volume_multiple", "HEDGE": "hedge_volume_multiple"}
LEDGER_JOURNAL_MAX = 200   # 策略持仓账本保留的变动流水条数上限
AUDIT_BATCH_MAX = 1000      # 审计后台线程每次落盘批量的上限
QMT_OPTION_RIGHT = 0
QMT_TERMINAL = {53: "CANCELED", 54: "CANCELED", 56: "FILLED", 57: "REJECTED"}
QMT_ACTIVE = {48: "ACK", 49: "ACK", 50: "ACK", 51: "CANCEL_PENDING",
              52: "CANCEL_PENDING", 55: "PARTIAL"}
MARKET_TZ = datetime.timezone(datetime.timedelta(hours=8))


def log(msg):
    if CFG["verbose"]:
        print(console_view.message(datetime.datetime.now().strftime("%H:%M:%S"), str(msg)))


def _strategy_tag(sid):
    """将策略标识编码为 12 字符的 72 位标签，与适配器逐字节一致。"""
    raw = hashlib.sha256(("strategy:v2:" + str(sid or "")).encode("utf-8")).digest()
    return base64.urlsafe_b64encode(raw[:9]).decode("ascii")


def _new_oid():
    """生成报单备注：版本 J、12 字符策略标签、10 字符随机串，共 23 字节。"""
    return ("J" + _strategy_tag(CFG["strategy_id"])
            + base64.urlsafe_b64encode(os.urandom(8)).decode("ascii")[:10])


class G(portfolio.BookFields):
    pass


g = G()


def settings():
    return g._current["settings"] if hasattr(g, "_current") else CFG


def each_book(fn, *args):
    return portfolio.each(_engine_module, fn, *args)


def local_orders():
    if not getattr(g, "books", None):
        return g.orders
    code = settings()["etf_code"]
    return {oid: o for oid, o in g.orders.items() if o.get("instrument") == code}


def _is_index(code):
    return code in _market_symbols() and code not in portfolio.codes(_engine_module)


# ============================================================
# 决策审计日志（append-only JSONL，异步落盘）
#
# 设计要点：
#   1. 事件是「结构化流水」：每条一行 JSON，append 追加，天然可 grep / 可重放。
#   2. 异步：策略核单线程里只做 enqueue（O(1)），真正写盘交给后台线程，
#      慢盘 / 网络盘不会拖慢行情到下单的时延。
#   3. 与券商报单备注（oid）彻底解耦：oid 有 24 字节上限，审计字段再多也
#      不碰 oid，绝不为了审计信息去加长报单备注导致成交回报对不上。
#   4. 轮转：单文件超限时改名备份（.1），保证长期无人值守不会把盘写满。
# ============================================================
def _audit_now_iso():
    return datetime.datetime.now(MARKET_TZ).isoformat(timespec="milliseconds")


def _audit(event, **fields):
    """入队一条审计事件；失败静默（审计绝不影响交易主路径）。"""
    if getattr(g, "books", None):
        order = g.orders.get(fields.get("oid"), {})
        fields.setdefault("instrument", order.get("instrument", settings()["etf_code"]))
    if not CFG.get("audit_enabled", True):
        return
    q = getattr(g, "audit_q", None)
    if q is None:
        return
    rec = {"ts": _audit_now_iso(), "day": getattr(g, "cur_day", ""),
           "strategy_id": CFG.get("strategy_id", "default"), "evt": event}
    rec.update(fields)
    try:
        q.put_nowait(rec)
    except queue.Full:
        # 队列塞满（极端背压）时丢审计也不能卡交易。
        pass


def _alert(level, code, message, **ctx):
    """统一告警入口：整理必要信息后交告警通道（邮件）异步发送。

    未启用告警通道（alerts_enabled=False）时静默返回，不影响任何现有逻辑。
    告警通道自身绝不抛异常、绝不阻塞策略核。
    """
    dispatcher = getattr(g, "alert_dispatcher", None)
    if dispatcher is None:
        return
    if getattr(g, "books", None):
        ctx.setdefault("instrument", settings()["etf_code"])
    dispatcher.emit(level, code, message,
                    day=getattr(g, "cur_day", ""),
                    strategy_id=CFG.get("strategy_id", "default"), **ctx)


# ============================================================
# P2：配置一致性校验 + 数据资产生命周期 + 三方对账闭环
#
# 与「QMT 跨日重启、引擎不跨日重启」的关系：
#   引擎既允许跨日持续运行（换日逻辑在 _on_index_bar 里重置日内状态），
#   也允许某天重启（bootstrap 从状态文件恢复 + 券商对账重建）。下面这些
#   逻辑只在「启动时」或「换日时」或「券商持仓回报时」触发，任何一种触发
#   路径都不要求引擎跨日重启，也不依赖引擎跨日持续运行。
# ============================================================
def _days_ago(day_str, n):
    """返回 day_str 往前 n 个日历日的 YYYYMMDD；非法输入回退到很早的日期。"""
    try:
        d = datetime.datetime.strptime(str(day_str)[:8], "%Y%m%d")
        return (d - datetime.timedelta(days=int(n))).strftime("%Y%m%d")
    except (TypeError, ValueError):
        return "00000000"


def _order_keep_cutoff(today):
    """订单/信号幂等键保留截止日（统一口径：order_keep_days 单一来源）。

    换日清理（_prune_intraday_data）与状态落盘（save_state）共用此口径，
    避免一处硬编码 7 天、一处读配置的分歧。
    """
    return _days_ago(today, int(CFG.get("order_keep_days", 7)))


def _validate_cfg():
    """启动时配置一致性校验：致命配置错误拒启动（fail-fast）。

    只在引擎启动那一刻校验一次，与跨日无关：配置合法则跨日持续运行、
    某天重启都无需再校验；配置非法则立即退出，而不是拖到无人值守运行期
    才以「误单 / 崩溃」的形式暴露。告警通道此时尚未初始化，失败只 log + raise。
    """
    problems = []

    def bad_hhmm(val):
        v = str(val or "")
        return not (len(v) == 4 and v.isdigit()
                    and 0 <= int(v[:2]) <= 23 and 0 <= int(v[2:]) <= 59)

    def pos_num(v):
        return isinstance(v, (int, float)) and math.isfinite(float(v)) and v > 0

    if bad_hhmm(CFG.get("flat_time")):
        problems.append("flat_time 不是合法 HHMM")
    decisions = CFG.get("decision_times") or ()
    if not decisions or any(not isinstance(v, str) or bad_hhmm(v) or v >= str(CFG.get("flat_time")) for v in decisions):
        problems.append("decision_times 必须包含尾盘归零前的有效决策时间")
    tol = CFG.get("exposure_tolerance")
    if type(tol) not in (float, int) or not 0 <= tol < 0.25:
        problems.append("exposure_tolerance 必须在 [0,0.25) 内")

    if not pos_num(CFG.get("m", 0)):
        problems.append("m 必须 > 0")
    try:
        validate_option_data(CFG)
    except ValueError as exc:
        problems.append(str(exc))
    rate = CFG.get("risk_free_rate")
    if type(rate) not in (int, float) or not math.isfinite(rate):
        problems.append("risk_free_rate 必须是有限数值")
    sc = CFG.get("strategy_capital", 0)
    if not (isinstance(sc, (int, float)) and math.isfinite(float(sc)) and sc >= 0):
        problems.append("strategy_capital 必须 >= 0")
    dml = CFG.get("daily_max_loss", 0)
    if not (isinstance(dml, (int, float)) and 0 < dml < 1):
        problems.append("daily_max_loss 必须在 (0,1)")
    tn = CFG.get("target_notional", 0)
    for key in ("etf_commission_rate", "opt_commission"):
        value = CFG.get(key)
        if type(value) not in (float, int) or not 0 <= value < math.inf:
            problems.append(key + " 必须为有限非负数")
    if not (type(tn) in (int, float) and 0 < tn <= 1):
        problems.append("target_notional 必须在 (0,1]")
    mnx = CFG.get("max_notional_x", 0)
    if not (isinstance(mnx, (int, float)) and mnx >= 1):
        problems.append("max_notional_x 必须 >= 1")
    rows = portfolio.enabled(CFG)
    if len(rows) > 1 and any((CFG.get("opt_contract_override") or {}).values()):
        problems.append("多标的模式不能共用手工期权合约")
    if CFG.get("stock_allocation_mode") not in ("priority", "proportional"):
        problems.append("stock_allocation_mode 必须是 priority 或 proportional")
    if type(CFG.get("retry_opponent_price")) is not bool:
        problems.append("retry_opponent_price 必须为布尔值")
    if type(CFG.get("order_book_max_age")) not in (int, float) or not pos_num(CFG["order_book_max_age"]):
        problems.append("order_book_max_age 必须为正的有限秒数")
    for key in ("etf_slip_pct", "opt_slip_pct"):
        if type(CFG.get(key)) not in (int, float) or not 0 <= CFG[key] < 1:
            problems.append(key + " 必须在 [0,1) 内")
    if not (isinstance(CFG.get("flat_max_tries", 0), int)
            and CFG["flat_max_tries"] >= 1):
        problems.append("flat_max_tries 必须 >= 1 的整数")
    if not pos_num(CFG.get("min_sigma", 0)):
        problems.append("min_sigma 必须 > 0")
    try:
        market_store.retention_limits(CFG)
    except ValueError as exc:
        problems.append(str(exc))

    for key in ("index_code", "etf_code", "opt_underlying"):
        code = str(CFG.get(key, ""))
        head = code.split(".")[0]
        if not (len(head) == 6 and head.isdigit()):
            problems.append("%s 不是 6 位数字代码: %r" % (key, code))

    if not CFG.get("profiles"):
        problems.append("profiles 不能为空")
    for p in CFG.get("profiles", ()):
        if p not in ("stk", "opt"):
            problems.append("未知账户类型 %r（只支持 stk/opt）" % p)
    if not str(CFG.get("strategy_id", "")).strip():
        problems.append("strategy_id 不能为空")

    if problems:
        msg = "配置校验失败：" + "；".join(problems)
        log("[配置] " + msg)
        raise ValueError(msg)
    log("[配置] 启动配置校验通过")


def _prune_intraday_data(today):
    """换日时清理旧交易日数据，防长期无人值守内存只增不减。

    只在 _on_index_bar 换日（cur_day 切换）时调用一次：保留最近
    bar_keep_days 个日历日的行情缓存、order_keep_days 个日历日的订单与
    信号幂等键。引擎某天重启时 g.bars 等从空重新回补，天然无需清理，
    故本函数不引入跨日重启需求、也不依赖引擎跨日持续运行。
    """
    order_cutoff = _order_keep_cutoff(today)
    if not getattr(g, "sqlite_market", False):
        bar_cutoff = _days_ago(today, int(CFG.get("bar_keep_days", 60)))
        for code in list(g.bars.keys()):
            buf = g.bars.get(code, [])
            if buf:
                kept = [r for r in buf if r[0][:8] >= bar_cutoff]
                if len(kept) != len(buf):
                    g.bars[code] = kept
            ts_set = g.bar_ts.get(code)
            if ts_set:
                kept_ts = {t for t in ts_set if t[:8] >= bar_cutoff}
                if len(kept_ts) != len(ts_set):
                    g.bar_ts[code] = kept_ts
            days = g.day_rows.get(code, {})
            for d in [x for x in days if x < bar_cutoff]:
                days.pop(d, None)
        for code, daily in g.daily.items():
            days = sorted(daily)[-CFG["stop_rate_n"]:]
            g.daily[code] = {day: daily[day] for day in days}

    each_book(lambda: setattr(g, "signal_seen", {k: d for k, d in g.signal_seen.items() if d >= order_cutoff}))

    for oid in list(g.orders.keys()):
        order = g.orders.get(oid)
        if (order and order.get("status") in ORDER_TERMINAL
                and order.get("day", "") and order.get("day", "") < order_cutoff
                and oid not in g.recovery_order_ids):
            g.orders.pop(oid, None)
            g.live_missing.discard(oid)
            g.query_notices.pop(oid, None)


def _check_disk_watermark(now):
    """定期检查状态目录所在磁盘剩余空间，低于阈值告警（不自动删文件）。"""
    if now - getattr(g, "_last_disk_check", 0.0) < float(CFG.get("disk_check_sec", 300)):
        return
    g._last_disk_check = now
    try:
        state_dir = os.path.dirname(os.path.abspath(CFG.get("state_file") or "")) or HERE
        free = shutil.disk_usage(state_dir).free
    except Exception as exc:
        log("[磁盘] 水位检查失败：%s" % exc)
        return
    free_mb = free / (1024 * 1024)
    warn_mb = float(CFG.get("disk_warn_free_mb", 200))
    if free_mb < warn_mb:
        _alert("WARNING", "disk_low_space",
               "状态目录剩余磁盘空间不足：%.0f MB（阈值 %.0f MB）"
               % (free_mb, warn_mb),
               free_mb=round(free_mb, 1), warn_mb=warn_mb, dir=state_dir)


def _audit_writer_loop():
    """后台线程：批量把审计事件追加到 JSONL，超限轮转。

    退出哨兵是 None：第一个 None 会让 get() 直接返回；若在批量收集阶段
    get_nowait() 先拿到 None，则本次批处理完成后立即返回，不再阻塞。
    """
    path = CFG["audit_file"]
    while True:
        item = g.audit_q.get()
        if item is None:            # 退出哨兵
            return
        batch = [item]
        stop = False
        try:
            while len(batch) < AUDIT_BATCH_MAX:
                nxt = g.audit_q.get_nowait()
                if nxt is None:     # 哨兵不能吞进 batch，否则下一轮 get() 会阻塞
                    stop = True
                    break
                batch.append(nxt)
        except queue.Empty:
            pass
        try:
            d = os.path.dirname(path)
            if d and not os.path.isdir(d):
                os.makedirs(d)
            if os.path.isfile(path) and os.path.getsize(path) > CFG["audit_max_bytes"]:
                backup = path + ".1"
                try:
                    os.replace(path, backup)
                except OSError:
                    pass
            with open(path, "a", encoding="utf-8") as f:
                for rec in batch:
                    if rec is None:
                        continue
                    f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
                f.flush()
                os.fsync(f.fileno())
        except Exception as exc:
            log("[审计] 落盘失败：%s" % exc)
        if stop:
            return


def _audit_start():
    """在 bootstrap 里启动审计后台线程；audit_enabled=False 时不启动。"""
    g.audit_q = queue.Queue()
    g.audit_thread = threading.Thread(target=_audit_writer_loop, daemon=True)
    g.audit_thread.start()


def _audit_stop():
    """退出前把剩余事件刷盘；用哨兵优雅收尾。"""
    q = getattr(g, "audit_q", None)
    if q is not None:
        try:
            q.put(None, timeout=0.5)
        except queue.Full:
            pass
    t = getattr(g, "audit_thread", None)
    if t is not None and t.is_alive() and t is not threading.current_thread():
        t.join(timeout=2.0)


# ============================================================
# 事件总线：注册 + 投递 + 串行分发
# ============================================================
class Bus(object):
    def __init__(self):
        self._handlers = {}
        self.q = queue.Queue(maxsize=2048)
        self.market_q = queue.Queue(maxsize=1024)
        self._tick = threading.Event()
        self._wake = threading.Event()
        self.error_count = 0   # handler 异常计数，暴露被静默吞掉的逻辑错误

    def on(self, etype, fn):
        self._handlers.setdefault(etype, []).append(fn)

    def emit(self, etype, payload=None):
        if etype == "sys.tick":
            self._tick.set()
        else:
            inbox = self.market_q if etype.startswith("mkt.") else self.q
            try:
                inbox.put_nowait((etype, payload))
            except queue.Full:
                return False
        self._wake.set()
        return True

    def dispatch_pending(self):
        self._wake.clear()
        processed = self._tick.is_set()
        if processed:
            self._tick.clear()
            self.dispatch("sys.tick", None)
        for inbox, budget in ((self.q, 64), (self.market_q, 32)):
            for _ in range(budget):
                try:
                    event = inbox.get_nowait()
                except queue.Empty:
                    break
                processed = True
                self.dispatch(*event)
        queue_at = getattr(g, "execution_queue", {})
        if queue_at and time.time() >= min(r["first"] for r in queue_at.values()) + 2:
            self.dispatch("sys.allocate", None)
        if not processed:
            self._wake.wait(0.05)

    def dispatch(self, etype, payload):
        for fn in self._handlers.get(etype, []):
            try:
                fn(payload)
            except Exception:
                self.error_count += 1
                log("handler 异常 #%d event=%s\n%s"
                    % (self.error_count, etype, traceback.format_exc()))


# ============================================================
# 网关：共享内存 <-> 事件
# ============================================================
class Gateway(object):
    """各资金账户和行情进程使用独立共享内存通道。"""

    def __init__(self, bus, profile=""):
        self.bus = bus
        self.profile = profile
        self.prefix = (profile + ".") if profile else ""
        self.md = None
        self.cmd = None
        self.rpt = None
        self._stop = threading.Event()
        self._readers = {}
        self._last_read_poll = {}

    def attach(self, wait=60.0):
        ch = channels(self.profile, CFG.get("strategy_id", ""))
        try:
            for kind, (name, size, capacity) in ch.items():
                setattr(self, kind, ShmRing(name, size, capacity, create=False, wait=wait))
        except Exception:
            self.stop()
            raise

    def start(self):
        for kind, ring in (("md", self.md), ("rpt", self.rpt)):
            if ring is None:
                continue
            self._last_read_poll[kind] = time.monotonic()
            reader = threading.Thread(target=self._reader, args=(ring, kind), daemon=True)
            self._readers[kind] = reader
            reader.start()

    def _reader(self, ring, kind):
        pending = deque()
        while not self._stop.is_set():
            try:
                if not pending:
                    pending.extend(ring.pop_all(limit=32))
            except Exception as e:
                log("读 %s 失败 %s: %s" % (ring.name, kind, e))
                self._stop.wait(0.2)
                continue
            had_messages = bool(pending)
            while pending and not self._stop.is_set():
                m = pending[0]
                t = m["t"].lower()  # pop_all 已校验消息对象和类型字段
                if kind != "md" or t in ("hist", "hist_d", "hist_cal", "hist_done", "bar",
                                             "bar_update", "bar_history", "quote", "greeks", "snap"):
                    if not self.bus.emit(self.prefix + kind + "." + t, m):
                        break
                pending.popleft()
            self._last_read_poll[kind] = time.monotonic()
            self._stop.wait(0.005 if had_messages else 0.01)

    def stalled_readers(self):
        if self._stop.is_set():
            return []
        now = time.monotonic()
        return [kind for kind, reader in self._readers.items()
                if not reader.is_alive()
                or now - self._last_read_poll[kind] >= CFG["heartbeat_timeout"]]

    def send(self, obj, timeout=0.05):
        kind = obj.get("t")
        urgent = kind == "CANCEL" or (kind == "QUERY" and (
            obj.get("ipc_recovery") is True or obj.get("verify_missing") is True))
        reserve = min(16, self.cmd.capacity - 1) if self.profile in ("stk", "opt") and not urgent else 0
        return self.cmd.push(obj, timeout=timeout, reserve=reserve)

    def alive(self):
        try:
            return self.rpt.peer_alive(int(CFG["heartbeat_timeout"] * 1000))
        except Exception:
            return False

    def stop(self):
        self._stop.set()
        for reader in self._readers.values():
            reader.join(timeout=0.5)
        for r in (self.md, self.cmd, self.rpt):
            if r:
                r.close()


class Router(object):
    """行情命令发往 mkt，交易命令发往对应资金账户。"""

    def __init__(self, gws, market=None):
        self.gws = gws
        self.market = market

    def send(self, obj, timeout=0.05):
        t = obj.get("t")
        if t in ("SUB", "UNSUB", "HIST_REQ", "OPTLIST"):
            return bool(self.market and self.market.send(obj, timeout=timeout))
        profile = obj.get("profile")
        if t == "ORDER":
            profile = "stk" if obj.get("kind") == "ETF" else "opt"
            if obj.get("profile") not in (None, "", profile):
                return False
        if profile:
            gw = self.gws.get(profile)
            return bool(gw and gw.send(obj, timeout=min(timeout, 0.05)))
        if t not in ("QUERY", "PING"):
            return False

        ok = True        # QUERY / PING 广播到两个账户
        for gw in self.gws.values():
            ok = gw.send(obj, timeout=0) and ok
        return ok

    def alive(self):
        return all(gw.alive() for gw in self.gws.values())

    def stop(self):
        for gw in self.gws.values():
            gw.stop()
        if self.market:
            self.market.stop()


# ============================================================
# 行情缓冲与特征
# ============================================================
def _hhmm(ts):
    return ts[8:12]


def _day(ts):
    return ts[:8]


def _invalidate_vwap(code, ts):
    with portfolio.select(_engine_module, getattr(g, "routes", {}).get(code)):
        if getattr(g, "vwap_progress", None) and ts <= g.vwap_progress["through"]:
            g.vwap_progress = None


def _store_bar(code, row, replace):
    """把一根分钟 bar 写入时间序列 + 日缓存；replace=True 时同分钟可替换。

    历史回补（on_hist）用 replace=False：去重追加，回补数据不覆盖；
    实时 bar（on_bar）用 replace=True：同一分钟以实时回报为准，替换掉历史
    回补先写入的旧值，同步更新时间序列（g.bars）、日缓存（g.day_rows）与
    历史特征失效标记（index_history_revision），避免行情与特征用两套价。
    """
    ts = row[0]
    day = _day(ts)
    have = g.bar_ts.setdefault(code, set())
    buf = g.bars.setdefault(code, [])
    if ts in have:
        if not replace:
            return False
        for i, r in enumerate(buf):
            if r[0] == ts:
                if r == row:
                    return False
                buf[i] = row
                break
        days = g.day_rows.setdefault(code, {})
        day_list = days.setdefault(day, [])
        for i, r in enumerate(day_list):
            if r[0] == ts:
                day_list[i] = row
                break
        buf.sort(key=lambda r: r[0])
        day_list.sort(key=lambda r: r[0])
    else:
        have.add(ts)
        buf.append(row)
        if len(buf) > 1 and buf[-2][0] > ts:
            buf.sort(key=lambda r: r[0])
        days = g.day_rows.setdefault(code, {})
        day_list = days.setdefault(day, [])
        day_list.append(row)
        if len(day_list) > 1 and day_list[-2][0] > ts:
            day_list.sort(key=lambda r: r[0])
    if _is_index(code):
        if day < g.cur_day:
            g.index_history_revision += 1
        _invalidate_vwap(code, ts)
    if replace:
        g.history_live_dirty = True
    else:
        mark_history_dirty()
    return True


def on_hist(msg):
    code = msg["code"]
    added = 0
    for row in msg.get("bars", []):
        ts = row[0]
        rec = (ts, float(row[1]), float(row[2]),
               float(row[3]), float(row[4]), float(row[5]))
        if _store_bar(code, rec, replace=False):
            added += 1
    log("历史回补 %s +%d 根（累计 %d）" % (code, added, len(g.bars.get(code, []))))


def on_hist_d(msg):
    code = msg["code"]
    rows = g.daily.setdefault(code, {})
    updated = 0
    for day, opened, closed in msg.get("bars", []):
        values = (float(opened), float(closed))
        if rows.get(day) != values:
            rows[day] = values
            updated += 1
    if updated and _is_index(code):
        g.index_history_revision += 1
    if updated:
        mark_history_dirty()
    log("日线回补 %s 更新 %d 根" % (code, updated))


def on_bar(msg):
    if getattr(g, "books", None):
        owner = g.routes.get(msg["code"])
        if not owner:
            return
        with portfolio.select(_engine_module, owner):
            _on_bar(msg)
        portfolio.flush(_engine_module, time.time())
    else:
        _on_bar(msg)


def _on_bar(msg):
    code = msg["code"]
    ts = msg["ts"]
    now = time.time()
    if g.market_required and _bar_wall(ts) > now:
        return
    row = (ts, msg["o"], msg["h"], msg["l"], msg["c"], msg["v"])
    if g.sqlite_market:
        bar = _market_bar_message(dict(msg, period=60, row=row), 2)
        if bar is None or code not in _market_symbols() or ts[8:] in market_store.TAILS:
            return
        if (ts[:8] < g.market_floors.get((code, 60), "")
                or bar.version < g.market_quality.get(bar.key, (0, 0))):
            return
        _queue_market_bar(bar)
        g.market_quality[bar.key] = bar.version
    is_new_live_bar = ts > g.last_quote_ts.get(code, "")
    # 历史回补可能已经包含同一分钟，首条实时 BAR 仍须更新交易报价。
    if is_new_live_bar:
        _expire_minute(now, ts)
        if g.monitor and _fresh_bar(ts, datetime.datetime.fromtimestamp(now, MARKET_TZ)):
            g.monitor.bar(code, ts, now)
        g.bar_received[code] = (ts, now)
        g.last_px[code] = float(msg["c"])
        g.last_quote_ts[code] = ts
    # 实时 bar 同分钟可替换写入：历史回补先写入的该分钟旧值被实时值覆盖，
    # 保证 g.bars/g.day_rows 与 last_px 用的是同一份价。
    _store_bar(code, row, replace=True)
    fresh = not g.sqlite_market or _fresh_bar(ts, datetime.datetime.fromtimestamp(now, MARKET_TZ))
    if code == settings()["index_code"] and is_new_live_bar and ts > g.last_decision_bar and fresh:
        g.last_decision_bar = ts
        _on_index_bar(row)
    elif code == settings()["etf_code"] and is_new_live_bar:
        plan = g.rebalance
        if (plan and plan.get("pair_ts") == ts and _minute_pair_ready()
                and now < plan["wall"] + 60 and not _review_blocked()):
            # 在 ETF 到达时确认配对，不把等待平仓成交的耗时计入配对时限。
            plan.pop("pair_ts")
            mark_state_dirty()
            exposure.advance(_engine_module, now)
        pending = g.pending_minute
        if pending and pending["ts"] == ts and not _review_blocked():
            g.pending_minute = None
            g.bus.dispatch("bar.ctx", pending)
        elif g.pending_etf_signal:
            _resume_etf_signal(now)


def _expire_minute(now, incoming=""):
    pending = g.pending_minute
    if pending is None:
        return
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    if (incoming > pending["ts"] or now >= pending["decision_wall"] + 60
            or not _fresh_bar(pending["ts"], wall) or wall.strftime("%H%M") >= CFG["flat_time"]):
        g.pending_minute = None
        _audit("minute_expired", instrument=settings()["etf_code"], ts=pending["ts"])
        _alert("WARNING", "minute_expired_" + settings()["etf_code"],
               "指数与ETF未及时对齐，跳过该分钟方向信号", ts=pending["ts"])


def _minute_pair_ready():
    """实时决策期间，新一分钟任一路先到都要等另一条腿，历史回补不唤醒。"""
    index, etf = settings()["index_code"], settings()["etf_code"]
    stamp = g.last_quote_ts.get(index)
    return (not g.market_required and not stamp) or bool(
        stamp and stamp == g.last_quote_ts.get(etf) == (g.ctx or {}).get("ts"))


def on_quote(msg):
    code = msg.get("code")
    option = _is_option_code(code)
    if not isinstance(code, str) or not (option or code in portfolio.codes(_engine_module)):
        return
    identity = contract_identity(code)
    source, price = msg.get("source_at"), msg.get("price")
    if source is not None:
        now = time.time()
        previous = max(g.quote_source_at.get(code, 0), g.order_books.get(identity, {}).get("source_at", 0))
        if (type(source) not in (float, int) or type(price) not in (float, int)
                or not 0 < source <= now or source < previous or not 0 < price < math.inf):
            return
        if not _fresh_quote_source(source, now, datetime.datetime.fromtimestamp(now, MARKET_TZ)):
            return
        g.order_books[identity] = dict(msg)
        # ETF 实时价供期权选约、敞口计算与补单使用，不覆盖分钟信号和估值价。
        if option:
            g.quote_source_at[code] = source
            g.last_px[code] = price

    if not option:
        return
    multiple = valid_volume_multiple(msg.get("volume_multiple"))
    if multiple == g.quote_multipliers.get(identity, 0):
        return
    g.quote_multipliers[identity] = multiple
    if not multiple:
        return
    each_book(_update_multiplier, identity, multiple)
    for order in list(g.orders.values()):
        if order.get("deferred_deals") and contract_identity(order["contract"]) == identity:
            for deal in list(order["deferred_deals"].values()):
                on_deal(deal, order["profile"])


def _update_multiplier(identity, multiple):
    changed = False
    for leg, (code_key, qty_key, _) in OPTION_LEGS.items():
        field = POSITION_MULTIPLIER[leg]
        if (g.pos[qty_key] > 0 and contract_identity(g.pos[code_key]) == identity
                and g.pos.get(field) != multiple):
            portfolio.set_premium(_engine_module, leg, portfolio.premium(_engine_module, leg))
            g.pos[field] = multiple
            changed = True
    if changed:
        mark_state_dirty()


def on_greeks(msg):
    code = msg.get("code")
    if not isinstance(code, str) or not _is_option_code(code):
        return
    now = time.time()
    sources = msg.get("option_at"), msg.get("underlying_at")
    if any(type(at) not in (float, int) or not 0 < at <= now for at in sources):
        return
    identity = contract_identity(code)
    previous = g.option_deltas.get(identity)
    if previous and any(at < old for at, old in zip(sources, previous[1])):
        return
    delta = usable_put_delta(msg.get("delta"))
    prices = (msg.get("option_px"), msg.get("underlying_px"))
    if any(px is not None and (type(px) not in (float, int) or not 0 < px < math.inf) for px in prices):
        return
    g.option_deltas[identity] = (delta, sources, prices)
    each_book(_display_delta, identity, code, now)


def _display_delta(identity, code, now):
    pos = g.pos
    held = pos["hedge_contract"] if pos["hedge_qty"] else pos["contract"]
    if held and contract_identity(held) == identity:
        # 行情只更新展示缓存。实际计算一律重新校验双时间戳，不改变交易计划。
        pos["delta"] = _quoted_delta(code, now) or 0.0


def _market_online():
    market = g.gw.market if isinstance(g.gw, Router) else None
    return bool(g.market_session and market and market.alive() and not market.stalled_readers())


def _clear_market_session():
    g.market_session = ""
    g.market_history = None
    g.market_history_retry_at = 0.0
    each_book(_clear_book_session)
    g.execution_queue.clear()
    g.subs.clear()
    g.sub_retry_at.clear()
    g.market_option_use.clear()
    g.market_transport_fault = False
    g.market_greek_errors.clear()
    g.market_greek_alerts.clear()
    g.market_greek_stats = None
    g.last_px.clear()
    g.last_quote_ts.clear()
    g.quote_source_at.clear()
    g.order_books.clear()
    g.quote_multipliers.clear()
    g.option_deltas.clear()
    g.opt_req.clear()
    g.opt_chains.clear()
    g.chain_day = ""
    g.optlist_parts.clear()
    g.chain_req_at.clear()


def _clear_book_session():
    g.pending_minute = None
    g.pending_etf_signal = None
    g.warm_at = 0.0
    if g.pending_open:
        g.pending_open.update(row=None, request_id=None, attempts=0)


def on_market_ready(msg):
    session = msg.get("session")
    if not session or session != g.market_expected or session == g.market_session:
        return
    _clear_market_session()
    g.market_session = session
    if g.monitor:
        g.monitor.last_stage = "行情就绪"
    _audit("market_ready", session=session)
    log("TqSdk 行情通道已就绪")
    _poll_market_data(time.time())


def on_market_health(msg):
    session = msg.get("session")
    component, state, reason = msg.get("component"), msg.get("state"), msg.get("reason", "")
    if not session or session not in (g.market_expected, g.market_session, g.market_retired):
        return
    if not isinstance(reason, str) or len(reason) > 64 or (reason and not reason.replace("_", "").isalnum()):
        return
    if component == "startup" and session == g.market_expected and state == "connecting":
        if g.monitor:
            g.monitor.last_stage = "TqApi连接"
        _audit("market_connecting", session=session)
        return
    if component == "loop" and state in ("degraded", "recovered", "fatal"):
        if session != g.market_retired or state == "fatal":
            stage = msg.get("stage")
            if stage not in ("commands", "wait_update", "history", "quotes", "reports"):
                return
            if session != g.market_retired:
                g.market_transport_fault = state != "recovered"
            if g.monitor:
                g.monitor.last_stage = stage
            _audit("market_health", stage=stage, status=state, reason=reason)
            log("[行情] 会话 %s %s %s" % (state, stage, reason))
            if state != "recovered":
                _alert("ERROR" if state == "fatal" else "WARNING", "market_loop_" + state,
                       "TqSdk 行情会话 %s (%s/%s)" % (state, stage, reason))
        return
    if session != g.market_session:
        return
    if component == "greeks_batch":
        keys = ("batches", "failures", "size", "elapsed_ms")
        if all(type(msg.get(key)) in (int, float) and 0 <= msg[key] < math.inf for key in keys):
            g.market_greek_stats = {key: msg[key] for key in keys}
        return
    code = msg.get("code")
    if not isinstance(code, str) or code not in g.subs:
        return
    if component == "subscription" and state in ("degraded", "recovered"):
        log("[行情] 订阅 %s %s %s" % (code, state, reason))
        if state == "degraded":
            _alert("WARNING", "market_subscription", "TqSdk 行情订阅暂不可用",
                   contract=code, reason=reason)
    if component == "greeks":
        identity = contract_identity(code)
        if state == "degraded":
            g.market_greek_errors[identity] = reason
        elif state == "recovered":
            g.market_greek_errors.pop(identity, None)


def _market_message(handler, msg):
    if g.market_session and msg.get("session") == g.market_session and _market_online():
        code = msg.get("code")
        if (msg.get("t") in ("QUOTE", "GREEKS") and isinstance(code, str)
                and code not in g.subs and _is_option_code(code)):
            return
        handler(msg)


def _poll_market_data(now):
    if not g.market_required:
        return
    if not _market_online():
        if g.market_session:
            _clear_market_session()
        return
    symbols = _market_symbols()
    for code in symbols:
        _sub(code)
    if g.market_transport_fault:
        return
    if g.sqlite_market:
        if all(code in g.subs for code in symbols):
            _request_market_ranges(now)
        return
    if not (any(each_book(_hist_download_needed)) and all(code in g.subs for code in symbols)):
        return
    if now < g.market_history_retry_at:
        return
    rid = uuid.uuid4().hex
    g.market_history_retry_at = now + CFG["chain_timeout"]
    try:
        if g.gw.send({"t": "HIST_REQ", "session": g.market_session, "request_id": rid}, timeout=0.05):
            g.market_history = {"id": rid, "day": _market_day(now), "streams": {}}
    except Exception:
        log("[历史行情] 回补请求写入失败，等待重试")


def _market_symbols():
    return tuple(getattr(g, "routes", {})) or (CFG["index_code"], CFG["etf_code"])


def _open_market_store():
    legacy = recovery._history_file(_engine_module)
    path = legacy + ".sqlite3"
    if os.path.normcase(os.path.realpath(path)) == os.path.normcase(os.path.realpath(CFG["state_file"])):
        raise ValueError("行情数据库与交易状态文件须使用不同路径")
    store = market_store.Store(path)
    db = None
    try:
        db = store.connect()
        g.market_floors.update(store.set_limits(db, market_store.retention_limits(CFG)))
        bars, days, meta = store.load(db, _market_symbols())
        if "legacy_imported" not in meta:
            if load_history():
                legacy_rows = []
                today = _market_day(time.time())
                for code in _market_symbols():
                    legacy_rows.extend(bar for row in g.bars.get(code, ())
                                       if (bar := market_store.parse_bar(
                                           code, 60, row, int(row[0][8:] not in market_store.TAILS))))
                    legacy_rows.extend(bar for day, values in g.daily.get(code, {}).items()
                                       if (bar := market_store.parse_bar(code, 86400, (day, *values),
                                                                         int(day < today))))
                store.write(db, legacy_rows, import_legacy=True)
            else:
                store.write(db, import_legacy=True)
            bars, days, meta = store.load(db, _market_symbols())
        g.bars.clear()
        g.daily.clear()
        g.day_rows.clear()
        g.bar_ts.clear()
        g.market_calendar.update(days)
        g.market_cleanup = meta.get("cleanup_day", "")
        g.market_reclaim_pending = bool(db.execute("PRAGMA freelist_count").fetchone()[0])
        _apply_market_history(bars)
        _update_market_coverage(time.time())
    finally:
        if db is not None:
            db.close()
        # 活跃库暂时无法读取时，后续行情仍可交给后台线程重试连接。
        g.market_writer = market_store.Writer(store)


def _queue_market_bar(bar):
    if g.market_writer and not g.market_writer.put(bar) and bar.quality:
        _remember_market_repair((bar,))


def _remember_market_repair(bars):
    for bar in bars:
        if bar.quality and (bar.key in g.market_storage_repair or len(g.market_storage_repair) < 2048):
            current = g.market_storage_repair.get(bar.key)
            if current is None or current.version <= bar.version:
                g.market_storage_repair[bar.key] = bar


def _market_bar_message(msg, quality):
    if msg.get("code") not in _market_symbols():
        return None
    received = msg.get("received", time.time())
    if type(received) not in (int, float) or not 0 <= received <= time.time():
        return None
    return market_store.parse_bar(msg["code"], msg.get("period"),
                                  msg.get("row"), quality, received)


def _on_forming_bar(msg):
    if not g.sqlite_market:
        return
    bar = _market_bar_message(msg, 0)
    if bar is not None:
        _queue_market_bar(bar)


def _on_historical_bar(msg):
    bar = _market_bar_message(msg, 2)
    if bar is not None:
        _queue_market_bar(bar)
        _apply_market_history((bar,))


def _apply_market_history(bars):
    """整批合并已确认记录，只更新历史和指标缓存。"""
    by_code = {}
    index_dirty = False
    for bar in bars:
        if not bar.quality or bar.version < g.market_quality.get(bar.key, (0, 0)):
            continue
        if bar.day < g.market_floors.get((bar.code, bar.period), ""):
            continue
        g.market_quality[bar.key] = bar.version
        if bar.period == 60:
            by_code.setdefault(bar.code, {})[bar.end] = (bar.end, *bar.values)
        else:
            rows = g.daily.setdefault(bar.code, {})
            values = bar.values[0], bar.values[3]
            if rows.get(bar.day) != values:
                rows[bar.day] = values
                index_dirty |= _is_index(bar.code)
    for code, incoming in by_code.items():
        rows = g.bars.get(code, [])
        # 先在同一分钟核对内容，防止重复回补使指标反复失效。
        current = {row[0]: row for row in rows}
        changed = {stamp: row for stamp, row in incoming.items() if current.get(stamp) != row}
        if not changed:
            continue
        current.update(changed)
        g.bars[code] = [current[stamp] for stamp in sorted(current)]
        g.bar_ts[code] = set(current)
        days = {}
        for row in g.bars[code]:
            days.setdefault(row[0][:8], []).append(row)
        g.day_rows[code] = days
        if _is_index(code):
            index_dirty = True
            _invalidate_vwap(code, min(changed))
    if index_dirty:
        g.index_history_revision += 1


def _update_market_coverage(now):
    each_book(_book_coverage, now)


def _book_coverage(now):
    index, etf = settings()["index_code"], settings()["etf_code"]
    today = _market_day(now)
    g.hist_download_day = today if _history_covered(
        g.day_rows.get(index, {}), g.daily.get(index, {}),
        g.day_rows.get(etf, {}), g.daily.get(etf, {}), today) else ""


def _request_market_ranges(now):
    if g.market_history_to_save or now < g.market_history_retry_at:
        return
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    limits = market_store.retention_limits(CFG)
    _update_market_coverage(now)
    ranges = market_store.history_ranges(wall, _market_symbols(), limits, g.market_calendar,
                                        g.day_rows, g.daily, g.market_floors)
    latest = max(g.market_calendar, default="")
    fetch_calendar = _market_day(now) > latest and now >= g.market_calendar_retry_at
    if not ranges and not fetch_calendar:
        g.market_history_retry_at = now + 30
        return
    rid = uuid.uuid4().hex
    g.market_history_retry_at = now + max(180, CFG["chain_timeout"])
    command = {"t": "HIST_REQ", "session": g.market_session, "request_id": rid, "ranges": ranges}
    if fetch_calendar:
        command["calendar_days"] = max(400, 2 * max(limits.values()) + 15)
        g.market_calendar_retry_at = now + 300
    try:
        if g.gw.send(command, timeout=0.05):
            g.market_history = {"id": rid, "day": _market_day(now), "streams": {},
                                "ranges": {(c, d): (a, b) for c, d, a, b, _ in ranges}}
    except Exception:
        log("[历史行情] 回补请求写入失败，等待重试")


def _on_range_history(msg):
    batch = g.market_history
    if not batch or batch["id"] != msg.get("request_id"):
        return
    kind = msg["t"]
    streams = batch["streams"]
    if kind != "HIST_DONE":
        code = msg.get("code", "")
        period = 60 if kind == "HIST" else 86400 if kind == "HIST_D" else 0
        key = (code, period)
        if key not in batch["ranges"] and (kind != "HIST_CAL" or key != ("", 0)):
            return
        part, total = msg.get("part"), msg.get("total")
        payload = msg.get("bars" if period else "days")
        if (type(part) is not int or type(total) is not int or not 0 <= part < total <= 10000
                or not isinstance(payload, list)):
            return
        stream = streams.setdefault(key, {"total": total, "parts": {}})
        if total != stream["total"] or part in stream["parts"]:
            return
        if period:
            first, last = batch["ranges"][key]
            sampled = msg.get("sampled_at", 0.0)
            if type(sampled) not in (int, float) or not 0 <= sampled <= time.time():
                return
            stream["parts"][part] = [bar for row in payload
                                     if (bar := market_store.parse_bar(code, period, row, 2, sampled))
                                     and first <= (bar.end if period == 60 else bar.day) <= last]
        else:
            stream["parts"][part] = [d for d in payload if isinstance(d, str) and len(d) == 8 and d.isascii() and d.isdigit()]
        return

    g.market_history = None
    if msg.get("aborted") is True:
        log("[历史行情] 会话中止，丢弃未提交分片并等待回补")
        g.market_history_retry_at = time.time() + CFG["order_query_sec"]
        return
    calendar_parts = streams.get(("", 0), {}).get("total", 0)
    if (not batch["ranges"].keys() <= streams.keys()
            or calendar_parts != msg.get("calendar_parts", calendar_parts)
            or any(len(stream["parts"]) != stream["total"] for stream in streams.values())):
        log("[历史行情] 分片不完整，等待补齐")
        g.market_history_retry_at = time.time() + CFG["order_query_sec"]
        return
    if msg.get("error"):
        log("[历史行情] 读取不完整，保留已收到的有效样本 (%s)" % msg["error"])
    bars = tuple(bar for (code, period), stream in streams.items() if period
                 for part in stream["parts"].values() for bar in part)
    dates = tuple(d for part in streams.get(("", 0), {}).get("parts", {}).values() for d in part)
    if g.market_writer:
        history = g.market_session, bars, dates
        if not g.market_writer.submit("history", history):
            g.market_history_to_save = history
    else:
        g.market_calendar.update(dates)
        _apply_market_history(bars)
        _update_market_coverage(time.time())


def _market_floors(now):
    today = _market_day(now)
    limits = market_store.retention_limits(CFG)
    recent = [d for d in g.market_calendar if d < today]
    return {(code, period): max(g.market_floors.get((code, period), ""),
                                market_store.retention_floor(recent, effective, limits[period]))
            for code in _market_symbols()
            for period, effective in (
                (60, [d for d, rows in g.day_rows.get(code, {}).items()
                      if d < today and len(rows) == len(market_store.MINUTE_ENDS)]),
                (86400, [d for d in g.daily.get(code, {}) if d < today]))}


def _poll_market_storage(now):
    if not g.market_writer:
        return
    writer = g.market_writer
    while True:
        try:
            kind, *payload = writer.results.get_nowait()
        except queue.Empty:
            break
        if kind == "history":
            _, bars, dates = payload
            # 已持久化的旧会话历史仍属于同一来源，可补齐，无策略调用。
            g.market_calendar.update(dates)
            _apply_market_history(bars)
            _audit("history_saved", count=len(bars), first=min((b.end for b in bars), default=""),
                   last=max((b.end for b in bars), default=""))
            _update_market_coverage(now)
        elif kind == "failed":
            job, detail, rows = payload
            operation = job[0] if job else "bars"
            log("[行情库] %s 失败 (%s)" % (operation, detail))
            _remember_market_repair(rows)
            if operation == "history" and not g.market_history_to_save:
                g.market_history_to_save = job[1]
                g.market_storage_retry_at = now + 2
            if operation == "prune":
                g.market_cleanup_pending = False
        elif kind == "pruned":
            day, removed, reclaimed, count, sizes, floors = payload
            g.market_cleanup = day
            g.market_cleanup_pending = False
            g.market_reclaim_pending = not reclaimed
            new_floors = {key: floor for key, floor in floors.items()
                          if floor > g.market_floors.get(key, "")}
            if new_floors:
                g.market_floors.update(new_floors)
                _trim_market_memory()
            log("[行情库] 清理 %s 删除%d行 剩余%d行 SQLite=%d WAL=%d 回收%s"
                % (day, removed or 0, count, *sizes, "完成" if reclaimed else "延后"))
    if g.market_history_to_save and now >= g.market_storage_retry_at:
        if writer.submit("history", g.market_history_to_save):
            g.market_history_to_save = None
    for key, bar in list(g.market_storage_repair.items()):
        if writer.put(bar):
            del g.market_storage_repair[key]
    if g.market_cleanup_pending or now < g.market_cleanup_retry_at:
        return
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    observed = set(g.market_calendar)
    observed.update(d for days in g.day_rows.values() for d in days)
    day = market_store.cleanup_day(wall, observed, "")
    if day and (day > g.market_cleanup or g.market_reclaim_pending):
        g.market_cleanup_pending = writer.submit("prune", (day, _market_floors(now)))
        g.market_cleanup_retry_at = now + 60


def _trim_market_memory():
    def index_size():
        return sum(len(g.bars.get(code, ())) + len(g.daily.get(code, {}))
                   for code in _market_symbols() if _is_index(code))
    index_count = index_size()
    for code in _market_symbols():
        floor = g.market_floors.get((code, 60), "")
        g.bars[code] = [row for row in g.bars.get(code, ()) if row[0][:8] >= floor]
        g.bar_ts[code] = {row[0] for row in g.bars[code]}
        g.day_rows[code] = {d: rows for d, rows in g.day_rows.get(code, {}).items() if d >= floor}
        floor = g.market_floors.get((code, 86400), "")
        g.daily[code] = {d: row for d, row in g.daily.get(code, {}).items() if d >= floor}
    g.market_quality = {key: version for key, version in g.market_quality.items()
                        if key[2][:8] >= g.market_floors.get(key[:2], "")}
    if index_count != index_size():
        g.index_history_revision += 1


def _history_covered(index_minutes, index_daily, etf_minutes, etf_daily, day):
    for minutes in (index_minutes, etf_minutes):
        valid = sum(key < day and len(rows) >= 10 for key, rows in minutes.items())
        if valid < CFG["min_hist_days"]:
            return False
    return all(sum(key < day for key in rows) >= 20 for rows in (index_daily, etf_daily))


def _history_row(row, minute):
    width = 6 if minute else 3
    if not isinstance(row, (tuple, list)) or len(row) != width:
        return None
    stamp, *values = row
    if not isinstance(stamp, str) or len(stamp) != (12 if minute else 8):
        return None
    try:
        datetime.datetime.strptime(stamp, "%Y%m%d%H%M" if minute else "%Y%m%d")
        values = tuple(float(value) for value in values)
    except (ValueError, TypeError, OverflowError):
        return None
    prices = values[:-1] if minute else values
    if any(not 0 < price < math.inf for price in prices) or (minute and not 0 <= values[-1] < math.inf):
        return None
    return (stamp, *values)


def on_market_history(msg):
    if g.sqlite_market:
        _on_range_history(msg)
        return
    batch = g.market_history
    if not batch or batch["id"] != msg.get("request_id"):
        return
    keys = {(kind, code) for kind in ("HIST", "HIST_D") for code in _market_symbols()}
    streams = batch["streams"]
    if msg["t"] != "HIST_DONE":
        code = msg.get("code")
        if code not in _market_symbols():
            return
        key = (msg["t"], code)
        part, total, rows = msg.get("part"), msg.get("total"), msg.get("bars")
        if (key not in keys or type(part) is not int or type(total) is not int
                or not 0 <= part < total <= 10000 or not isinstance(rows, list)):
            return
        stream = streams.setdefault(key, {"total": total, "parts": {}})
        if stream["total"] == total:
            stream["parts"].setdefault(part, rows)
        return

    g.market_history = None
    if keys != streams.keys() or any(len(s["parts"]) != s["total"] for s in streams.values()):
        log("[历史行情] 分片不完整，等待重新回补")
        g.market_history_retry_at = time.time() + CFG["order_query_sec"]
        return
    minute_days, daily_days, clean = {}, {}, {}
    now = time.time()
    for key, stream in streams.items():
        kind, code = key
        minute = kind == "HIST"
        by_day = {}
        records = {}
        for part in range(stream["total"]):
            for row in stream["parts"][part]:
                record = _history_row(row, minute)
                if (record and record[0][:8] <= batch["day"]
                        and (not minute or _bar_wall(record[0]) <= now)):
                    records[record[0]] = record
        clean[key] = list(records.values())
        for stamp, row in records.items():
            by_day.setdefault(stamp[:8], []).append(row)
        (minute_days if minute else daily_days)[code] = by_day
    def covered():
        index, etf = settings()["index_code"], settings()["etf_code"]
        return _history_covered(minute_days[index], daily_days[index], minute_days[etf],
                                daily_days[etf], batch["day"])
    if batch["day"] != _market_day(now) or not all(each_book(covered)):
        log("[历史行情] 回补覆盖不足，等待重新回补")
        return
    for (kind, code), rows in clean.items():
        (on_hist if kind == "HIST" else on_hist_d)({"code": code, "bars": rows})
    if any(each_book(lambda: g.hist_download_day != batch["day"])):
        each_book(setattr, g, "hist_download_day", batch["day"])
        mark_history_dirty()


# ============================================================
# 特征：噪声区域 / VWAP / 阶梯止盈阈值
# ============================================================
def _bars_by_day(code):
    return g.day_rows.get(code, {})


def _build_sigma(days, history_days):
    acc = {}
    for d in history_days:
        rows = days[d]
        open0 = rows[0][1]
        for r in rows:
            if 0 < r[4] < math.inf:
                acc.setdefault(_hhmm(r[0]), []).append(abs(r[4] / open0 - 1.0))
    return dict((k, sum(v) / len(v)) for k, v in acc.items() if v)


def _build_stop_rate(code, today, n):
    rows = g.daily.get(code, {})
    vals = [abs(c / o - 1.0) for d, (o, c) in sorted(rows.items())
            if d < today and 0 < o < math.inf and 0 < c < math.inf]
    if len(vals) >= 20:
        return sum(vals[-n:]) / len(vals[-n:])
    # 日线未到位时退回分钟线按日聚合
    days = _bars_by_day(code)
    vals = []
    for d in [x for x in sorted(days.keys()) if x < today][-n:]:
        r = days[d]
        if len(r) >= 10 and 0 < r[0][1] < math.inf and 0 < r[-1][4] < math.inf:
            vals.append(abs(r[-1][4] / r[0][1] - 1.0))
    return sum(vals) / len(vals) if vals else 0.01


def _cum_vwap(rows):
    pv = vv = 0.0
    for r in rows:
        pv += (r[2] + r[3] + r[4]) / 3.0 * r[5]
        vv += r[5]
    return pv / vv if vv > 0 else 0.0


def _tail_vwap(rows, k=5):
    tail = rows[-k:] if len(rows) >= k else rows
    return _cum_vwap(tail)


# ============================================================
# 策略核：每个 index bar 触发一次
# ============================================================
def _refresh_index_history(days, today):
    key = (today, g.index_history_revision)
    if key == g.index_history_key:
        return
    g.index_history_key = key
    history = sorted(d for d, rows in days.items()
                     if d < today and len(rows) >= 10 and 0 < rows[0][1] < math.inf
                     and sum(0 < row[4] < math.inf for row in rows) >= 10)
    if len(history) < CFG["min_hist_days"]:
        g.sigma_map = {}
        log("预热中，有效历史 %d 日，需 %d 日，等待后续回补"
            % (len(history), CFG["min_hist_days"]))
        # 预热不足常意味着历史下载失败/静默丢失，无人值守下必须告警，
        # 否则引擎可能一整天不交易却无人知晓。按 300s 节流避免刷屏。
        now = time.time()
        if now - getattr(g, "_warmup_warn_at", 0.0) >= 300:
            g._warmup_warn_at = now
            _alert("WARNING", "history_warmup_pending",
                   "历史行情预热不足：有效历史 %d 日 < 需 %d 日，暂不产生开仓/止盈/触线信号"
                   % (len(history), CFG["min_hist_days"]),
                   have_days=len(history), need_days=CFG["min_hist_days"])
        return
    g.sigma_map = _build_sigma(days, history[-CFG["lookback_days"]:])
    g.stop_rate = _build_stop_rate(settings()["index_code"], today, CFG["stop_rate_n"])
    # 缓存 sigma_map 的有序键，避免 _add_index_features 每根 bar 重复排序。
    g._sigma_keys = sorted(g.sigma_map.keys())
    log("%s 有效历史=%d 日 sigma点=%d stop_rate=%.4f"
        % (today, len(history), len(g.sigma_map), g.stop_rate))


def _roll_book(today, previous_day):
    exposure.roll_day(_engine_module, today)
    g.day_trades = 0
    g.flat_tries = 0
    g.pending_hedge = None
    if g.day_start_equity_day < today:
        cap = float(settings().get("strategy_capital", 0.0) or 0.0)
        if cap > 0:
            # 策略金额模式：日初基准 = 策略金额 + 昨日收盘累计盈亏，
            # 当日亏损从这里起算，次日随换日重置。
            g.day_start_equity = _opening_equity(cap, today, previous_day)
            g.day_start_equity_day = today
        else:
            g.day_start_equity = 0.0
            g.day_start_equity_day = ""


def _on_index_bar(row, *, review=False):
    ts, _, _, _, close, _ = row
    today, hhmm = _day(ts), _hhmm(ts)
    if today < g.cur_day:
        return

    if g.cur_day != today:
        each_book(_roll_book, today, g.cur_day)
        g.cur_day = today
        _prune_intraday_data(today)
        mark_history_dirty()
        mark_state_dirty()
    days = _bars_by_day(settings()["index_code"])
    _refresh_index_history(days, today)
    rows = days.get(today, [])
    # 历史回补可能包含更晚的分钟，计算只使用当前 bar 及其以前的数据。
    end = bisect_right(rows, ts, key=lambda prior: prior[0])
    if not end or rows[end - 1][0] != ts:
        rows = rows[:end] + [row]
        end += 1
    ctx = {"ts": ts, "today": today, "hhmm": hhmm, "close": close,
           "features_ready": bool(g.sigma_map and end > 1 and 0 < rows[0][1] < math.inf)}
    if g.sqlite_market and ctx["features_ready"]:
        past = max((day for day in set(days).union(g.market_calendar) if day < today), default="")
        # 盘中重启或丢包时，缺少开盘或中间任一分钟都会扭曲开盘价或 VWAP。
        # 只检查当前时点以前的交易分钟，午休不计入。
        expected = bisect_right(market_store.MINUTE_ENDS, hhmm)
        ctx["features_ready"] = (
            (not past or past + "1500" in g.bar_ts.get(settings()["index_code"], ()))
            and end == expected
            and all(rows[i][0] == today + market_store.MINUTE_ENDS[i] for i in range(end))
        )
    if ctx["features_ready"]:
        _add_index_features(ctx, days, rows, _advance_vwap(rows, end, today))
    g.ctx = ctx
    if not review and not _review_blocked():
        now = time.time()
        ctx["decision_wall"] = now
        etf_ts = g.last_quote_ts.get(settings()["etf_code"], "")
        if etf_ts != ts and ctx["features_ready"] and hhmm < CFG["flat_time"]:
            # 指数触线、冲突及尾盘不等待 ETF。其余决策只从同分钟实时回报恢复。
            g.bus.dispatch("bar.ctx", dict(ctx, index_only=True))
            if (g.last_decision != ts and g.tail_day != today
                    and (g.pos_synced or g.account_guard and not g.account_guard.ready(now))):
                g.pending_minute = ctx
                _expire_minute(now, etf_ts)
        else:
            g.bus.dispatch("bar.ctx", ctx)


def _advance_vwap(rows, end, day):
    cache = g.vwap_progress
    if not cache or cache["day"] != day or cache["through"] > rows[end - 1][0]:
        cache = g.vwap_progress = {"day": day, "through": "", "pv": 0.0, "volume": 0.0,
                                   "tail": deque(maxlen=5)}
    start = bisect_right(rows, cache["through"], 0, end, key=lambda row: row[0])
    for i in range(start, end):
        row = rows[i]
        cache["pv"] += (row[2] + row[3] + row[4]) / 3.0 * row[5]
        cache["volume"] += row[5]
        cache["tail"].append(row)
    cache["through"] = rows[end - 1][0]
    return (cache["pv"] / cache["volume"] if cache["volume"] > 0 else 0.0,
            _cum_vwap(cache["tail"]))


def _add_index_features(ctx, days, rows, current_vwap=None):
    today, hhmm = ctx["today"], ctx["hhmm"]
    open0 = rows[0][1]
    # 前收盘价按交易日和历史修订缓存，修正前一日末根时重新计算。
    if getattr(g, "_pc_day", None) != (today, g.index_history_revision):
        prev_day = [d for d in sorted(days.keys()) if d < today]
        pc = days[prev_day[-1]][-1][4] if prev_day else open0
        g._pc_day = (today, g.index_history_revision)
        g._prev_close = pc if pc > 0 else open0
    prev_close = g._prev_close
    if prev_close <= 0:
        prev_close = open0

    base_up = max(open0, prev_close)
    base_dn = min(open0, prev_close)

    sigma = g.sigma_map.get(hhmm)
    if sigma is None:
        keys = getattr(g, "_sigma_keys", None) or sorted(g.sigma_map.keys())
        sigma = g.sigma_map[keys[-1]] if keys else 0.0
    sigma = max(sigma, CFG["min_sigma"])
    m = CFG["m"]

    ctx.update({
        "open": open0, "prev_close": prev_close, "sigma": sigma,
        "upper": base_up * (1.0 + sigma),
        "lower": base_dn * (1.0 - sigma),
        "exit_up": base_up * (1.0 + m * sigma),
        "exit_dn": base_dn * (1.0 - m * sigma),
        "vwap": current_vwap[0] if current_vwap is not None else _cum_vwap(rows),
        "tail_vwap": current_vwap[1] if current_vwap is not None else _tail_vwap(rows, 5),
        "stop_rate": g.stop_rate,
    })


def _has_legs():
    """三条腿里只要有任何一条还挂着，就不算空仓。
    只看真实持仓，不看 dir：dir 是方向标记，平掉之后可能还没归零，
    拿它判断会让"已经清空"的仓位被当成还有仓，白白重发平仓单。"""
    p = g.pos
    return p["etf_qty"] > 0 or p["qty"] > 0 or p["hedge_qty"] > 0


def on_bar_ctx(ctx):
    exposure.decide(_engine_module, ctx)


def _sub(code):
    _subscribe_codes([code], time.time(), timeout=0.05)


def _subscribe_codes(codes, now, timeout=0):
    """预热按批非阻塞发送，只有成功写入的订阅才登记。"""
    if g.gw is None:
        return
    pending = []
    for code in dict.fromkeys(codes):
        if not code:
            continue
        if g.market_required and _is_option_code(code):
            g.market_option_use[code] = now
        if code not in g.subs and now >= g.sub_retry_at.get(code, float("-inf")):
            pending.append(code)
    if not pending or (g.market_required and not _market_online()):
        return
    for start in range(0, len(pending), 32):
        batch = pending[start:start + 32]
        command = {"t": "SUB", "codes": batch}
        if g.market_required:
            command["session"] = g.market_session
        try:
            sent = g.gw.send(command, timeout=timeout)
        except Exception as exc:
            log("订阅 %s 发送失败，等待重试（%s）" % (batch, exc))
            sent = False
        else:
            if not sent:
                log("订阅 %s 未确认送达，等待重试" % batch)
        if sent:
            g.subs.update(batch)
            for code in batch:
                g.sub_retry_at.pop(code, None)
            log("订阅 %s" % ",".join(batch))
        else:
            for code in batch:
                g.sub_retry_at[code] = now + CFG["order_query_sec"]


def _subscribe_held_options():
    if not g.pos_synced:
        return
    pos = g.pos
    for qty, code in (("qty", "contract"), ("hedge_qty", "hedge_contract")):
        if pos[qty] > 0:
            _sub(pos[code])


def _ensure_chain_day(now):
    # 同一行情进程跨日运行时，昨日请求不得覆盖新交易日的期权链。
    day = _market_day(now)
    if g.chain_day and g.chain_day != day:
        g.opt_chains.clear()
        g.opt_req.clear()
        g.chain_req_at.clear()
        g.optlist_parts.clear()
    g.chain_day = day


def _warm_hedge(now):
    """所有启用标的按实时 ETF 价滚动预订阅，已有持仓单独固定订阅。"""
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    if (now < g.warm_at or not _market_online() or g.market_transport_fault
            or wall.weekday() >= 5 or not _market_session(wall)):
        return
    today = _market_day(now)
    if g.market_calendar and max(g.market_calendar) >= today and today not in g.market_calendar:
        return
    g.warm_at = now + 1
    _ensure_chain_day(now)
    override = (CFG.get("opt_contract_override") or {}).get("P")
    if override:
        _sub(override)
        return
    month = pick_option_month(wall.date(), CFG["opt_month_mode"], CFG["min_days_expiry"])
    key = _chain_key("P", month)
    rows = g.opt_chains.get(key)
    if not rows:
        _request_chain("P", month, now)
        return
    price = _option_etf_px(now)
    if not price:
        return
    strikes = sorted({r["strike"] for r in rows})
    center = min(range(len(strikes)), key=lambda i: abs(strikes[i] - price))
    width = CFG["preheat_strikes"]
    selected = set(strikes[max(0, center-width):center+width+1])
    nearby = sorted((r for r in rows if r["strike"] in selected), key=lambda r: abs(r["strike"] - price))
    _subscribe_codes((r["code"] for r in nearby), now)
    if center <= width or center + width >= len(strikes)-1:
        _request_chain("P", month, now, refresh=True)


def _pending_delta_contracts():
    return set().union(*each_book(_book_contracts))


def _book_contracts():
    opening = g.pending_open or {}
    hedge = g.pending_hedge or {}
    planned = (g.rebalance or {}).get("row") or {}
    return {code for code in ((opening.get("row") or {}).get("code"), hedge.get("contract"),
                               planned.get("code"),
                               g.pos["hedge_contract"] if g.pos["hedge_qty"] else None,
                               g.pos["contract"] if g.pos["qty"] else None)
            if code}


def _poll_market_subscriptions(now):
    each_book(_subscribe_held_options)
    if not g.market_required or not _market_online():
        return
    if g.pos_synced:
        pinned = {g.pos[field] for qty, field in (("qty", "contract"), ("hedge_qty", "hedge_contract"))
                  if g.pos[qty] > 0}
    else:
        pinned = {g.pos["contract"], g.pos["hedge_contract"]}
    pinned.update(_pending_delta_contracts())
    pinned.update(order.get("contract") for order in g.orders.values()
                  if order.get("leg") in OPTION_LEGS and
                  (order.get("status") not in ORDER_TERMINAL or order.get("deferred_deals") or _can_retry(order)))
    pinned.discard(None)
    pinned.discard("")
    identities = {contract_identity(code) for code in pinned}
    for code in pinned:
        _sub(code)
    expired = [code for code, used in g.market_option_use.items()
               if now - used >= 600 and contract_identity(code) not in identities]
    for start in range(0, len(expired), 32):
        codes = expired[start:start + 32]
        live = [code for code in codes if code in g.subs]
        if live:
            try:
                if not g.gw.send({"t": "UNSUB", "codes": live, "session": g.market_session}, timeout=0):
                    continue
            except Exception:
                continue
        for code in codes:
            g.subs.discard(code)
            g.market_option_use.pop(code, None)
            g.sub_retry_at.pop(code, None)
            g.last_px.pop(code, None)
            g.quote_source_at.pop(code, None)
            g.last_quote_ts.pop(code, None)
            g.last_option_close_warning.pop(code, None)
            identity = contract_identity(code)
            if not any(contract_identity(other) == identity for other in g.subs):
                g.order_books.pop(identity, None)
                g.quote_multipliers.pop(identity, None)
                g.option_deltas.pop(identity, None)
                g.market_greek_errors.pop(identity, None)


def _poll_delta_health(now):
    if not g.market_required or g.market_transport_fault or not _market_online():
        return
    if not _market_session(datetime.datetime.fromtimestamp(now, MARKET_TZ)):
        return
    targets = _pending_delta_contracts()
    for code in g.market_greek_alerts.keys() - targets:
        del g.market_greek_alerts[code]
    valid = set().union(*each_book(lambda: {
        c for c in _book_contracts() if _quoted_delta(c, now) is not None
        and now - g.quote_source_at.get(c, now) <= CFG["option_quote_sec"]}))
    for code in targets:
        if code in valid:
            if g.market_greek_alerts.pop(code, None):
                log("[行情] Delta 已恢复 %s" % code)
            continue
        reason = g.market_greek_errors.get(contract_identity(code))
        if not reason:
            source = g.quote_source_at.get(code)
            if source and now - source > CFG["option_quote_sec"]:
                reason = "quote_stale"
            elif contract_identity(code) in g.option_deltas:
                reason = "delta_stale_or_moved"
        if reason and g.market_greek_alerts.get(code) != reason:
            g.market_greek_alerts[code] = reason
            log("[行情] Delta 暂不可用 %s (%s)" % (code, reason))
            _alert("WARNING", "market_delta_" + reason + "_" + contract_identity(code), "TqSdk Delta 暂不可用",
                   contract=code, reason=reason)


def _quote_multiplier(code):
    return g.quote_multipliers.get(contract_identity(code), 0)


def _held_multiplier(leg):
    code_key, _, _ = OPTION_LEGS[leg]
    return _quote_multiplier(g.pos[code_key]) or g.pos.get(POSITION_MULTIPLIER[leg], 0)


def _hedge_covered_shares():
    pos = g.pos
    if not pos["hedge_qty"]:
        return 0
    multiple = _held_multiplier("HEDGE")
    delta = _quoted_delta(pos["hedge_contract"], time.time())
    return pos["hedge_qty"] * abs(delta) * multiple if multiple and delta is not None else None


def _planned_coverage():
    """已按目标成交的仓位不因 Delta 漂移追加委托，实时敞口仍单独计算。"""
    p = g.pos
    if p["hedge_done_qty"] and p["etf_qty"] <= p["hedge_done_qty"]:
        return p["etf_qty"]
    return _hedge_covered_shares()


def _fresh_quote_source(source_at, now, wall, max_age=None):
    age = CFG["retry_quote_sec"] if max_age is None else max_age
    if not 0 <= now - source_at <= age:
        return False
    stamp = datetime.datetime.fromtimestamp(source_at, MARKET_TZ)
    return _market_session(stamp) == _market_session(wall) != "" and stamp.date() == wall.date()


def _quoted_delta(code, now):
    sample = g.option_deltas.get(contract_identity(code))
    if sample is None:
        return None
    delta, sources, prices = sample
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    if delta is None or not all(_fresh_quote_source(at, now, wall, CFG["delta_max_age"]) for at in sources):
        return None
    # 结果入队后行情仍可能跳变，按查询前的原始价格再校验一次。
    for symbol, anchor, key in ((code, prices[0], "delta_option_move"),
                                (settings()["etf_code"], prices[1], "delta_etf_move")):
        book = g.order_books.get(contract_identity(symbol))
        if anchor and book and abs(book["price"] / anchor - 1) > CFG[key] + 1e-12:
            return None
    return delta


def _option_etf_px(now):
    """期权执行按 ETF 实时报价计价。仅无行情进程的离线回放兼容分钟价。"""
    code = settings()["etf_code"]
    book = g.order_books.get(code)
    if book:
        wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
        if _fresh_quote_source(book["source_at"], now, wall, CFG["option_quote_sec"]):
            return book["price"]
        return 0.0
    return 0.0 if g.market_required else _quoted_px(code, now)


def _quoted_px(code, now):
    option = _is_option_code(code)
    if option and not _quote_multiplier(code):
        return 0.0
    px = g.last_px.get(code, 0.0)
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    source_at = g.quote_source_at.get(code)
    if source_at is not None:
        age = CFG["option_quote_sec"] if option else CFG["retry_quote_sec"]
        return px if _fresh_quote_source(source_at, now, wall, age) and 0 < px < math.inf else 0.0
    if option and g.market_required:
        return 0.0
    return px if 0 < px < math.inf and _fresh_bar(g.last_quote_ts.get(code), wall) else 0.0


def _option_close_px(code, now=None):
    now = time.time() if now is None else now
    px = _quoted_px(code, now)
    if px:
        g.last_option_close_warning.pop(code, None)
        return px
    _sub(code)
    if now - g.last_option_close_warning.get(code, float("-inf")) >= 30.0:
        log("[平仓受阻] %s 暂无有效期权报价或乘数，等待行情" % (code or "未知合约"))
        g.last_option_close_warning[code] = now
    return 0.0


def _etf_px():
    return float(g.last_px.get(settings()["etf_code"], 0.0))


def _etf_close_px(now=None):
    """ETF 平仓可用报价：带报价有效期检查，禁止用前一日缓存价。

    跨日优化时，若跨日后 ETF 行情尚未推送，last_px 还
    停在昨日收盘价——直接拿去下单等于用过期价成交。这里与补单
    （_retry_canceled_order）共用同一套 _fresh_bar 有效期判断：报价必须
    落在当前交易时段且不早于 retry_quote_sec，否则视为缺价，等待并告警。
    """
    now = time.time() if now is None else now
    code = settings()["etf_code"]
    px = _quoted_px(code, now)
    if px:
        g.last_option_close_warning.pop(code, None)
        return px
    _sub(code)
    if now - g.last_option_close_warning.get(code, float("-inf")) >= 30.0:
        log("[平仓受阻] %s 暂无有效 ETF 报价（可能是前一日缓存价），等待行情" % code)
        g.last_option_close_warning[code] = now
    return 0.0


def _ref_day():
    """策略当前所在日：优先取行情 bar 的日期，拿不到才退回系统日期。
    回测时系统日期和行情日期不是一回事——用 today() 会算错合约月份、算错剩余天数，
    结果是要么选到已经到期的当月合约，要么把好合约误判成临期。"""
    d = g.cur_day or ""
    if len(d) == 8 and d.isdigit():
        try:
            return datetime.datetime.strptime(d, "%Y%m%d").date()
        except Exception:
            pass
    return datetime.date.today()


def _days_left(expiry):
    """到期日 20261223 -> 剩余自然日；解析失败返回 -1（视为未知，不拦）。"""
    try:
        d = datetime.datetime.strptime(str(expiry)[:8], "%Y%m%d").date()
    except Exception:
        return -1
    return (d - _ref_day()).days


def _pick_month():
    return pick_option_month(_ref_day(), CFG["opt_month_mode"], CFG["min_days_expiry"])


def _chain_key(kind, month):
    prefix = settings()["etf_code"] + "|" if getattr(g, "books", None) else ""
    return prefix + "%s|%s" % (month, kind)


def _request_chain(kind, month, now=None, *, refresh=False):
    """返回是否尝试或复用了请求，以及已确认送达的查询编号。"""
    now = time.time() if now is None else now
    _ensure_chain_day(now)
    key = _chain_key(kind, month)
    if key in g.opt_chains and not refresh:
        return False, None
    if key in g.opt_req:
        return True, g.opt_req[key]["id"]
    if g.market_required and not _market_online():
        return False, None
    interval = CFG["chain_edge_refresh_sec"] if refresh else CFG["chain_retry_sec"]
    if now - g.chain_req_at.get(key, float("-inf")) < interval:
        return False, None
    g.chain_req_at[key] = now
    request_id = uuid.uuid4().hex
    command = {"t": "OPTLIST", "underlying": settings()["opt_underlying"], "month": month,
               "kind": kind, "request_id": request_id}
    if g.market_required:
        command["session"] = g.market_session
    try:
        sent = g.gw and g.gw.send(command, timeout=0.05)
    except Exception as exc:
        log("[期权链] %s 请求写入异常：%s" % (key, exc))
        return True, None
    if not sent:
        log("[期权链] %s 请求未确认写入" % key)
        return True, None
    g.opt_req[key] = {"id": request_id, "instrument": settings()["etf_code"], "deadline": now + CFG["chain_timeout"]}
    log("[期权链] 请求 %s" % key)
    return True, request_id


def _expire_chain_requests(now):
    for key, request in list(g.opt_req.items()):
        if now >= request["deadline"]:
            del g.opt_req[key]
            log("[期权链] %s 查询超时" % key)


def _pending_open_is_current(pending, wall):
    return (pending["day"] == g.cur_day == wall.strftime("%Y%m%d")
            and pending["session"] == _market_session(wall) != ""
            and wall.strftime("%H%M") < CFG["flat_time"]
            and 0 <= wall.timestamp() - pending["signal_wall"] <= CFG["open_retry_sec"])


def _expire_pending_open(now):
    pending = g.pending_open
    if not pending:
        return
    active = g.opt_req.get(_chain_key("P", pending["month"]))
    if not _pending_open_is_current(pending, datetime.datetime.fromtimestamp(now, MARKET_TZ)):
        reason = "信号已过期"
    elif (not pending.get("row") and not g.opt_chains.get(_chain_key("P", pending["month"]))
          and pending["attempts"] >= 2
          and (not active or active["id"] != pending["request_id"])):
        reason = "两轮期权链查询均未完成"
    else:
        return
    g.pending_open = None
    log("[开仓] %s，丢弃做空信号 %s" % (reason, pending["ts"]))


def _poll_pending_open(now):
    pending = g.pending_open
    if not pending:
        return
    if pending.get("row") or g.opt_chains.get(_chain_key("P", pending["month"])):
        _resume_pending_open(pending, datetime.datetime.fromtimestamp(now, MARKET_TZ))
        return
    active = g.opt_req.get(_chain_key("P", pending["month"]))
    if active and active["id"] == pending["request_id"]:
        return
    attempted, request_id = _request_chain("P", pending["month"], now)
    if attempted:
        pending["attempts"] += 1
        pending["request_id"] = request_id
        _expire_pending_open(now)


def _resume_pending_open(pending, wall):
    if (not g.pos_synced or g.state_failed or g.restarting_orders
            or g.pos["dir"] != 0 or _has_legs() or _has_pending() or g.pending_hedge
            or not g.gw or not g.gw.alive() or not CFG["allow_short"]
            or g.day_trades >= CFG["max_trades_day"] or _directional_open_block()):
        g.pending_open = None
        log("[开仓] 丢弃挂起信号 %s，交易或持仓条件已变化" % pending["ts"])
        return

    ctx = g.ctx or {}
    ts = ctx.get("ts", "")
    if not _minute_pair_ready():
        return
    close = ctx.get("close", 0)
    lower = ctx.get("lower", 0) * (1.0 - CFG["short_buffer_rate"])
    if (not ctx.get("features_ready", True)
            or ts < pending["ts"] or ts != g.last_quote_ts.get(settings()["index_code"])
            or not _fresh_bar(ts, wall)
            or not _fresh_bar(g.last_quote_ts.get(settings()["etf_code"]), wall)
            or not 0 < _etf_px() < math.inf or not 0 < close < lower < math.inf):
        g.pending_open = None
        log("[开仓] 丢弃挂起信号 %s，最新行情未确认做空突破" % pending["ts"])
        return

    # 尚无委托或成交，等待期间平值可能已经跨档。
    row = _pick_contract("P", pending["month"])
    if not row:
        return
    pending["row"] = row
    if _ownership_blocks("OPT", "BUY", row["code"]):
        g.pending_open = None
        return
    _sub(row["code"])
    now = wall.timestamp()
    _option_timing(pending.get("signal_id"), row["code"], now)
    if not _quoted_px(row["code"], now) or _quoted_delta(row["code"], now) is None:
        return
    g.pending_open = None
    _dispatch_open(pending["action"], row,
                   pending["reason"], pending["signal_wall"],
                   pending.get("signal_id"))


def _assemble_optlist(message):
    """合并 OPTLIST 分片回报（按 part/total），未分片时原样返回。

    适配器侧按 UTF-8 字节数拆包，避免单包超 1020 字节槽位上限；这里按
    request_id/kind/month 关联、按 part 顺序合并 rows。
    """
    part, total = message.get("part"), message.get("total")
    if part is None or total is None:
        return message
    if (type(part) is not int or type(total) is not int
            or not 0 <= part < total
            or not isinstance(message.get("rows"), list)):
        return None
    key = (message.get("request_id"), message.get("kind"), message.get("month"))
    if part == 0:
        g.optlist_parts[key] = (total, 0, [])
    batch = g.optlist_parts.get(key)
    if batch is None or batch[0] != total or batch[1] != part:
        g.optlist_parts.pop(key, None)
        return None
    items = batch[2]
    items.extend(message["rows"])
    if part + 1 < total:
        g.optlist_parts[key] = (total, part + 1, items)
        return None
    g.optlist_parts.pop(key, None)
    merged = dict(message)
    merged["rows"] = items
    return merged


def on_optlist(m):
    _ensure_chain_day(time.time())
    if not getattr(g, "books", None):
        return _on_optlist(m)
    owner = next((r["instrument"] for r in g.opt_req.values() if r["id"] == m.get("request_id")), None)
    if owner and m.get("underlying", owner) == owner:
        with portfolio.select(_engine_module, owner):
            _on_optlist(m)


def _on_optlist(m):
    """处理查询回报，按请求编号恢复仍有效的挂起信号。"""
    kind = m.get("kind")
    month = m.get("month") or ""
    if kind not in ("C", "P") or not month:
        return
    m = _assemble_optlist(m)
    if m is None:
        return
    key = _chain_key(kind, month)
    now = time.time()
    _expire_chain_requests(now)
    _expire_pending_open(now)
    pending = g.pending_open
    waiting_open = pending and kind == "P" and month == pending["month"]
    hedge = g.pending_hedge
    waiting_hedge = hedge and kind == "P" and month == (hedge.get("month") or _pick_month())
    rows = [r for r in (m.get("rows") or []) if isinstance(r, dict)
            and isinstance(r.get("code"), str) and _is_option_code(r["code"])
            and type(r.get("strike")) in (int, float) and 0 < r["strike"] < math.inf]
    if getattr(g, "books", None):
        rows = [r for r in rows if r.get("code", "").endswith((settings()["etf_code"][-3:], settings()["etf_code"][-3:] + "O"))]
    err = m.get("err") or ""
    active = g.opt_req.get(key)
    if not active or active["id"] != m.get("request_id"):
        if not g.market_required and not active and not waiting_open and not waiting_hedge and rows and not err:
            g.opt_chains.setdefault(key, rows)
        return
    del g.opt_req[key]
    if not waiting_open or pending["request_id"] != active["id"]:
        pending = None

    if err or not rows:
        log("!!! 期权链 %s 为空：%s" % (key, err or "适配器无返回"))
        if pending:
            g.pending_open = None
            log("[开仓] 期权链查询未返回可用合约，丢弃做空信号 %s" % pending["ts"])
        return

    g.opt_chains[key] = rows
    g.warm_at = 0.0
    log("期权链 %s 就绪 %d 个行权价 %s"
        % (key, len(rows),
           "/".join("%.2f" % float(r.get("strike", 0) or 0) for r in rows)))

    if pending:
        pending["row"] = _pick_contract("P", pending["month"])
        if pending["row"]:
            _resume_pending_open(pending, datetime.datetime.fromtimestamp(now, MARKET_TZ))

    exposure.advance(_engine_module, now)


def _pick_contract(kind, month):
    """在合约链中选平值合约。"""
    override = (CFG.get("opt_contract_override") or {}).get(kind) or ""
    if override:
        return {"code": override, "strike": 0.0, "expiry": "", "last": 0.0}

    _ensure_chain_day(time.time())
    rows = g.opt_chains.get(_chain_key(kind, month))
    if not rows:
        return None

    s0 = _option_etf_px(time.time())
    if s0 <= 0:
        return None
    eligible = (r for r in rows if r.get("code"))
    return min(eligible, key=lambda r: abs(float(r.get("strike", 0) or 0) - s0), default=None)


def _etf_lot(qty):
    return max(0, int(qty / 100) * 100)


def _put_lots(fen, delta, multiple):
    """对冲 N 份 ETF 需要多少张认沽：|delta| × 张数 × 乘数 ≈ 份数"""
    per = abs(delta) * multiple
    if per <= 0 or not math.isfinite(per) or fen <= 0:
        return 0
    lower = int(fen / per)
    # 比较相邻整数张的净敞口，半张平局取较少张数。
    midpoint = (lower + 0.5) * per
    return lower + int(fen > midpoint and not math.isclose(fen, midpoint, rel_tol=1e-12))


def _etf_can_use():
    """券商侧 ETF 可卖份数。None 表示还没拿到持仓快照。"""
    for p in g.broker_pos:
        if p.get("code") == settings()["etf_code"]:
            return int(p.get("can_use", -1))
    return None


def _dispatch_open(action, row, reason, signal_wall, signal_id=None):
    # 空仓期权链异步回调也必须使用同一目标计算和风控。
    exposure.start(_engine_module, dict(action=action, target=1 if action == "OPEN_LONG" else -1,
                   trigger="breakout", reason=reason, signal_wall=signal_wall,
                   signal_id=signal_id, row=row))


def _start_hedge_release():
    pos = g.pos
    plan = pos["overnight_exit"]
    if plan or not pos["hedge_qty"] or not pos["hedge_contract"]:
        return plan
    if _ownership_blocks("HEDGE", "SELL", pos["hedge_contract"]):
        return None
    # 不再用券商快照"无 ETF"来确认策略 ETF 已清空：本地 etf_qty 由成交回报
    # 维护，etf_qty==0 即意味着所有 ETF 卖出都已成交回报确认。账户混有自有
    # 底仓时券商永远有 ETF，若在这里坚持"券商无 ETF"会让对冲腿永久无法解除。
    plan = {
        "id": uuid.uuid4().hex, "contract": pos["hedge_contract"],
        "etf_start": pos["etf_qty"], "hedge_start": pos["hedge_qty"],
        "etf_sold": 0, "hedge_sold": 0, "attempt_target": 0, "attempts": 0,
        "last_attempt": 0.0,
    }
    pos["overnight_exit"] = plan
    mark_state_dirty()
    return plan


def _hedge_release_room(plan, contract, now):
    pos = g.pos
    if (not plan or contract != plan["contract"] or contract != pos["hedge_contract"]
            or _ownership_blocks("HEDGE", "SELL", contract)):
        return 0, 0
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    if (not _market_session(wall) or wall.strftime("%Y%m%d") != g.cur_day
            or not g.rebalance or plan["id"] != g.rebalance.get("release_id")):
        return 0, 0
    for order in local_orders().values():
        if order["status"] not in ORDER_TERMINAL and not (
                order.get("overnight_exit_id") == plan["id"] and order["leg"] == "ETF"
                and order["side"] == "SELL" and order["status"] in ("SENT", "ACK", "PARTIAL")
                and not order.get("recovering")):
            return 0, 0

    # 券商快照可以修正本地持仓，但不能替代 ETF 卖出的成交回报。
    remaining = max(pos["etf_qty"], plan["etf_start"] - plan["etf_sold"])
    per_lot = abs(_quoted_delta(contract, now) or 0.0) * _held_multiplier("HEDGE")
    if not remaining:
        target = plan["hedge_start"]
        retain = 0
    elif 1 <= per_lot < math.inf:
        retain = math.ceil(remaining / per_lot)
        target = min(math.floor(plan["etf_sold"] / per_lot), plan["hedge_start"] - retain)
    else:
        return 0, 0
    # 目标为净空时，可复用的张数要保留到方向仓归属确认。
    keep = plan.get("keep", 0)
    target = max(0, target - keep)
    room = min(target - plan["hedge_sold"], pos["hedge_qty"] - retain - keep)
    if target < plan["attempt_target"]:
        return target, 0
    if target == plan["attempt_target"] and (
            plan["attempts"] >= 2 or now - plan["last_attempt"] < CFG["order_query_sec"]):
        return target, 0
    return target, max(0, room)


def _release_confirmed_hedge(now):
    if not g.pos_synced or g.state_failed or g.restarting_orders:
        return
    pos = g.pos
    plan = pos["overnight_exit"]
    code = pos["hedge_contract"]
    _, qty = _hedge_release_room(plan, code, now)
    px = _option_close_px(code, now) if qty else 0.0
    if qty and px > 0:
        return on_intent({
            "action": "CLOSE", "side": "SELL", "leg": "HEDGE", "qty": qty,
            "contract": code, "px": px, "strike": pos["hedge_strike"],
            "delta": _quoted_delta(code, now) or 0.0, "ref_px": _etf_px(), "equity": _equity(),
            "trigger": g.rebalance["trigger"], "overnight_exit_id": plan["id"],
            "rebalance_id": g.rebalance["id"], "signal_id": g.rebalance["signal_id"],
            "reason": "ETF 已确认成交 %d 份，解除认沽保护" % plan["etf_sold"],
        })


def _make_signal_id(sig):
    """信号幂等键：同一交易日、同一 bar、同一动作+触发 视为同一决策。

    用确定性字段拼键（而非随机 uuid），才能跨重启去重：历史回补重放同一根
    bar 时键不变，可被 `signal_seen` 拦截。ts 缺失时用随机 uuid 兜底，宁可
    不幂等也不能误拦两个不同信号。
    """
    ts = sig.get("ts") or uuid.uuid4().hex
    prefix = settings()["etf_code"] + "|" if getattr(g, "books", None) else ""
    return prefix + "%s|%s|%s|%s" % (sig.get("action", ""), sig.get("trigger") or "",
                            sig.get("day", g.cur_day), ts)


def _bar_wall(ts):
    """行情适配器已将 TqSdk 分钟线起始时间转为北京时间结束时刻，此处转为 Unix 秒。"""
    if not isinstance(ts, str) or len(ts) != 12:
        return 0.0
    try:
        return datetime.datetime.strptime(ts, "%Y%m%d%H%M").replace(tzinfo=MARKET_TZ).timestamp()
    except ValueError:
        return 0.0


def _track_decision_lag(sig):
    """决策延迟埋点：bar 定稿 → 信号产生，纳入心跳 + 超阈值告警。

    决策时点滞后最直观的度量是「bar 数据定稿后，引擎多快拍板」。lag =
    signal_wall - bar 定稿时刻；正常应 ≤ 数秒（bar 定稿后秒级推送 + 秒级决策）。
    超过 decision_lag_warn_sec 说明链路某处又卡住了（推送延迟 / 引擎阻塞），
    按 300s 节流外呼，避免无人值守下「决策悄悄变慢」却无感知。
    """
    bar_wall = _bar_wall(sig.get("ts") or "")
    if bar_wall <= 0:
        return
    wall = float(sig.get("signal_wall") or time.time())
    lag = wall - bar_wall
    g.last_decision_lag = lag
    thr = float(CFG.get("decision_lag_warn_sec", 10.0))
    if lag > thr and time.time() - getattr(g, "_decision_lag_warn_at", 0.0) >= 300:
        g._decision_lag_warn_at = time.time()
        _alert("WARNING", "decision_lag",
               "决策延迟 %.1fs 超过阈值 %.0fs（bar %s 定稿后迟迟未决策）"
               % (lag, thr, sig.get("ts")),
               lag_sec=lag, bar_ts=sig.get("ts"), threshold=thr)


def _option_timing(signal_id, code, now):
    trace = g.timings.get(signal_id)
    if trace is None:
        return
    trace.setdefault("selected", now)
    if _quoted_px(code, now):
        trace.setdefault("quote", now)
    if _quoted_delta(code, now) is not None:
        trace.setdefault("delta", now)


def _signal(sig):
    """信号统一出口：补上日期与 bar 时间戳，做幂等去重，再投递给决策层。"""
    sig = dict(sig)
    sig.setdefault("instrument", settings()["etf_code"])
    sig.setdefault("day", g.cur_day)
    sig.setdefault("ts", (g.ctx or {}).get("ts", ""))
    sig.setdefault("signal_wall", (g.ctx or {}).get("decision_wall", time.time())
                   if sig.get("trigger") in ("breakout", "line") else time.time())
    sig.setdefault("signal_id", _make_signal_id(sig))
    if sig["signal_id"] in g.signal_seen:
        _audit("signal_dup", signal_id=sig["signal_id"], action=sig["action"])
        return
    if g.account_guard:
        g.account_guard.remember(sig)
    g.signal_seen[sig["signal_id"]] = sig["day"]
    if sig.get("ts") and sig.get("trigger") in ("line", "tp", "conflict", "optimize", "breakout"):
        g.last_decision = sig["ts"]
    mark_state_dirty()
    if sig.get("trigger") != "tail":
        _track_decision_lag(sig)

    if len(g.timings) >= 256:
        g.timings.pop(next(iter(g.timings)))
    g.timings[sig["signal_id"]] = {"start": sig["signal_wall"]}
    stamp, received = g.bar_received.get(settings()["index_code"], (None, None))
    valid = received is not None and stamp == sig["ts"]
    _audit("signal", signal_id=sig["signal_id"], action=sig.get("action"),
           signal_wall=sig["signal_wall"],
           feed_ms=(received-_bar_wall(stamp))*1000 if valid else None,
           decision_ms=(sig["signal_wall"]-received)*1000 if valid else None,
           trigger=sig.get("trigger"), reason=sig.get("reason", ""), target=sig.get("target"),
           frac=float(sig.get("frac", 1.0)), ts=sig.get("ts"),
           flat_round=sig.get("flat_round"))
    log("[信号] %s  %s  比例 %.2f  %s"
        % (settings()["etf_code"], sig.get("action"), float(sig.get("frac", 1.0)), sig.get("reason", "")))
    g.bus.dispatch("signal", sig)


def on_signal(sig):
    now = time.time()
    _expire_chain_requests(now)
    _expire_pending_open(now)
    equity = _equity()
    if equity <= 0 and sig["action"] not in ("CLOSE", "TP_HALF"):
        return

    action = sig["action"]
    frac = sig.get("frac", 1.0)
    reason = sig.get("reason", "")
    signal_wall = sig.get("signal_wall", now)
    signal_id = sig.get("signal_id")

    if sig.get("trigger") == "overnight":
        return
    if action in ("CLOSE", "TP_HALF"):
        exposure.start(_engine_module, sig)
        return
    if action in ("OPEN_LONG", "OPEN_SHORT"):
        if g.account_guard and not g.account_guard.ready(now):
            g.account_guard.defer(sig)
            return
        if _directional_open_block() or g.day_trades >= CFG["max_trades_day"]:
            return
        ts = sig.get("ts", (g.ctx or {}).get("ts", ""))
        wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
        session = _market_session(wall)
        if (not session or not _fresh_bar(ts, wall) or _hhmm(ts) not in CFG["decision_times"]
                or wall.strftime("%H%M") >= CFG["flat_time"]
                or not 0 <= now - signal_wall <= CFG["open_retry_sec"]):
            return
        if g.market_required and (not _market_online() or g.market_transport_fault or _hist_download_needed()):
            return
        if action == "OPEN_SHORT" and not CFG["allow_short"]:
            return
        if _has_legs() or g.rebalance or _has_pending():
            exposure.start(_engine_module, dict(sig, trigger="breakout",
                           target=1 if action == "OPEN_LONG" else -1))
            return
        if not _quoted_px(settings()["etf_code"], now):
            if g.market_required:
                g.pending_etf_signal = dict(sig, ts=ts, signal_wall=signal_wall)
                _sub(settings()["etf_code"])
            return
        g.pending_etf_signal = None
        if action == "OPEN_LONG":
            if g.pending_open:
                log("[开仓] 新做多信号接替挂起的做空信号 %s" % g.pending_open["ts"])
                g.pending_open = None
            _dispatch_open(action, None, reason,
                           signal_wall, signal_id)
            return
        if not CFG["allow_short"] or ts <= g.last_chain_signal_ts:
            return
        month = _pick_month()
        row = _pick_contract("P", month)
        if row and _quoted_px(row["code"], now) and _quoted_delta(row["code"], now) is not None:
            g.pending_open = None
            _dispatch_open(action, row, reason, signal_wall, signal_id)
            return
        g.pending_open = {"action": action, "frac": frac, "reason": reason, "month": month,
                          "signal_wall": signal_wall, "ts": ts, "day": sig.get("day", g.cur_day),
                          "session": session, "attempts": 0, "request_id": None, "row": row,
                          "signal_id": signal_id}
        g.last_chain_signal_ts = ts
        if row:
            _sub(row["code"])
        else:
            _poll_pending_open(now)
        return


def _resume_etf_signal(now):
    sig = g.pending_etf_signal
    if not sig:
        return
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    if (_has_legs() or not _fresh_bar(sig["ts"], wall)
            or not 0 <= now - sig["signal_wall"] <= CFG["open_retry_sec"]
            or wall.strftime("%H%M") >= CFG["flat_time"]):
        g.pending_etf_signal = None
        return
    if not _minute_pair_ready() or not _quoted_px(settings()["etf_code"], now):
        return
    g.pending_etf_signal = None
    ctx = g.ctx or {}
    if ctx.get("ts") != sig["ts"]:
        if not ctx.get("features_ready"):
            return
        long_entry = sig["action"] == "OPEN_LONG" and ctx["close"] > ctx["upper"]
        short_entry = (sig["action"] == "OPEN_SHORT" and CFG["allow_short"]
                       and ctx["close"] < ctx["lower"] * (1.0 - CFG["short_buffer_rate"]))
        if not long_entry and not short_entry:
            return
    on_signal(sig)


def _order_expires_at(now, trigger, signal_wall):
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    session = _market_session(wall)
    if not session:
        return now
    end = wall.replace(hour=11, minute=30, second=0, microsecond=0) if session == "am" else (
        wall.replace(hour=15, minute=0, second=0, microsecond=0))
    deadline = min(now + min(30.0, CFG["order_submit_sec"]), end.timestamp())
    if trigger == "breakout":
        cutoff = CFG["flat_time"]
        cutoff = wall.replace(hour=int(cutoff[:2]), minute=int(cutoff[2:]),
                              second=0, microsecond=0).timestamp()
        deadline = min(deadline, cutoff, signal_wall + CFG["open_retry_sec"])
    return deadline


def _buy_qty(qty, leg, profile, equity, price, now, multiple, plan=None):
    amount = portfolio.capacity(_engine_module, leg, now, plan)
    unit = portfolio.unit(_engine_module, leg, price, multiple)
    qty = min(qty, int((amount + 1e-8) / unit))
    return _etf_lot(qty) if leg == "ETF" else qty


def _flat_round_counted(round_id, day):
    return any(o.get("flat_round") == round_id and o["day"] == day and not o.get("not_sent")
               for o in local_orders().values())


def _is_retry(plan, leg, side, contract):
    """从已下发委托识别补单，包括重启恢复、分批解保护及旧版无阶段字段的委托。"""
    if not plan:
        return False
    identity = contract_identity(contract)
    return any(o.get("rebalance_id") == plan["id"] and not o.get("not_sent")
               and o.get("rebalance_stage", 0 if o.get("action") == "CLOSE" else plan["stage"]) == plan["stage"]
               and o["leg"] == leg and o["side"] == side
               and contract_identity(o["contract"]) == identity for o in local_orders().values())


def _order_price(leg, side, contract, ref, retry, now):
    book = {}
    if retry:
        book = g.order_books.get(contract_identity(contract), {})
        if book and CFG["retry_opponent_price"]:
            wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
            age = CFG["option_quote_sec"] if leg in OPTION_LEGS else None
            if not _fresh_quote_source(book["source_at"], now, wall, age):
                return None
            ref = book["price"]
        else:
            # 兼容仅有有效成交参考价的旧行情，盘口缺失时只挂边界。
            ref = _quoted_px(contract, now)
    return order_pricing.price(settings(), leg, side, ref, retry, book, now)


def _reject_unsent(order):
    order.update(status="REJECTED", not_sent=True)
    key = order.get("attempt_key")
    if key and g.rebalance and g.rebalance["id"] == order.get("rebalance_id"):
        attempts = g.rebalance["attempts"]
        attempts[key] = max(0, attempts.get(key, 0) - 1)
    parent = g.orders.get(order.get("parent_oid"))
    if parent and not g.rebalance and not parent.get("restored"):
        parent["retry_used"] = False
    round_id = order.get("flat_round")
    if (round_id and order["day"] == g.cur_day and g.flat_tries > 0
            and not _flat_round_counted(round_id, order["day"])):
        g.flat_tries -= 1
    plan = g.pos["overnight_exit"]
    if (plan and order["leg"] == "HEDGE" and order["side"] == "SELL"
            and order.get("overnight_exit_id") == plan["id"]
            and order["sent_wall"] == plan["last_attempt"] and plan["attempts"] > 0):
        # 仍用 last_attempt 限流，避免不可提交时每次 tick 都重发。
        plan["attempts"] -= 1


def on_intent(it):
    """事前风控 -> 下发。side 直接决定开平，不再从 action 反推。"""
    tail = bool(g.rebalance and g.rebalance["id"] == it.get("rebalance_id")
                and it.get("trigger") == "tail")
    if _review_blocked(tail=tail):
        _audit("intent_reject", reason="行情恢复检查未完成", signal_id=it.get("signal_id"))
        return
    risk_start = time.monotonic()
    poll_persistence()
    _check_rpt_gaps()
    action = it["action"]
    side = it.get("side", "BUY")
    leg = it.get("leg", "OPT")
    qty = int(it["qty"])
    equity = it["equity"]
    contract = it.get("contract") or ""
    if getattr(g, "books", None) and not portfolio.matches(_engine_module, settings()["etf_code"], leg, contract):
        _alert("CRITICAL", "contract_mismatch", "合约与当前标的不匹配", contract=contract)
        return
    ref = float(it.get("px", 0) or 0)
    opening = (side == "BUY")
    if (it.get("directional") or (opening and leg != "HEDGE")) and (
            datetime.datetime.fromtimestamp(time.time(), MARKET_TZ).strftime("%H%M") >= CFG["flat_time"]
            or not _minute_pair_ready()):
        return
    rid = it.get("rebalance_id")
    if rid and (not g.rebalance or rid != g.rebalance["id"]):
        return
    # 分笔释放只认 ETF 成交额度。其他解保护必须由当前净敞口计划明确授权。
    releasing = side == "SELL" and leg == "HEDGE" and bool(it.get("overnight_exit_id"))
    if side == "SELL" and leg == "HEDGE" and not releasing and not rid:
        return
    if rid and it.get("directional") and exposure._open_block(_engine_module, g.rebalance, time.time()):
        return
    plan_id = it.get("overnight_exit_id")
    plan = g.pos["overnight_exit"]
    flat_round = it.get("flat_round")
    signal_id = it.get("signal_id")

    if qty <= 0 or not contract or not 0 < ref < math.inf:
        return

    # 下单防重（本地第二道兜底）：同一 signal_id 对同一 (side, leg, contract)
    # 只允许一个活跃订单。信号幂等在 _signal 层拦重复信号，这里再兜一层，
    # 防止意图被直接投递（挂起恢复 / 补单 / 上游重复推送）时重复下单。
    if signal_id:
        for o in local_orders().values():
            if (o.get("signal_id") == signal_id and o["side"] == side
                    and o["leg"] == leg and o["contract"] == contract
                    and o["status"] not in ORDER_TERMINAL):
                _audit("order_dup", signal_id=signal_id, side=side, leg=leg,
                       contract=contract, qty=qty, existing_oid=o.get("oid"),
                       existing_status=o.get("status"))
                log("下单防重：%s %s %s 已有在途订单 %s，拒绝重复"
                    % (side, leg, contract, o.get("oid")))
                return

    if (not g.pos_synced or g.state_failed or g.state_foreign or g.ipc_recovery
            or g.restarting_orders or _has_uncertain_order()):
        log("风控拒单：委托或持仓待确认")
        _audit("intent_reject", action=action, side=side, leg=leg, contract=contract,
               qty=qty, signal_id=signal_id, reason="委托或持仓待确认")
        return
    if g.account_guard and not g.account_guard.authorize(it, time.time()):
        _audit("account_intent_blocked", signal_id=signal_id, leg=leg, side=side,
               phase=g.account_guard.phase)
        if not it.get("directional"):
            g.account_guard._warn("减险所需账户、持仓或在途委托未核清")
        return
    if _ownership_blocks(leg, side, contract):
        log("风控拒单，%s %s %s 涉及归属未确认的期权仓位" % (leg, side, contract))
        _audit("intent_reject", action=action, side=side, leg=leg, contract=contract,
               qty=qty, signal_id=signal_id, reason="归属未确认")
        return
    if side == "SELL":
        reserved = sum(o["qty"] - o["filled"] for o in local_orders().values()
                       if o["status"] not in ORDER_TERMINAL and o["leg"] == leg
                       and o["side"] == "SELL" and o["contract"] == contract)
        # ETF 按本策略未锁定份额限卖，期权按合约及分腿账本验证。
        limit = _ledger_qty(contract)
        if leg == "ETF":
            limit = g.pos["etf_qty"] - exposure.locked(g.pos, g.cur_day)
            if qty + reserved > limit:
                _audit("intent_reject", leg=leg, qty=qty, reason="超过策略T+1可卖份额")
                return
        elif leg in OPTION_LEGS:
            code_key, qty_key, _ = OPTION_LEGS[leg]
            if g.pos[code_key] == contract:
                limit = max(limit, g.pos[qty_key])
        if qty + reserved > limit:
            log("风控拒单，%s %s 卖出超过本策略持仓" % (leg, contract))
            _audit("intent_reject", action=action, side=side, leg=leg, contract=contract,
                   qty=qty, signal_id=signal_id, reason="卖出超过本策略持仓")
            return
        if leg in OPTION_LEGS:
            if (g.pos[code_key] != contract or qty + reserved > g.pos[qty_key]
                    or qty + reserved > _owned_option_qty(leg, contract)):
                log("风控拒单，%s %s 卖出超过已验证的策略持仓" % (leg, contract))
                _audit("intent_reject", action=action, side=side, leg=leg,
                       contract=contract, qty=qty, signal_id=signal_id,
                       reason="卖出超过已验证的策略持仓")
                return

    if opening:
        # 对冲腿是降风险动作（ETF 多头 + 认沽空头 = 净敞口≈0），不是加仓。
        # 日内亏损熔断和名义上限都不能拦它：越亏越买不到保护，
        # 结果就是最需要保护的时候反而裸多过夜。
        if leg != "HEDGE":
            block = _directional_open_block()
            if block:
                log("风控拒单：%s" % block)
                _audit("intent_reject", action=action, side=side, leg=leg,
                       contract=contract, qty=qty, signal_id=signal_id, reason=block)
                return
        dl = _days_left(it.get("expiry", ""))
        if leg in ("OPT", "HEDGE") and dl >= 0 and dl < int(CFG["min_days_expiry"]):
            log("风控拒单：合约剩 %d 天到期（< %d）" % (dl, CFG["min_days_expiry"]))
            _audit("intent_reject", action=action, side=side, leg=leg,
                   contract=contract, qty=qty, signal_id=signal_id,
                   reason="合约剩余天数不足")
            return
        if leg != "HEDGE" and g.day_trades >= CFG["max_trades_day"] and not (rid and g.rebalance["counted"]):
            log("风控拒单：当日成交已达 %d 笔" % g.day_trades)
            _audit("intent_reject", action=action, side=side, leg=leg,
                   contract=contract, qty=qty, signal_id=signal_id,
                   reason="当日成交笔数达上限")
            return
    # 保护期间上方已核实减险条件，此时只要求实际执行账户的通道在线。
    gateway = g.gw
    if g.account_guard and g.account_guard.phase == "联动保护":
        gateway = g.gw.gws["stk" if leg == "ETF" else "opt"]
    if gateway is None or not gateway.alive():
        log("风控拒单：QMT 适配器心跳超时")
        _audit("intent_reject", action=action, side=side, leg=leg, contract=contract,
               qty=qty, signal_id=signal_id, reason="QMT 适配器心跳超时")
        _alert("CRITICAL", "intent_reject_gateway_offline",
               "风控拒单：QMT 适配器心跳超时",
               action=action, side=side, leg=leg, contract=contract, qty=qty)
        return

    now = time.time()
    trigger = it.get("trigger", "")
    multiple = _quote_multiplier(contract) if leg in OPTION_LEGS else 1
    if not multiple:
        _sub(contract)
        _audit("intent_reject", action=action, side=side, leg=leg, contract=contract,
               qty=qty, signal_id=signal_id, reason="等待 TqSdk 期权合约乘数")
        return
    delta = it.get("delta", 1.0 if leg == "ETF" else 0.0)
    if opening and leg in OPTION_LEGS:
        delta = _quoted_delta(contract, now)
        if leg == "HEDGE" and delta is not None:
            # 保护仓最多覆盖策略现货。超过部分须归属 OPT 并经过方向风控。
            pending = sum(o["qty"] - o["filled"] for o in local_orders().values()
                          if o["status"] not in ORDER_TERMINAL and o["leg"] == "HEDGE"
                          and o["side"] == "BUY")
            if qty + pending + g.pos["hedge_qty"] > _put_lots(g.pos["etf_qty"], delta, multiple):
                _audit("intent_reject", leg=leg, qty=qty, reason="超出策略现货保护需求")
                return
        if delta is None:
            _sub(contract)
            _audit("intent_reject", action=action, side=side, leg=leg, contract=contract,
                   qty=qty, signal_id=signal_id, reason="等待有效的 TqSdk Delta")
            return
    if g.market_required and (not _market_online() or g.market_transport_fault or not _quoted_px(contract, now)
            or (opening and leg in OPTION_LEGS and not _option_etf_px(now))
            or (opening and leg != "HEDGE" and _hist_download_needed())):
        _audit("intent_reject", action=action, side=side, leg=leg, contract=contract,
               qty=qty, signal_id=signal_id, reason="行情离线、过期或预热未完成")
        return
    signal_wall = it.get("signal_wall", now)
    expires_at = _order_expires_at(now, trigger, signal_wall)
    if leg in OPTION_LEGS and g.market_required:
        # 将快照有效期传给交易适配器，队列或落盘延迟不能延长行情寿命。
        expires_at = min(expires_at, g.quote_source_at[contract] + CFG["option_quote_sec"])
        if opening:
            expires_at = min(expires_at,
                             g.order_books[settings()["etf_code"]]["source_at"] + CFG["option_quote_sec"],
                             min(g.option_deltas[contract_identity(contract)][1]) + CFG["delta_max_age"])
    if expires_at <= now:
        return
    new_flat_round = flat_round and not _flat_round_counted(flat_round, g.cur_day)
    if new_flat_round and g.flat_tries >= CFG["flat_max_tries"]:
        return
    if releasing:
        target, room = _hedge_release_room(plan, contract, now)
        if not plan or plan_id != plan["id"] or qty > room:
            log("风控拒单：解除保护委托超出已确认成交额度")
            _audit("intent_reject", action=action, side=side, leg=leg,
                   contract=contract, qty=qty, signal_id=signal_id,
                   reason="解除保护超出已确认成交额度")
            return
        ref = _option_close_px(contract, now)
        if not ref:
            return

    retry = bool(it.get("parent_oid")) or _is_retry(g.rebalance if rid else None, leg, side, contract)
    pricing = _order_price(leg, side, contract, ref, retry, now)
    if not pricing or ("priced_limit" in it and it["priced_limit"] != pricing["limit_px"]):
        _audit("intent_reject", contract=contract, leg=leg, side=side, reason="等待有效参考价或重新分配资金")
        return
    ref, limit_px = pricing["ref"], pricing["limit_px"]
    nd = 3 if leg == "ETF" else 4
    oid = _new_oid()
    profile = "stk" if leg == "ETF" else "opt"
    if opening:
        qty = _buy_qty(qty, leg, profile, equity, limit_px, now, multiple, g.rebalance if rid else None)
        if qty <= 0:
            log("风控拒单：%s 可用资金快照过期或下单预算不足" % profile)
            _audit("intent_reject", action=action, side=side, leg=leg,
                   contract=contract, qty=qty, signal_id=signal_id,
                   reason="可用资金快照过期或下单预算不足")
            return
        if leg == "OPT":
            notional = ((qty + g.pos["qty"]) * abs(delta) * multiple
                        * (_option_etf_px(now) if g.market_required else float(it.get("ref_px", 0))))
            if equity > 0 and notional / equity > CFG["max_notional_x"]:
                log("风控拒单：名义敞口 %.2f 倍 > %.2f"
                    % (notional / equity, CFG["max_notional_x"]))
                _audit("intent_reject", action=action, side=side, leg=leg,
                       contract=contract, qty=qty, signal_id=signal_id,
                       reason="名义敞口超上限")
                return

    msg = {"t": "ORDER", "oid": oid, "code": contract, "action": action,
           "side": side, "qty": qty, "price": limit_px, "kind": leg,
           "expires_at": expires_at}
    order = {"instrument": settings()["etf_code"], "action": action, "side": side, "leg": leg, "qty": qty,
             "px": limit_px, "ref": ref, "contract": contract,
             "strike": it.get("strike", 0.0), "expiry": it.get("expiry", ""),
             "delta": delta, "status": "SENT", "filled": 0,
             "profile": profile, "day": g.cur_day,
             "sent_wall": now, "signal_wall": signal_wall, "expires_at": expires_at,
             "ts": (g.ctx or {}).get("ts", ""), "trigger": trigger,
             "reason": it.get("reason", ""), "parent_oid": it.get("parent_oid"),
             "overnight_exit_id": plan_id, "flat_round": flat_round,
             "rebalance_id": rid, "directional": bool(it.get("directional")),
             "rebalance_stage": g.rebalance["stage"] if rid else None, "attempt_key": it.get("attempt_key"),
             "signal_id": signal_id, "volume_multiple": multiple}
    if releasing:
        previous_attempt = {key: plan[key] for key in ("attempt_target", "attempts", "last_attempt")}
        attempts = plan["attempts"] if target == plan["attempt_target"] else 0
        plan.update(attempt_target=target, attempts=attempts + 1, last_attempt=now)
    g.orders[oid] = order
    if new_flat_round:
        g.flat_tries += 1
    persist_started = time.monotonic()
    risk_ms = 1000 * (persist_started - risk_start)
    persisted = save_state(force=True)
    persist_ms = (time.monotonic() - persist_started) * 1000
    if not persisted:
        del g.orders[oid]
        if new_flat_round:
            g.flat_tries -= 1
        if releasing:
            plan.update(previous_attempt)
        mark_state_dirty()
        _audit("order_fail", oid=oid, action=action, side=side, leg=leg,
               contract=contract, qty=qty, px=limit_px, signal_id=signal_id,
               reason="状态落盘失败", persist_ms=persist_ms)
        return
    gap = _check_rpt_gaps()
    send_time = time.time()
    updated = _order_price(leg, side, contract, ref, retry, send_time) if retry else pricing
    if gap or send_time >= expires_at or not updated or updated["limit_px"] != limit_px:
        _reject_unsent(order)
        mark_state_dirty()
        _audit("order_fail", oid=oid, action=action, side=side, leg=leg,
               contract=contract, qty=qty, px=limit_px, signal_id=signal_id,
               reason="交易回报出现缺口" if gap else "落盘后委托或报价已过期", persist_ms=persist_ms)
        return
    if g.account_guard:
        if not g.account_guard.authorize(it, send_time, oid):
            _reject_unsent(order)
            mark_state_dirty()
            _audit("account_intent_blocked", oid=oid, reason="落盘后账户状态变化")
            return
        g.account_guard.stamp(msg, send_time)
    enqueue_started = time.monotonic()
    try:
        sent = g.gw.send(msg, timeout=0.05)
    except Exception as exc:
        enqueue_ms = (time.monotonic() - enqueue_started) * 1000
        _mark_order_unknown(oid, order, str(exc))
        _audit("order_unknown", oid=oid, action=action, side=side, leg=leg,
               contract=contract, qty=qty, px=limit_px, signal_id=signal_id,
               reason=str(exc), persist_ms=persist_ms, enqueue_ms=enqueue_ms)
        return
    enqueue_ms = (time.monotonic() - enqueue_started) * 1000
    if not sent:
        _reject_unsent(order)
        mark_state_dirty()
        log("下发失败（共享内存写满）：%s" % oid)
        _audit("order_fail", oid=oid, action=action, side=side, leg=leg,
               contract=contract, qty=qty, px=limit_px, signal_id=signal_id,
               reason="共享内存写满", persist_ms=persist_ms, enqueue_ms=enqueue_ms)
        return
    sent_wall = order["enqueued_wall"] = time.time()
    if retry:
        _audit("retry_price", oid=oid, contract=contract, leg=leg, side=side, **updated)
        log("[%s补单] %s %s 最新价=%.*f 委托价=%.*f 定价方式=%s" %
            (leg, side, contract, nd, ref, nd, limit_px, updated["reason"]))
    trace = g.timings.get(signal_id, {})
    selected = trace.get("selected")
    latency = (sent_wall - signal_wall) * 1000
    if latency > 3000:
        log("[延迟] 信号到下单 %.2f 秒 %s" % (latency / 1000, contract))
        _alert("WARNING", "order_delay", "信号到下单超过3秒", oid=oid, elapsed_ms=latency)
        _audit("order_delay", oid=oid, elapsed_ms=latency)
    log("[下发] %s  %s %s  %s %s  限价 %.*f  oid=%s  %s"
        % (contract, "买入" if side == "BUY" else "卖出", leg, f"{qty:,}",
           "份" if leg == "ETF" else "张", nd, limit_px, oid, it.get("reason", "")))
    _audit("order_sent", oid=oid, action=action, side=side, leg=leg,
           signal_ms=latency, risk_ms=risk_ms,
           selection_ms=(selected-signal_wall)*1000 if selected else None,
           quote_ms=(trace["quote"]-selected)*1000 if "quote" in trace else None,
           delta_ms=(trace["delta"]-selected)*1000 if "delta" in trace else None,
           contract=contract, qty=qty, px=limit_px, profile=profile,
           signal_id=signal_id, trigger=trigger, flat_round=flat_round,
           reason=it.get("reason", ""), volume_multiple=multiple, delta=delta,
           persist_ms=persist_ms, enqueue_ms=enqueue_ms)
    return oid


def _review_blocked(*, tail=False):
    if (tail and g.monitor and not g.monitor.check_sync and g.pos_synced
            and not (g.position_request or g.restarting_orders or g.ipc_recovery)
            and g.rebalance and g.rebalance["trigger"] == "tail"):
        # 仅允许归零计划独立于指标恢复。下单仍复核每条交易腿的行情和归属。
        return False
    return bool(g.monitor and g.monitor.needs_review and
                settings()["etf_code"] not in getattr(g.monitor, "reviewed", ()))


def _has_pending():
    return any(o["status"] not in ORDER_TERMINAL or _can_retry(o)
               for o in local_orders().values())


def _has_uncertain_order():
    # 未确认的撤单与成交只阻塞所属标的，资金仍按未成交余额预留。
    # 共享账户的启动、持仓与 IPC 对账闸门仍然全局生效。
    return any(o["status"] not in ORDER_TERMINAL
               and (o.get("recovering") or o["status"] in
                    ("UNKNOWN", "CANCEL_PENDING", "WAIT_DEALS"))
               for o in local_orders().values())


def _can_retry(order):
    return (not order.get("rebalance_id") and order.get("trigger") != "overnight"
            and order["status"] == "CANCELED" and order.get("cancel_accepted")
            and order.get("recovering") and not order.get("restored")
            and not order.get("retry_used") and not order.get("parent_oid")
            and not (order["leg"] == "HEDGE" and order["side"] == "SELL")
            and not _ownership_blocks(order["leg"], order["side"], order["contract"])
            and order["qty"] > order["filled"])


def _equity():
    # 优先用「策略金额」作为仓位基准：设了 strategy_capital 就固定按它算
    # 买入金额 / 权利金上限 / 名义敞口，不再随账户权益波动。0 表示不启用，
    # 回退到下方动态权益。
    cap = float(settings().get("strategy_capital", 0.0) or 0.0)
    if cap > 0:
        return cap
    # 账户余额全部就绪时用余额总和；否则（账户尚未回报、演练/回测模式）
    # 退化为"初始本金 + 累计盈亏"。实盘开仓另有 _directional_open_block()
    # 强制等待当日资金快照，故此兜底不会在实盘按假想本金下单。
    tot = sum(a.get("balance", 0.0) for a in g.accts.values())
    return tot if tot > 0 else (g.init_equity + g.realized + g.unrealized)


def _opening_equity(cap, day, previous_day=None):
    # 首根指数线到达前，实时估值可能已切换到新交易日。
    last_day = g.cur_day if previous_day is None else previous_day
    if g.close_day and g.close_day == last_day and g.close_day < day:
        return cap + g.close_pnl
    return cap + g.realized + g.unrealized


def _market_day(now):
    return datetime.datetime.fromtimestamp(now, MARKET_TZ).strftime("%Y%m%d")


def _hist_download_needed():
    """判断当前交易日是否已经通过 TqSdk 历史回补检查。"""
    return g.hist_download_day != _market_day(time.time())


def _account_equity(day):
    total = 0.0
    for profile in CFG["profiles"]:
        account = g.accts[profile]
        if account.get("day") != day:
            return None
        total += account["balance"]
    return total if math.isfinite(total) else None


def _daily_loss_breached(equity=None):
    cap = float(settings().get("strategy_capital", 0.0) or 0.0)
    if cap > 0:
        # 策略金额模式（日内语义）：基准 = 当日策略日初权益（换日时锁定），
        # 当前 = 策略金额 + 累计盈亏。当日亏损达到 daily_max_loss 即熔断，
        # 次日随换日重置基准。
        base = g.day_start_equity
        current = cap + g.realized + g.unrealized
        return (0 < base < math.inf
                and (base - current) / base >= CFG["daily_max_loss"])
    base = g.day_start_equity
    if equity is None:
        day = _market_day(time.time())
        if g.day_start_equity_day == day:
            equity = _account_equity(day)
    return (equity is not None and 0 < base < math.inf
            and (base - equity) / base >= CFG["daily_max_loss"])


def _directional_open_block():
    _refresh_unrealized()
    now = time.time()
    missing = list(g.mark_missing)
    for leg, code, qty in (("ETF", settings()["etf_code"], g.pos["etf_qty"]),
                           ("OPT", g.pos["contract"], g.pos["qty"]),
                           ("HEDGE", g.pos["hedge_contract"], g.pos["hedge_qty"])):
        if qty and leg not in missing and not _quoted_px(code, now):
            missing.append(leg)
    equity_reason = _equity_block()
    reason = ("成交冲突待核对" if g.fill_conflicts else
              "持仓估值不全 " + "/".join(missing) if missing else
              equity_reason)
    if reason:
        base = g.day_start_equity
        cap = float(settings().get("strategy_capital") or 0)
        current = (cap + g.realized + g.unrealized if cap else
                   _account_equity(_market_day(time.time())))
        _audit("direction_block", instrument=settings()["etf_code"], reason=reason,
               opening=base, realized=g.realized, unrealized=g.unrealized,
               missing=missing, loss_rate=(base-current)/base
               if base > 0 and current is not None and not missing else None)
    return reason


def _equity_block():
    cap = float(settings().get("strategy_capital", 0.0) or 0.0)
    if cap > 0:
        # 策略金额模式（日内语义）：日初基准未锁定（盘中重启/首次启动）时
        # 惰性锁定，以当前策略权益作为当日基准；否则直接判当日亏损是否熔断。
        day = _market_day(time.time())
        if g.day_start_equity_day != day or not 0 < g.day_start_equity < math.inf:
            g.day_start_equity = _opening_equity(cap, day)
            g.day_start_equity_day = day
            mark_state_dirty()
        return "日内亏损熔断" if _daily_loss_breached() else ""
    day = _market_day(time.time())
    if (g.cur_day != day or g.day_start_equity_day != day
            or not 0 < g.day_start_equity < math.inf):
        return "等待当日双账户资金快照和日初权益"
    equity = _account_equity(day)
    if equity is None:
        return "等待当日双账户资金快照"
    return "日内亏损熔断" if _daily_loss_breached(equity) else ""


# ============================================================
# 回报处理
# ============================================================
def _report_order(m, profile):
    order = g.orders.get(m.get("oid"))
    if order is None or (profile and order.get("profile") != profile):
        return None
    broker_id = m.get("broker_id")
    code = m.get("code")
    if ((code and contract_identity(code) != contract_identity(order["contract"]))
            or (broker_id and order.get("broker_id") not in (None, "", broker_id))):
        _mark_order_unknown(m["oid"], order, "委托回报合约或券商委托号不符")
        return None
    if broker_id and broker_id != order.get("broker_id"):
        order["broker_id"] = broker_id
        mark_state_dirty()
    return order


def _mark_order_unknown(oid, order, reason):
    if order["status"] != "UNKNOWN" or not order.get("recovering"):
        order.update(status="UNKNOWN", recovering=True)
        mark_state_dirty()
    if g.recovery_positions:
        g.recovery_order_ids.add(oid)
        g.restarting_orders = True
        g.recovery_positions = False
        g.position_request = None
        mark_state_dirty()
    log("[委托] %s 状态未知，保留报单限制：%s" % (oid, reason))


def _record_broker_evidence(oid, order):
    g.live_missing.discard(oid)
    g.query_notices.pop(oid, None)
    first_seen = not order.get("broker_seen")
    order["broker_seen"] = True
    order.setdefault("broker_seen_at", time.time())
    if order.get("auto_resolved_at") is not None and not order.get("auto_resolution_reopened"):
        order.update(status="UNKNOWN", restored=True, recovering=True,
                     auto_resolution_reopened=True)
        g.recovery_order_ids.add(oid)
        g.restarting_orders = True
        g.recovery_positions = False
        g.position_request = None
        _start_open_order_scan()
        log("[接管] 自动解除的委托 %s 收到迟到回报，暂停报单并重新对账" % oid)
        save_state(force=True)
    elif first_seen:
        mark_state_dirty()


def on_order_ack(m, profile=None):
    o = _report_order(m, profile)
    # 成交回报可能先于委托回报到达，不能把 FILLED 降级回 ACK
    if o is not None and o["status"] == "SENT":
        o["status"] = "ACK"
        mark_state_dirty()


def on_order_err(m, profile=None):
    owner = g.orders.get(m.get("oid"), {}).get("instrument")
    if not owner:
        owner = settings()["etf_code"]  # 无本地订单号时仍走原有未知回报接管流程
    with portfolio.select(_engine_module, owner):
        return _on_order_err(m, profile)


def _on_order_err(m, profile=None):
    oid = m.get("oid")
    if m.get("source") == "order_error_callback":
        # 异常回调不证明拒单。先独立核对归属，避免错配触发 _report_order 的状态变更。
        order = g.orders.get(oid)
        if (not order or profile != order["profile"] or not m.get("code")
                or contract_identity(m["code"]) != contract_identity(order["contract"])):
            log("[委托] 下单异常回报与本地委托不匹配，已忽略")
            return
        if order["status"] in ORDER_TERMINAL or order.get("broker_terminal"):
            return
        reason = _order_error_reason(m)
        if order.get("error_reason") != reason:
            order["error_reason"] = reason
            _audit("order_error_hint", oid=oid, reason=reason)
            mark_state_dirty()
            if order.get("recovering"):
                log("[委托] %s 下单异常线索：%s，继续核对" % (oid, reason))
        if (order["status"] not in ("SENT", "ACK") or order.get("recovering")
                or order.get("broker_terminal") or order.get("cancel_requested")
                or order["filled"] or order.get("reported_filled")):
            return
        # 提前查询沿用正常限频，撤单仍等待原委托超时。
        order["early_error_query"] = True
        _mark_order_unknown(oid, order, "QMT 下单异常：%s，等待核对委托" % reason)
        return
    o = _report_order(m, profile)
    if o is None or o["status"] in ORDER_TERMINAL or o.get("broker_terminal"):
        return
    if (m.get("not_sent") is True and not o["filled"] and not o.get("broker_id")
            and not o.get("broker_seen") and "reported_filled" not in o):
        log("[拒单] %s 适配器确认未提交  %s" % (oid, _order_error_reason(m, "")))
        _audit("order_not_sent", oid=oid)
        _reject_unsent(o)
        mark_state_dirty()
    else:
        reason = _order_error_reason(m)
        o["error_reason"] = reason
        _audit("order_error_hint", oid=oid, reason=reason)
        _mark_order_unknown(oid, o, reason)


def _order_error_reason(message, default="下单结果待确认"):
    # 只信任分类标记。旧适配器的原始异常文本可能包含账号。
    return {"funds": "可用资金不足", "position": "可用持仓不足",
            "price": "委托价格异常", "account_guard": "账户未确认在线或授权已失效"}.get(
                message.get("reason_code"), default)


def _finish_order(order):
    terminal = order.get("broker_terminal")
    if terminal:
        if order["filled"] == order["terminal_filled"]:
            order["status"] = terminal
        elif order["filled"] < order["terminal_filled"]:
            order["status"] = "WAIT_DEALS"
        else:
            order["status"] = "UNKNOWN"
            order["recovering"] = True
    elif order["filled"] == order["qty"]:
        # 重启时需要来自查询或回调的委托终态，以免快照里的挂单被跳过。
        if order.get("cancel_requested"):
            order.update(status="WAIT_DEALS", recovering=True)
        else:
            order["status"] = "WAIT_DEALS" if order.get("restored") else "FILLED"
    elif order["filled"] and order["status"] in ("SENT", "ACK", "PARTIAL"):
        order["status"] = "PARTIAL"


def on_order_st(m, profile=None):
    owner = g.orders.get(m.get("oid"), {}).get("instrument")
    if not owner:
        owner = settings()["etf_code"]  # 无本地订单号时仍走原有未知回报接管流程
    with portfolio.select(_engine_module, owner):
        return _on_order_st(m, profile)


def _on_order_st(m, profile=None):
    oid = m.get("oid")
    attempt = _ipc_replay_attempt(m, profile)
    if m.get("replay_id") and attempt is None:
        return
    if oid in g.legacy_orders:
        if m.get("source") == "query":
            _record_legacy_reply(oid, profile, m)
        return
    o = _report_order(m, profile)
    if o is None:
        return
    _record_broker_evidence(oid, o)
    status = m.get("status")
    reported = m.get("filled")
    if m.get("broker_qty") not in (None, o["qty"]):
        _mark_order_unknown(oid, o, "券商原委托量与本地委托量不符")
        return
    if type(reported) is not int or not 0 <= reported <= o["qty"]:
        if o["status"] not in ORDER_TERMINAL:
            _mark_order_unknown(oid, o, "券商累计成交量缺失或超出原单数量")
        return
    if status in QMT_TERMINAL:
        terminal = QMT_TERMINAL[status]
        if (terminal == "FILLED" and reported != o["qty"]) or (
                terminal == "REJECTED" and reported != 0) or (
                status == 53 and not 0 < reported < o["qty"]):
            _mark_order_unknown(oid, o, "委托终态与成交量不符")
            return
        if o.get("broker_terminal") and (
                o["broker_terminal"] != terminal or reported < o["terminal_filled"]):
            return
        if reported < o.get("reported_filled", 0) or reported < o["filled"]:
            _mark_order_unknown(oid, o, "委托终态的成交量低于已确认成交")
            return
        if attempt is not None:
            attempt["terminal"] = (terminal, reported)
        before = o.get("broker_terminal"), o.get("terminal_filled"), o["status"]
        o.update(broker_terminal=terminal, terminal_filled=reported, reported_filled=reported)
        _finish_order(o)
        if before != (terminal, reported, o["status"]):
            if terminal == "REJECTED":
                hint = o.get("error_reason")
                reason = _order_error_reason(m, hint if hint and hint != "下单结果待确认" else "原因未提供")
                log("[拒单] %s 券商确认废单（状态 57）  %s" % (oid, reason))
                _audit("order_rejected", oid=oid, status=status, reason=reason)
            mark_state_dirty()
        return
    if o["status"] in ORDER_TERMINAL or o.get("broker_terminal"):
        return
    if "reported_filled" not in o or reported > o["reported_filled"]:
        o["reported_filled"] = reported
        mark_state_dirty()
    state = QMT_ACTIVE.get(status, "UNKNOWN")
    if state == "ACK" and o["filled"]:
        state = "PARTIAL"
    if o["status"] == "CANCEL_PENDING" and m.get("source") != "query":
        return
    if state != o["status"]:
        o["status"] = state
        mark_state_dirty()
    if state == "UNKNOWN" and not o.get("recovering"):
        o["recovering"] = True
        mark_state_dirty()
    if (m.get("source") == "query" and status in (48, 49, 50, 55)
            and o.get("recovering") and o.get("broker_id")
            and not o.get("cancel_accepted")
            and (not (g.ipc_recovery or o.get("early_error_query"))
                 or time.time() - o["sent_wall"] >= CFG["order_timeout"])):
        _request_cancel(oid, o)


def _request_cancel(oid, order):
    if not g.gw:
        return
    now = time.time()
    if now - order.get("cancel_sent_at", float("-inf")) < 2 * CFG["order_query_sec"]:
        return
    was_requested = order.get("cancel_requested")
    order["cancel_requested"] = True
    order["cancel_sent_at"] = now
    if not save_state(force=True):
        if not was_requested:
            order.pop("cancel_requested", None)
            mark_state_dirty()
        return
    sent = _send_order_command("CANCEL", oid, order, order["profile"])
    if sent is False:
        order.pop("cancel_requested", None)
        mark_state_dirty()


def _send_order_command(command, oid, order, profile, *, ipc_recovery=False, replay_id=None):
    msg = {"t": command, "oid": oid, "profile": profile, "day": order.get("day", ""),
           "broker_id": order.get("broker_id", ""), "code": order.get("contract", "")}
    if command == "QUERY":
        msg["what"] = "ORDER"
    if ipc_recovery:
        msg["ipc_recovery"] = True
    if replay_id:
        msg["replay_id"] = replay_id
    try:
        return g.gw.send(msg, timeout=0.05)
    except Exception as exc:
        log("[委托] %s %s 传输结果不明：%s" % (oid, command, exc))
        return None


def on_cancel_result(m, profile):
    o = _report_order(m, profile)
    if o is None or not o.get("cancel_requested"):
        return
    if m.get("accepted") is True:
        if not o.get("cancel_accepted"):
            o["cancel_accepted"] = True
            mark_state_dirty()
        if (o["status"] not in ORDER_TERMINAL and o["status"] != "CANCEL_PENDING"
                and not o.get("broker_terminal")):
            o["status"] = "CANCEL_PENDING"
            mark_state_dirty()
    else:
        log("[委托] %s 未确认发出撤单：%s" % (m["oid"], m.get("msg", "")))


def _query_notice(oid, reason):
    now = time.monotonic()
    notices = g.query_notices.setdefault(oid, {})
    if now - notices.get(reason, float("-inf")) < 60:
        return
    notices[reason] = now
    log("[委托] %s %s" % (oid, reason))
    _audit("order_query_pending", oid=oid, reason=reason)


def on_order_query_err(m, profile):
    oid = m.get("oid")
    missing = m.get("missing") is True and not m.get("error") and not m.get("found")
    if oid in g.legacy_orders and missing:
        _record_legacy_reply(oid, profile, None)
    order = g.orders.get(oid)
    if order and (order["profile"] != profile or order["status"] in ORDER_TERMINAL):
        return
    if order and order.get("recovering"):
        if missing and not order.get("broker_seen"):
            g.live_missing.add(oid)
        else:
            g.live_missing.discard(oid)
            if oid in g.missing_order_oids:
                _reset_missing_order_round()
    if order or oid in g.legacy_orders:
        _query_notice(oid, "未匹配委托，继续核对" if missing
                      else "委托查询失败或匹配不唯一，保留限制")


def _record_legacy_reply(oid, profile, row):
    order = g.legacy_orders[oid]
    if row and (row.get("filled") or 0) > 0 and not order.get("has_fills"):
        order["has_fills"] = True
        log("[接管] 旧快照委托 %s 已有成交，无法确定已入账量，需人工核对" % oid)
        mark_state_dirty()
    replies = order.setdefault("replies", {})
    replies[profile] = row
    if any(p not in replies for p in CFG["profiles"]):
        return
    matches = [(p, r) for p, r in replies.items() if r is not None]
    if len(matches) > 1 and not order.get("warned_ambiguous"):
        order["warned_ambiguous"] = True
        log("[接管] 旧快照委托 %s 在多个账户匹配，需人工核对" % oid)
    if len(matches) != 1 or order.get("has_fills") or order.get("ambiguous"):
        return
    matched_profile, matched = matches[0]
    identity = order.get("identity")
    if identity and (matched_profile != identity["profile"]
                     or (identity["broker_id"] and matched.get("broker_id") != identity["broker_id"])
                     or (identity["code"] and matched.get("code") != identity["code"])):
        return
    if (matched.get("status") in (54, 57) and matched.get("filled") == 0
            and (order["qty"] is None or matched.get("broker_qty") in (None, order["qty"]))):
        del g.legacy_orders[oid]
        mark_state_dirty()
        log("[接管] 旧快照委托 %s 已终止，成交量为零" % oid)


def on_deal(m, profile=None):
    owner = g.orders.get(m.get("oid"), {}).get("instrument")
    if not owner:
        owner = settings()["etf_code"]  # 无本地订单号时仍走原有未知回报接管流程
    with portfolio.select(_engine_module, owner):
        return _on_deal(m, profile)


def _fill_conflict(order, msg, diffs):
    oid, key = msg["oid"], str(msg["deal_id"])
    conflicts = g.fill_conflicts.setdefault(oid, {})
    if key in conflicts:
        return
    conflicts[key] = {"day": g.cur_day, "differences": diffs}
    _audit("fill_conflict", oid=oid, deal_id=key, differences=diffs)
    _alert("CRITICAL", "fill_conflict_" + settings()["etf_code"],
           "成交明细冲突，暂停本标的方向增仓，请核对券商逐笔成交", oid=oid, deal_id=key)
    save_state(force=True)
    if g.gw:
        _send_order_command("QUERY", oid, order, order["profile"])


def _on_deal(m, profile=None):
    oid = m.get("oid")
    qty = int(m.get("qty", 0))
    px = float(m.get("price", 0.0))
    if qty <= 0 or not 0 < px < math.inf:
        return

    if oid in g.legacy_orders:
        if not g.legacy_orders[oid].get("has_fills"):
            g.legacy_orders[oid]["has_fills"] = True
            mark_state_dirty()
        log("[接管] 旧快照委托 %s 有成交，需核对已入账数量" % oid)
        return
    o = _report_order(m, profile)
    if o is None:
        if oid in g.orders:
            return
        if m.get("legacy_tag") is True:
            # 旧标签只能供适配器预筛，完整订单号未出现在本地快照时不能归属。
            return
        if g.startup_reconciling and profile and oid:
            _remember_untracked_order(profile, dict(m, day=(m.get("ts") or "")[:8], filled=qty))
            g.restarting_orders = True
            g.recovery_positions = False
            g.position_request = None
            save_state(force=True)
            return
        log("收到未知委托的成交 oid=%s（已知 %d 笔），触发持仓重同步"
            % (oid, len(g.orders)))
        _request_resync("未知成交 %s" % oid)
        return

    _record_broker_evidence(oid, o)
    side = o.get("side", "BUY")
    leg = o.get("leg", "OPT")
    deal_id = m.get("deal_id")
    track_deal = deal_id not in (None, "")
    if track_deal and (str(deal_id) in o.get("fill_fees", {}) or
                       any(str(d) == str(deal_id) for d in o.get("deal_ids", ()))):
        diffs = trading_fees.differences(o, m)
        if diffs:
            _fill_conflict(o, m, diffs)
            return
        trading_fees.correct(_engine_module, o, m, qty, px)
        return
    if track_deal and m.get("side") and m["side"] != side:
        _fill_conflict(o, m, trading_fees.differences(o, m))
        _mark_order_unknown(oid, o, "成交买卖方向与委托不一致")
        return
    if leg in OPTION_LEGS and not track_deal:
        _mark_order_unknown(oid, o, "期权成交缺少可核验编号")
        return

    filled_before = o.get("filled", 0)
    if (filled_before + qty > o["qty"] or o["status"] == "REJECTED"
            or (o.get("broker_terminal") and filled_before + qty > o["terminal_filled"])):
        _mark_order_unknown(oid, o, "收到超出已确认数量的成交回报")
        return
    pos = g.pos
    plan = pos["overnight_exit"]
    plan_id = o.get("overnight_exit_id")
    if plan_id and (not track_deal or not plan or plan["id"] != plan_id):
        _mark_order_unknown(oid, o, "保护释放成交无法核对计划或成交编号")
        return
    mult = 1
    if leg in OPTION_LEGS:
        contract = o["contract"]
        # 下单时保存的乘数允许在行情中断时继续按委托入账。
        mult = valid_volume_multiple(o.get("volume_multiple")) or _quote_multiplier(contract)
        if not mult:
            deferred = o.setdefault("deferred_deals", {})
            if str(deal_id) not in deferred:
                deferred[str(deal_id)] = dict(m)
                mark_state_dirty()
                _mark_order_unknown(oid, o, "等待 TqSdk 期权合约乘数后入账")
            _sub(contract)
            return
        o["volume_multiple"] = mult
        before_qty = pos[OPTION_LEGS[leg][1]]
        before_cost = portfolio.premium(_engine_module, leg)
        if not math.isfinite(before_cost):
            _mark_order_unknown(oid, o, "期权持仓原始买入成本待核对")
            return
    pnl = 0.0
    # 混合仓可同时持有净空与 ETF，按成交腿归因，不能依赖组合方向。
    done_dir = -1 if leg == "OPT" else 1
    if leg == "ETF":
        if side == "BUY":
            bought = (m.get("ts") or "")[:8] or o.get("day") or g.cur_day
            if bought >= pos["etf_day"]:
                pos["locked_qty"] = exposure.locked(pos, bought) + qty
                pos["etf_day"] = bought
            old_qty = pos["etf_qty"]
            total_qty = old_qty + qty
            if old_qty:
                pos["etf_px"] = (old_qty * pos["etf_px"] + qty * px) / total_qty
            else:
                entry_day = bought
                pos.update({"dir": 1, "etf_px": px, "etf_day": entry_day,
                            "entry_day": entry_day or g.cur_day,
                            "odd_unhedged": 0, "tp_done": False, "entry_ts": o["ts"]})
            pos["etf_qty"] = total_qty
            _ledger_apply("ETF", "BUY", settings()["etf_code"], qty)
            log(f"[成交] {settings()['etf_code']}  买入 ETF  {qty:,} 份  价格 {px:.3f}  名义 {qty * px:,.2f} 元")
        else:
            cq = min(qty, pos["etf_qty"])
            if cq != qty:
                _mark_order_unknown(oid, o, "ETF 卖出成交超出本地持仓")
                return
            pnl = (px - pos["etf_px"]) * cq
            log(f"[成交] {settings()['etf_code']}  卖出 ETF  {cq:,} 份  {pos['etf_px']:.3f} -> {px:.3f}  毛盈亏 {pnl:+,.2f}")
            pos["etf_qty"] -= cq
            _ledger_apply("ETF", "SELL", settings()["etf_code"], cq)
            if action_is_tp(o):
                pos["tp_done"] = True

    elif leg == "OPT":
        if side == "BUY":
            contract = o.get("contract", "")
            old_qty = pos["qty"]
            total_qty = old_qty + qty
            if old_qty:
                if pos["contract"] != contract:
                    reason = "认沽开仓成交合约不一致 持仓=%s 成交委托=%s" % (pos["contract"], contract)
                    _mark_order_unknown(oid, o, reason)
                    _request_resync(reason)
                    return
                pos["entry_px"] = (old_qty * pos["entry_px"] + qty * px) / total_qty
            else:
                pos.update({"dir": -1, "entry_px": px,
                            "entry_day": (o["ts"] or "")[:8] or g.cur_day,
                            "tp_done": False, "entry_ts": o["ts"],
                            "contract": contract, "strike": o.get("strike", 0.0),
                            "expiry": o.get("expiry", ""),
                            "delta": _quoted_delta(contract, time.time()) or 0.0})
            pos["qty"] = total_qty
            pos["volume_multiple"] = _held_multiplier("OPT") or mult
            _ledger_apply("OPT", "BUY", contract, qty)
            log("[成交] 买入认沽 %d 张 %s @%.4f，等效敞口 %.0f 元"
                % (qty, contract, px,
                   qty * abs(o.get("delta", 0.0)) * mult * _etf_px()))
        else:
            cq = min(qty, pos["qty"])
            if cq != qty or pos["contract"] != o["contract"]:
                _mark_order_unknown(oid, o, "认沽卖出成交与本地持仓不符")
                return
            gross = px * cq * mult - before_cost * cq / before_qty
            pnl = gross
            log("[成交] 卖出认沽 %d 张 %s %.4f -> %.4f  毛盈亏 %+.2f"
                % (cq, pos.get("contract", ""), pos["entry_px"], px, pnl))
            pos["qty"] -= cq
            _ledger_apply("OPT", "SELL", o["contract"], cq)
            if not pos["qty"]:
                pos["volume_multiple"] = 0
            if action_is_tp(o):
                pos["tp_done"] = True

    else:   # HEDGE：多头平不掉时用认沽对冲出来的那条腿
        if side == "BUY":
            oq, op_ = pos["hedge_qty"], pos["hedge_px"]
            if oq and pos["hedge_contract"] != o["contract"]:
                _mark_order_unknown(oid, o, "对冲成交合约与现有持仓不符")
                return
            nq = oq + qty
            pos["hedge_px"] = ((op_ * oq + px * qty) / nq) if nq > 0 else px
            pos["hedge_qty"] = nq
            _ledger_apply("HEDGE", "BUY", o.get("contract", ""), qty)
            pos["hedge_contract"] = o.get("contract", "")
            pos["hedge_volume_multiple"] = _held_multiplier("HEDGE") or mult
            pos["hedge_strike"] = o.get("strike", 0.0)
            pos["hedge_expiry"] = o.get("expiry", "")
            pos["delta"] = _quoted_delta(o["contract"], time.time()) or 0.0
            # 用报单时的目标核对成交进度，部分成交和资金裁剪不能误判为完成。
            planned = abs(o.get("delta") or 0.0)
            target = _put_lots(pos["etf_qty"], planned, mult)
            done = planned > 0 and nq >= target
            pos["hedge_done_qty"] = pos["etf_qty"] if done else 0
            pos["dir"] = 0 if done else 1
            # 止盈单成交后必须置位。T+1 下"卖一半"变成了"对冲一半"，
            # 若不置位，只要 pnl 还在阈值上方，每根 bar 都会再发一次，
            # 把一次止盈拆成十几笔对冲单，手续费白付一倍。
            if action_is_tp(o):
                pos["tp_done"] = True
            covered = _hedge_covered_shares()
            log("[成交] 买入认沽对冲 %d 张 %s @%.4f（累计 %d 张，%s）"
                % (qty, pos["hedge_contract"], px, nq,
                   "实时Delta待更新" if covered is None else "覆盖约 %.1f 份 ETF" % covered))
        else:
            cq = min(qty, pos["hedge_qty"])
            if cq != qty or pos["hedge_contract"] != o["contract"]:
                _mark_order_unknown(oid, o, "对冲卖出成交与本地持仓不符")
                return
            gross = px * cq * mult - before_cost * cq / before_qty
            pnl = gross
            log("[成交] 解除对冲 %d 张 %s %.4f -> %.4f  毛盈亏 %+.2f"
                % (cq, pos.get("hedge_contract", ""),
                   pos["hedge_px"], px, pnl))
            pos["hedge_qty"] -= cq
            pos["hedge_done_qty"] = 0
            _ledger_apply("HEDGE", "SELL", pos["hedge_contract"], cq)
            if pos["hedge_qty"] <= 0:
                pos["hedge_qty"] = 0
                pos["hedge_px"] = 0.0
                pos["hedge_volume_multiple"] = 0
                pos["hedge_contract"] = ""
                pos["hedge_strike"] = 0.0

    if leg in OPTION_LEGS:
        cost = (before_cost + qty * px * mult if side == "BUY" else
                before_cost * (before_qty - qty) / before_qty)
        portfolio.set_premium(_engine_module, leg, cost)
    gross = pnl
    fee, fee_kind = trading_fees.book(_engine_module, o, m, qty, px)
    portfolio.record_cash_fill(_engine_module, oid, o, qty * px * mult, fee)
    pnl -= fee
    g.realized += pnl
    g.realized_by_leg[leg] += pnl
    if side == "SELL":
        g.trades.append({"ts": o["ts"], "day": g.cur_day, "dir": done_dir,
                         "leg": leg, "qty": qty, "entry": (pos["etf_px"] if leg == "ETF"
                                                          else before_cost / (before_qty * mult)),
                         "exit": px, "pnl": pnl, "action": o["action"]})
        key = "LONG" if done_dir > 0 else "SHORT"
        g.attr[key]["n"] += 1
        g.attr[key]["pnl"] += pnl

    deal_day = (m.get("ts") or "")[:8] or o.get("day") or g.cur_day
    if filled_before == 0:
        exposure.record_fill(_engine_module, o, deal_day)
    if track_deal:
        o.setdefault("deal_ids", set()).add(deal_id)
        if o.get("deferred_deals"):
            o["deferred_deals"].pop(str(deal_id), None)
            if not o["deferred_deals"]:
                del o["deferred_deals"]
    if plan_id:
        key = "etf_sold" if leg == "ETF" else "hedge_sold"
        plan[key] += qty

    o["filled"] = filled_before + qty
    _finish_order(o)
    if track_deal and m.get("amount") is not None:
        diffs = trading_fees.differences(o, m)
        if diffs:
            _fill_conflict(o, m, diffs)
    g.last_fill_ts = o["ts"]
    _audit("deal", oid=oid, side=side, leg=leg, contract=o.get("contract", ""),
           gross=gross, fee=fee, fee_kind=fee_kind,
           fill_ms=round((time.time()-o["enqueued_wall"])*1000, 2) if o.get("enqueued_wall") else None,
           qty=qty, px=px, pnl=pnl, deal_id=deal_id, filled=o["filled"],
           signal_id=o.get("signal_id"), action=o.get("action"), volume_multiple=mult)

    if (pos["qty"] <= 0 and pos["etf_qty"] <= 0 and pos["hedge_qty"] <= 0):
        g.pos = _flat_pos()
        g.pending_open = None
        g.pending_hedge = None

    _refresh_unrealized()
    mark_state_dirty()
    if g.rebalance:
        exposure.advance(_engine_module, time.time())
    portfolio.observe(_engine_module, time.time())


def action_is_tp(o):
    return o.get("action") == "TP_HALF"


# ============================================================
# 重启接管：状态持久化 + 券商对账
#
# 为什么必须有这两样：
#   1. bootstrap() 把 pos 重置为空仓。引擎一重启就"忘了"自己持仓，
#      14:55 不会止平，下一个决策时点还会再开一笔——仓位翻倍。
#   2. 更危险的是方向。重启前开的是空单，重启后本地 dir 归零，
#      若按多单去平，passorder 的 close_long 会把空单变成反向开多。
# 所以：本地状态落盘 -> 启动恢复 -> 用券商持仓做权威校正 -> 对账完成前禁止交易。
# ============================================================

# ============================================================
# 状态恢复 / 持久化（save_state / load_state / _parse_snapshot /
# _commit_snapshot）已拆分到 recovery.py，
# 在文件末尾绑定到运行中的引擎模块。
# ============================================================
def _flat_pos():
    return {"dir": 0,
            "locked_qty": None, "hedge_expiry": "",
            "etf_qty": 0, "etf_px": 0.0, "etf_day": "",   # 现货腿
            "qty": 0, "entry_px": 0.0, "volume_multiple": 0,  # 空头认沽腿
            "hedge_qty": 0, "hedge_px": 0.0, "hedge_volume_multiple": 0,  # 多头对冲腿
            "hedge_contract": "", "hedge_strike": 0.0, "overnight_exit": None,
            "odd_unhedged": 0, "hedge_done_qty": 0,
            "tp_done": False, "entry_ts": "", "entry_day": "",
            "contract": "", "strike": 0.0, "expiry": "",
            "delta": 0.0}


def _is_option_code(code):
    """QMT 期权编码是 8 位数字（如 10010774.SH）；ETF/指数是 6 位。"""
    head = str(code or "").split(".")[0]
    return len(head) == 8 and head.isdigit()


def _ledger_option_entry(leg):
    """账本中该期权腿的归属（每腿最多一个期权合约，账本为唯一权威）。

    账本按合约记账，同一合约可能被 OPT 与 HEDGE 两腿共用（如对冲腿买到
    与方向腿同一认沽），故每条目用 `legs` 保存分腿数量，据此还原各腿归属。
    """
    for contract, entry in g.ledger.get("positions", {}).items():
        if _is_option_code(contract) and entry.get("legs", {}).get(leg, 0) > 0:
            return {"code": contract, "qty": entry["legs"][leg]}
    return None


def _owned_option_qty(leg, contract):
    """策略名下某期权合约在该腿上的归属数量（账本口径，唯一权威）。"""
    entry = g.ledger.get("positions", {}).get(contract)
    return entry.get("legs", {}).get(leg, 0) if entry else 0


def _ledger_apply(leg, side, contract, qty):
    """成交回报确认后，把该腿合约的持仓变动写入策略持仓账本。

    账本是「按合约」的策略持仓权威记录：strategy_id 标明归属，positions
    记录各合约净持仓、分腿数量（legs）与更新时间，journal 留存开平仓流水。
    它只在本策略的成交回报里写，账户里其他策略/自有持仓不进账本，从而实现
    隔离；同一合约被多腿共用时按 `legs` 分腿累加，净持仓仍按合约汇总。
    """
    if not contract or qty <= 0:
        return
    positions = g.ledger["positions"]
    entry = positions.get(contract)
    before = entry["qty"] if entry else 0
    delta = qty if side == "BUY" else -qty
    after = before + delta
    now = time.time()
    if after > 0:
        if entry is None:
            entry = {"qty": 0, "leg": leg, "legs": {}, "updated_at": now}
        legs = dict(entry.get("legs", {}))
        leg_qty = legs.get(leg, 0) + delta
        if leg_qty > 0:
            legs[leg] = leg_qty
        else:
            legs.pop(leg, None)
        entry.update(qty=after, leg=leg, legs=legs, updated_at=now)
        positions[contract] = entry
    else:
        positions.pop(contract, None)
    g.ledger["journal"].append({
        "ts": now, "leg": leg, "contract": contract,
        "side": side, "delta": delta, "qty_after": max(after, 0),
    })
    if len(g.ledger["journal"]) > LEDGER_JOURNAL_MAX:
        del g.ledger["journal"][:len(g.ledger["journal"]) - LEDGER_JOURNAL_MAX]
    mark_state_dirty()


def _ledger_qty(contract):
    """策略名下某合约的净持仓数量（账本口径，未入账的视为 0）。"""
    entry = g.ledger.get("positions", {}).get(contract)
    return entry["qty"] if entry else 0


def _ledger_set(leg, contract, qty):
    """对账校正：把账本中该腿在 contract 上的数量设为 qty（非成交、不记流水）。

    只改这一条腿，其余腿保持不动；净持仓按各腿之和重算。qty 归零时移除该
    腿，若合约上再无任何腿则整体摘除。
    """
    if not contract or not leg:
        return
    positions = g.ledger["positions"]
    entry = positions.get(contract)
    legs = dict(entry.get("legs", {})) if entry else {}
    if legs.get(leg, 0) == max(qty, 0):
        return
    mark_state_dirty()
    if qty > 0:
        legs[leg] = qty
    else:
        legs.pop(leg, None)
    if legs:
        if entry is None:
            entry = {"qty": 0, "leg": leg, "legs": {}, "updated_at": time.time()}
        entry.update(qty=sum(legs.values()), leg=leg, legs=legs, updated_at=time.time())
        positions[contract] = entry
    else:
        positions.pop(contract, None)


def _fill_proven_qty(leg, code):
    """该腿某合约由留存成交证明的净数量（BUY 加、SELL 减）。

    方向腿（OPT）还要求开仓时点能对应留存买单，避免把更早的成交
    归到曾由名称推断的接管仓上。
    """
    fills = [o for o in local_orders().values()
             if o.get("profile") == "opt" and o.get("leg") == leg
             and o.get("contract") == code and o.get("deal_ids")
             and o.get("filled", 0) > 0 and o.get("side") in ("BUY", "SELL")]
    net = sum(o["filled"] if o["side"] == "BUY" else -o["filled"] for o in fills)
    if leg == "OPT" and net:
        if not g.pos.get("entry_ts") or not any(
                o["side"] == "BUY" and o.get("ts") == g.pos["entry_ts"]
                for o in fills):
            return 0
    return net


def _rebuild_ledger_from_pos():
    """账本缺失/损坏时从本地三腿持仓重建 positions（兜底）。

    ETF 腿以成交回报为唯一权威（直接取 pos）；期权腿只认领能由留存成交
    证明的数量，避免把旧快照中曾由名称推断的仓位误写入账本。同一合约被
    多腿共用时按腿累加，净持仓为各腿之和。
    """
    positions = {}
    p = g.pos
    now = time.time()

    def add(leg, code, quantity):
        if not code or quantity <= 0:
            return
        entry = positions.get(code)
        if entry is None:
            entry = {"qty": 0, "leg": leg, "legs": {}, "updated_at": now}
            positions[code] = entry
        entry["qty"] += quantity
        entry["legs"][leg] = entry["legs"].get(leg, 0) + quantity
        entry["leg"] = leg
        entry["updated_at"] = now

    if p["etf_qty"] > 0:
        add("ETF", settings()["etf_code"], p["etf_qty"])
    for leg, (code_key, qty_key, _) in OPTION_LEGS.items():
        code, quantity = p[code_key], p[qty_key]
        if quantity > 0 and _is_option_code(code):
            if _fill_proven_qty(leg, code) == quantity:
                add(leg, code, quantity)
    g.ledger["positions"] = positions


def _restore_ledger(saved):
    """恢复策略持仓账本；字段非法/缺失时从本地 pos 重建，保证与 pos 一致。"""
    if isinstance(saved, dict):
        positions, journal = saved.get("positions"), saved.get("journal")
        if isinstance(positions, dict) and isinstance(journal, list):
            clean, valid = {}, True
            for contract, entry in positions.items():
                if (not isinstance(contract, str) or not contract
                        or not isinstance(entry, dict)
                        or type(entry.get("qty")) is not int or entry["qty"] <= 0
                        or entry.get("leg") not in ("ETF", "OPT", "HEDGE")):
                    valid = False
                    break
                try:
                    updated_at = float(entry.get("updated_at", 0.0) or 0.0)
                except (TypeError, ValueError, OverflowError):
                    valid = False
                    break
                # 分腿数量：旧快照无 legs 字段时按单一 leg 推导。
                legs, norm = entry.get("legs"), {}
                if isinstance(legs, dict):
                    for l, lq in legs.items():
                        if (l not in ("ETF", "OPT", "HEDGE")
                                or type(lq) is not int or lq <= 0):
                            valid = False
                            break
                        norm[l] = lq
                    if valid and sum(norm.values()) != entry["qty"]:
                        valid = False
                    if not valid:
                        break
                else:
                    norm = {entry["leg"]: entry["qty"]}
                clean[contract] = {"qty": entry["qty"], "leg": entry["leg"],
                                   "legs": norm, "updated_at": updated_at}
            if valid:
                g.ledger = {"strategy_id": CFG["strategy_id"],
                            "positions": clean,
                            "journal": journal[-LEDGER_JOURNAL_MAX:]}
                return
    # 账本缺失或字段非法：从 pos 重建当前持仓（流水无法恢复，置空）。
    g.ledger["strategy_id"] = CFG["strategy_id"]
    g.ledger["journal"] = []
    _rebuild_ledger_from_pos()


def _ownership_blocks(leg, side, contract):
    if leg == "ETF":
        return bool(g.pos["hedge_qty"] and
                    _ownership_blocks("HEDGE", "SELL", g.pos["hedge_contract"]))
    if leg not in OPTION_LEGS:
        return False
    if any(contract_identity(row["code"]) == contract_identity(contract) for row in g.opt_unconfirmed):
        return True
    code_key, qty_key, _ = OPTION_LEGS[leg]
    code, qty = g.pos[code_key], g.pos[qty_key]
    if qty and (not code or _owned_option_qty(leg, code) != qty):
        return True
    return side == "BUY" and qty > 0 and code != contract


def _mark_sync(profile, *, commit=True):
    g.synced[profile] = True
    g.pos_synced = all(g.synced.get(x, False) for x in CFG["profiles"])
    if not g.pos_synced:
        return
    each_book(_sync_book)
    g._sync_warned = False
    if commit and save_state(force=True):
        _position_sync_committed()


def _sync_book():
    if (g.pos["qty"] <= 0 and g.pos["etf_qty"] <= 0
            and g.pos["hedge_qty"] <= 0):
        g.pos = _flat_pos()
        g.ledger["positions"].clear()
    # 接管来的仓如果没有建仓日（状态文件丢了），优先按"当日建的"处理，
    # 让它走正常的 T+1 节奏；连日期都拿不到时标成很久以前，逼它尽早清掉。
    if _has_legs() and not (g.pos.get("entry_day") or ""):
        g.pos["entry_day"] = g.cur_day or "00000000"
        log("[接管] 接管仓缺少建仓日，按 %s 处理（若不符请人工核对）"
            % g.pos["entry_day"])


def _position_sync_committed():
    each_book(_log_position_sync)
    each_book(_subscribe_held_options)


def _log_position_sync():
    log("[接管] %s 持仓核对完成，dir=%+d ETF %d 份 认沽 %d 张 对冲 %d 张"
        % (settings()["etf_code"], g.pos["dir"], g.pos["etf_qty"], g.pos["qty"], g.pos["hedge_qty"]))


def _reconcile_stk(items):
    each_book(_reconcile_stk_book, items)
    _mark_sync("stk")


def _reconcile_stk_book(items):
    """
    股票账户对账：只认 ETF 腿。

    注意这里绝不"认领"券商里的 ETF：账户里可能有你自己长期持有的仓位，
    认领了就会在平仓时把你的底仓卖掉。只做"本地说有，券商是否够"的校验。
    """
    etf_broker = 0
    for p in items:
        if p.get("code") == settings()["etf_code"]:
            etf_broker += int(p.get("volume", 0) or 0)

    if g.pos["etf_qty"] > 0:
        if etf_broker <= 0:
            log("[接管] 股票账户无 %s，本地 ETF %d 份清零"
                % (settings()["etf_code"], g.pos["etf_qty"]))
            g.pos["etf_qty"] = 0
            g.pos["locked_qty"] = 0
            g.pos["etf_px"] = 0.0
            mark_state_dirty()
            _ledger_set("ETF", settings()["etf_code"], 0)
        elif etf_broker < g.pos["etf_qty"]:
            log("[接管] ETF 数量不一致（本地 %d，券商 %d），以券商为准"
                % (g.pos["etf_qty"], etf_broker))
            g.pos["etf_qty"] = etf_broker
            g.pos["locked_qty"] = exposure.locked(g.pos, g.cur_day)
            mark_state_dirty()
            _ledger_set("ETF", settings()["etf_code"], etf_broker)
        else:
            extra = etf_broker - g.pos["etf_qty"]
            if extra > 0:
                log("[接管] ETF 腿一致 %d 份（账户共 %d 份，多出的 %d 份是自有持仓，不动）"
                    % (g.pos["etf_qty"], etf_broker, extra))
            else:
                log("[接管] ETF 腿一致 %d 份" % g.pos["etf_qty"])
    else:
        log("[接管] 股票账户：本策略无 ETF 持仓（账户 %d 份不认领）" % etf_broker)




def _option_position_totals(items):
    """按期权类型汇总权利仓，保留类型或数量存在疑问的记录。"""
    balances = {}
    unconfirmed = []
    for row in items:
        code, qty = row["code"], row["volume"]
        if qty == 0 or not _is_option_code(code):
            continue
        side = row.get("side_flag")
        if qty < 0 or type(side) is not int or side not in (0, 1, 2):
            unconfirmed.append(row)
        elif side == QMT_OPTION_RIGHT:
            identity = contract_identity(code)
            balances[identity] = balances.get(identity, 0) + qty
    return balances, unconfirmed


def _collect_option_balances(items):
    balances, unconfirmed = _option_position_totals(items)
    g.opt_pos = items
    g.opt_unconfirmed = unconfirmed
    return balances


def _option_downsize(leg, code_key, qty_key, price_key, target):
    """把某期权腿下调到 target（只减不增），并同步账本。"""
    qty = g.pos[qty_key]
    if target >= qty:
        return
    code = g.pos[code_key]
    log("[接管] %s %s 策略持仓 %d 张，下调为 %d 张" % (leg, code, qty, target))
    _audit("reconcile", leg=leg, contract=code, before=qty, after=target,
           reason="券商持仓只减不增校正")
    portfolio.set_premium(_engine_module, leg, portfolio.premium(_engine_module, leg) * target / qty)
    g.pos[qty_key] = target
    if leg == "HEDGE":
        g.pos["hedge_done_qty"] = 0
        g.pos["odd_unhedged"] = 0
    mark_state_dirty()
    _ledger_set(leg, code, target)
    if not target:
        g.pos[price_key] = 0.0
        g.pos[code_key] = ""
        g.pos[POSITION_MULTIPLIER[leg]] = 0
        if leg == "OPT" and g.pos["dir"] == -1:
            g.pos["dir"] = 1 if g.pos["etf_qty"] else 0


def _reconcile_opt(balances):
    each_book(_reconcile_opt_book, balances)
    _mark_sync("opt")


def _reconcile_opt_book(balances):
    """按券商期权持仓校正策略期权腿（只减不增，以合约净持仓为准）。

    只把策略持仓下调到券商可确认的数量，绝不向上认领券商里多出的持仓
    （那可能是账户里其他策略或自有持仓）。账本无归属的旧方向仓直接清零。
    同一合约被多腿共用时，净持仓若仍超过券商数量，优先回砍对冲腿（保护性、
    后建先撤），避免虚报持仓导致超卖。
    """
    for leg, (code_key, qty_key, price_key) in OPTION_LEGS.items():
        code, qty = g.pos[code_key], g.pos[qty_key]
        unowned_direction = leg == "OPT" and _ledger_option_entry("OPT") is None
        target = 0 if unowned_direction else min(qty, balances.get(contract_identity(code), 0))
        if target < qty:
            _option_downsize(leg, code_key, qty_key, price_key, target)

    # 共享合约总量校正：净持仓超出券商数量的，回砍对冲腿优先。
    owned = {}
    for leg, (code_key, qty_key, _) in OPTION_LEGS.items():
        code = contract_identity(g.pos[code_key])
        if g.pos[qty_key]:
            owned.setdefault(code, {})[leg] = g.pos[qty_key]
    for code, quantities in owned.items():
        excess = sum(quantities.values()) - balances.get(code, 0)
        for leg in ("HEDGE", "OPT"):
            if excess <= 0:
                break
            cut = min(quantities.get(leg, 0), excess)
            if cut > 0:
                code_key, qty_key, price_key = OPTION_LEGS[leg]
                _option_downsize(leg, code_key, qty_key, price_key,
                                 g.pos[qty_key] - cut)
                excess -= cut



def _warn_unconfirmed():
    return any(each_book(_warn_unconfirmed_book))


def _warn_unconfirmed_book():
    """提示涉及本策略的待确认持仓，调用方保留本地记录并等待有效快照。"""
    related = {contract_identity(code) for code in g.ledger.get("positions", {})}
    related.update(contract_identity(g.pos[key]) for key in ("contract", "hedge_contract"))
    blocked = False
    for row in g.opt_unconfirmed:
        code, volume = row["code"], row["volume"]
        if contract_identity(code) not in related:
            continue
        blocked = True
        side = row.get("side_flag")
        _audit("reconcile_unconfirmed", contract=code, volume=volume, side_flag=side,
               reason="券商期权持仓类型或数量无法确认，等待有效快照")
        message = "券商期权 %s 持仓类型或数量无法确认（量 %s），等待有效快照" % (code, volume)
        log("[接管] " + message)
        _alert("WARNING", "reconcile_unconfirmed_direction", message,
               contract=code, volume=volume, side_flag=side)
    return blocked


def _reconcile_report(stk, option_balances):
    return each_book(_reconcile_report_book, stk, option_balances)


def _reconcile_report_book(stk, option_balances):
    """对账完成后生成三方（账本/本地 pos/券商）diff 汇总，超阈值告警。

    只观测、不改变收敛行为（收敛仍是只减不增）。正常情况下对账后本地
    持仓应已收敛到 <= 券商，diff 为空；若仍有「本地超券商」的残留，说明
    收敛逻辑有漏洞，这里告警兜底，避免静默裸奔。
    """
    diffs = []
    broker_etf = sum(int(p.get("volume", 0) or 0) for p in stk
                     if p.get("code") == settings()["etf_code"])
    if g.pos["etf_qty"] > broker_etf:
        diffs.append("ETF 本地 %d > 券商 %d" % (g.pos["etf_qty"], broker_etf))
    for leg, (code_key, qty_key, _) in OPTION_LEGS.items():
        code, qty = g.pos[code_key], g.pos[qty_key]
        if qty and code and qty > option_balances.get(contract_identity(code), 0):
            diffs.append("%s %s 本地 %d > 券商 %d"
                         % (leg, code, qty, option_balances.get(code, 0)))
    if diffs:
        _audit("reconcile_diff", diffs=diffs,
               reason="对账后仍存在本地超券商持仓，需人工核对")
        _alert("WARNING", "reconcile_diff",
               "对账后仍存在本地超券商持仓：" + "；".join(diffs), diffs=diffs)


def _request_resync(reason):
    """成交回报对不上时主动重查持仓，把本地状态拉回来。"""
    _start_position_sync(recovery=g.recovery_positions)
    log("[接管] 触发持仓重同步：%s" % reason)


def _on_account(profile, m):
    """按账户保存资金回报，在当天权益首次齐全时锁定基准。"""
    if g.account_guard and not g.account_guard.online(profile, time.time()):
        return
    try:
        balance = float(m["balance"])
        available = float(m["available"])
        market_value = float(m.get("market_value", 0.0))
    except (KeyError, TypeError, ValueError, OverflowError):
        log("[资金] %s 回报字段无效" % profile)
        return
    if not math.isfinite(balance):
        log("[资金] %s 余额无效" % profile)
        return
    if not math.isfinite(available):
        log("[资金] %s 可用资金无效" % profile)
        return
    if not math.isfinite(market_value):
        market_value = 0.0
    now = time.time()
    received = m.get("source_at", now)
    if type(received) not in (float, int) or not 0 <= now - received <= 10:
        return
    previous = g.accts.get(profile, {})
    if (received <= previous.get("refresh_after", float("-inf"))
            or received < previous.get("received", 0)
            or received == previous.get("received") and previous.get("spent_since_snapshot")):
        return
    day = _market_day(received)
    account = {"balance": balance, "available": available, "mv": market_value,
               "received": received, "day": day, "broker_frozen": set()}
    portfolio.reconcile_cash(_engine_module, profile, account)
    g.accts[profile] = account
    # 策略金额模式下，日初基准由策略口径管理（_on_index_bar 换日锁定 /
    # _directional_open_block 惰性锁定），这里不锁账户权益，避免账户回报
    # 覆盖策略日初基准、导致熔断口径混乱（基准=账户总额 vs 当前=策略权益）。
    if float(settings().get("strategy_capital", 0.0) or 0.0) > 0:
        return
    if g.day_start_equity_day == day:
        return
    equity = _account_equity(day)
    if equity is not None and equity > 0:
        g.day_start_equity = equity
        g.day_start_equity_day = day
        log("[资金] %s 日初合计权益 %.2f" % (day, equity))
        mark_state_dirty()


def on_account_stk(m):
    _on_account("stk", m)


def on_account_opt(m):
    _on_account("opt", m)


def _guard_snapshot(kind, profile, m):
    guard = g.account_guard
    if not guard:
        return False
    if guard.receive(kind, profile, m):
        return True
    if not guard.online(profile, time.time()):
        return True
    return not guard.checking(time.time()) and bool(m.get("request_id"))


def on_position_stk(m):
    if _guard_snapshot("POSITION", "stk", m):
        return
    if g.monitor and g.monitor.receive("POSITION", "stk", m):
        return
    if _collect_missing_snapshot("positions", "stk", m):
        return
    m = _position_snapshot("stk", m)
    if m is None:
        return
    if _collect_position("stk", m):
        return
    g.broker_pos = m.get("items", [])
    g.broker_pos_at = time.time()
    if not g.synced.get("stk"):
        _reconcile_stk(g.broker_pos)
    else:
        _check_drift_stk()


def on_position_opt(m):
    if _guard_snapshot("POSITION", "opt", m):
        return
    if g.monitor and g.monitor.receive("POSITION", "opt", m):
        return
    if _collect_missing_snapshot("positions", "opt", m):
        return
    m = _position_snapshot("opt", m)
    if m is None:
        return
    if _collect_position("opt", m):
        return
    items = m.get("items")
    if not _valid_position_items(items):
        log("[接管] opt 持仓回报字段不完整")
        return
    synced = g.synced.get("opt", False)
    balances = _collect_option_balances(items)
    if _warn_unconfirmed():
        if g.gw and g.pos_synced:
            _request_resync("期权持仓类型或数量待确认")
        return
    if not synced:
        _reconcile_opt(balances)


def _position_snapshot(profile, message):
    if g.restarting_orders:
        return None
    request = g.position_request
    reply_id = message.get("request_id")
    if request is not None:
        if not request["id"] or reply_id != request["id"]:
            return None
    elif reply_id:
        return None
    batch = _assemble_snapshot(g.position_parts, profile, message)
    if g.account_guard and batch:
        if not _valid_position_items(batch.get("items")):
            g.account_guard.positions.pop(profile, None)
            return None
        g.account_guard.positions[profile] = time.time(), batch["items"]
        if not reply_id and not g.pos_synced:
            return None
    return batch


def _assemble_snapshot(parts, profile, message):
    snapshot = message.get("snapshot")
    if snapshot is None:
        return message
    part, total = message.get("part"), message.get("total")
    rows = message.get("items")
    if (type(part) is not int or type(total) is not int
            or not 0 <= part < total or not isinstance(rows, list)):
        return None
    if part == 0:
        parts[profile] = (snapshot, total, 0, [])
    batch = parts.get(profile)
    if batch is None or batch[:3] != (snapshot, total, part):
        parts.pop(profile, None)
        return None
    items = batch[3]
    items.extend(rows)
    if part + 1 < total:
        parts[profile] = (snapshot, total, part + 1, items)
        return None
    parts.pop(profile, None)
    return {"items": items, "request_id": message.get("request_id")}


def _start_position_sync(recovery=False):
    # 实盘重同步只接受与本地成交一致的持仓，不能让空查询改写本地账本。
    recovery = recovery or g.account_guard is not None
    g.pos_synced = False
    g.synced = dict.fromkeys(CFG["profiles"], False)
    if g.recovery_positions != recovery:
        g.recovery_positions = recovery
        mark_state_dirty()
    g.position_parts.clear()
    g.position_request = {"id": None, "snapshots": {}, "sent_at": None}
    _poll_position_sync(time.time())


def _poll_position_sync(now):
    if g.account_guard and not g.account_guard.checking(now):
        return
    request = g.position_request
    if not request or not g.gw or g.restarting_orders:
        return
    sent_at = request["sent_at"]
    if sent_at is not None and now - sent_at < CFG["order_query_sec"]:
        return
    last_query = g.last_position_query_at
    if last_query is not None and now - last_query < 2.0:
        return
    # 每轮使用新编号，避免将两轮缓存快照拼在一起。
    request_id = uuid.uuid4().hex
    request.update(id=None, snapshots={}, sent_at=now)
    g.position_parts.clear()
    g.last_position_query_at = now
    message = {"t": "QUERY", "what": "POSITION", "request_id": request_id}
    if g.ipc_recovery:
        message["ipc_recovery"] = True
    try:
        if g.gw.send(message, timeout=0.05):
            request["id"] = request_id
        else:
            log("[接管] 持仓查询未完整送达，等待重试")
    except Exception as exc:
        log("[接管] 持仓查询未送达：%s" % exc)


def _valid_position_items(items):
    return isinstance(items, list) and all(
        isinstance(row, dict) and isinstance(row.get("code"), str)
        and row["code"] and type(row.get("volume")) is int for row in items)


def _collect_position(profile, message):
    request = g.position_request
    if request is None:
        return False
    items = message.get("items")
    if not _valid_position_items(items):
        log("[接管] %s 持仓回报字段不完整，等待重试" % profile)
        return True
    snapshots = request["snapshots"]
    snapshots[profile] = items
    if any(p not in snapshots for p in CFG["profiles"]):
        return True
    stk, opt = snapshots.get("stk", []), snapshots.get("opt", [])
    option_balances = _collect_option_balances(opt)
    if _warn_unconfirmed():
        return True
    if g.recovery_positions and not _positions_match_recovery(stk, option_balances):
        log("[接管] 券商持仓尚未与已回放的成交一致，继续等待")
        return True
    ipc = g.ipc_recovery
    if ipc and (_check_rpt_gaps() or ipc["stage"] != "positions"
                or g.state_failed or not g.gw.alive()):
        return True

    g.broker_pos = stk
    g.broker_pos_at = time.time()
    if g.recovery_positions:
        g.recovery_positions = False
        g.recovery_order_ids.clear()
        for p in CFG["profiles"]:
            _mark_sync(p, commit=ipc is None)
    else:
        if "stk" in snapshots:
            _reconcile_stk(stk)
        if "opt" in snapshots:
            _reconcile_opt(option_balances)
    _reconcile_report(stk, option_balances)
    each_book(lambda: _audit("position_sync", ready=g.pos_synced, request_id=request["id"],
                             etf=g.pos["etf_qty"], put=g.pos["qty"], hedge=g.pos["hedge_qty"]))
    g.position_request = None
    g.startup_reconciling = False
    if ipc:
        g.ipc_recovery = None
        if save_state(force=True):
            g.ipc_recovery = ipc
            if _check_rpt_gaps():
                return True
            g.ipc_recovery = None
            _position_sync_committed()
            log("[链路] 交易回报重放及持仓核对完成")
        else:
            g.ipc_recovery = ipc
            g.pos_synced = False
            mark_state_dirty()
    return True


def _positions_match_recovery(stk, option_balances):
    return all(each_book(_positions_match_recovery_book, stk, option_balances))


def _positions_match_recovery_book(stk, option_balances):
    pos = g.pos
    stock_qty = sum(int(row.get("volume", 0)) for row in stk
                    if row.get("code") == settings()["etf_code"])
    if stock_qty < pos["etf_qty"]:
        return False
    expected = {contract_identity(g.orders[oid]["contract"]): 0 for oid in g.recovery_order_ids
                if oid in local_orders() and g.orders[oid]["profile"] == "opt"}
    for key, qty in (("contract", "qty"), ("hedge_contract", "hedge_qty")):
        if pos[qty]:
            code = contract_identity(pos[key])
            expected[code] = expected.get(code, 0) + pos[qty]
    if any(contract_identity(row["code"]) in expected for row in g.opt_unconfirmed):
        return False
    return all(option_balances.get(code, 0) == qty for code, qty in expected.items())


def _check_drift_stk():
    return each_book(_check_drift_stk_book)


def _check_drift_stk_book():
    if g.pos["etf_qty"] <= 0:
        g._drift_etf = 0
        return
    has = any(p.get("code") == settings()["etf_code"]
              and int(p.get("volume", 0) or 0) > 0 for p in g.broker_pos)
    if has:
        g._drift_etf = 0
        return
    g._drift_etf = getattr(g, "_drift_etf", 0) + 1
    if g._drift_etf == 3:
        log("[警告] 股票账户连续 3 次无 %s，但本地仍有 %d 份，请人工核对"
            % (settings()["etf_code"], g.pos["etf_qty"]))
        _alert("WARNING", "etf_drift",
               "股票账户连续 3 次无 %s，但本地仍有 %d 份"
               % (settings()["etf_code"], g.pos["etf_qty"]),
               etf_code=settings()["etf_code"], local_qty=g.pos["etf_qty"])


def on_ready(profile, m):
    if g.account_guard:
        guard = g.account_guard
        guard.states[profile] = "unknown"
        guard.samples.pop(profile, None)
        if guard.phase != "等待账户":
            guard.restrict(profile, "适配器重启")
        return
    log("%s 交易适配器就绪" % profile)
    count = g.ready_n.get(profile, 0) + 1
    g.ready_n[profile] = count
    g.gw.send({"t": "QUERY", "what": "ACCOUNT", "profile": profile}, timeout=0.05)
    if count > 1:
        if g.ipc_recovery:
            _start_ipc_recovery({profile})
        else:
            _start_open_order_scan()
    elif not g.restarting_orders and g.position_request is None:
        _start_position_sync()


def _start_open_order_scan():
    # 盘中核对遇到未结委托时转入接管，不能遗失原先正在核对的未知单。
    for oid in g.live_missing:
        order = g.orders.get(oid)
        if order and order["status"] == "UNKNOWN" and order.get("recovering"):
            order["restored"] = True
            g.recovery_order_ids.add(oid)
            g.restarting_orders = True
            mark_state_dirty()
    g.startup_reconciling = True
    g.pos_synced = False
    g.open_order_request = {"recovering": g.restarting_orders, "sent_at": None}
    if not g.restarting_orders:
        g.restarting_orders = True
        mark_state_dirty()
    _reset_missing_order_round()
    _poll_open_order_scan(time.time())


def _poll_open_order_scan(now):
    if g.account_guard and not g.account_guard.checking(now):
        return
    request = g.open_order_request
    if request is None:
        return
    sent_at = request["sent_at"]
    if sent_at is not None and now - sent_at < CFG["order_query_sec"]:
        return
    request.update(id=uuid.uuid4().hex, snapshots={}, sent_at=now)
    g.open_order_parts.clear()
    message = {"t": "QUERY", "what": "OPEN_ORDERS", "request_id": request["id"]}
    if g.ipc_recovery:
        message["ipc_recovery"] = True
    try:
        g.gw.send(message, timeout=0.05)
    except Exception as exc:
        log("[接管] 未结委托查询未送达：%s" % exc)


def _remember_untracked_order(profile, row, *, ambiguous=False):
    oid = row["oid"]
    order = g.legacy_orders.setdefault(oid, {
        "day": row.get("day") or "", "qty": row.get("broker_qty"),
    })
    before = order.copy()
    identity = order.setdefault("identity", {})
    if "identity" in before:
        before["identity"] = dict(identity)
    if ambiguous:
        order["ambiguous"] = True
    for key, value in (("profile", profile), ("broker_id", row.get("broker_id") or ""),
                       ("code", row.get("code") or "")):
        existing = identity.get(key)
        if existing and value and existing != value:
            order["ambiguous"] = True
        elif not existing:
            identity[key] = value
    if (row.get("filled") or 0) > 0:
        order["has_fills"] = True
    log("[接管] %s 券商委托 %s 缺少可核对的本地记录，等待核对" % (profile, oid))
    return order != before


def on_open_orders(message, profile):
    if _guard_snapshot("OPEN_ORDERS", profile, message):
        return
    if g.monitor and g.monitor.receive("OPEN_ORDERS", profile, message):
        return
    if _collect_missing_snapshot("open", profile, message):
        return
    request = g.open_order_request
    if request is None or message.get("request_id") != request["id"]:
        return
    if message.get("error"):
        log("[接管] %s 未结委托查询失败：%s" % (profile, message["error"]))
        return
    snapshot = _assemble_snapshot(g.open_order_parts, profile, message)
    if snapshot is None:
        return
    request["snapshots"][profile] = snapshot["items"]
    if any(p not in request["snapshots"] for p in CFG["profiles"]):
        return

    requires_recovery = request["recovering"] or bool(g.legacy_orders)
    new_evidence = False
    unresolved_legacy = set()
    for account, rows in request["snapshots"].items():
        for row in rows:
            oid = row["oid"]
            o = g.orders.get(oid)
            if row.get("legacy_tag") is True and o is None and oid not in g.legacy_orders:
                unresolved_legacy.add((account, oid))
                continue
            if o is None:
                new_evidence |= _remember_untracked_order(account, row)
            elif (o["profile"] != account
                  or contract_identity(row.get("code")) not in (None, "", contract_identity(o["contract"]))
                  or row.get("broker_qty") not in (None, o["qty"])
                  or (o.get("broker_id") and row.get("broker_id")
                      and o["broker_id"] != row["broker_id"])):
                new_evidence |= _remember_untracked_order(account, row, ambiguous=True)
            else:
                # 即使本地已记为终态，券商列表仍有原单时也必须重新核对。
                if o["status"] in ORDER_TERMINAL:
                    o["status"] = "UNKNOWN"
                    new_evidence = True
                if not (o.get("recovering") and o.get("restored") and o.get("broker_seen")
                        and oid in g.recovery_order_ids):
                    o.update(recovering=True, restored=True, broker_seen=True)
                    g.recovery_order_ids.add(oid)
                    mark_state_dirty()
                if (g.ipc_recovery and account in g.ipc_recovery["profiles"]
                        and oid not in g.ipc_recovery["orders"]):
                    g.ipc_recovery["orders"].add(oid)
                    mark_state_dirty()
            requires_recovery = True
    if new_evidence:
        # 原快照不含可重放的在途委托，先提交新发现的证据。
        save_state(force=True)
    if unresolved_legacy:
        if unresolved_legacy != request.get("unresolved_legacy"):
            log("[接管] %d 笔未结旧委托仅匹配短标签、无法确认归属，暂停新报单并继续扫描"
                % len(unresolved_legacy))
        request["unresolved_legacy"] = unresolved_legacy
        return
    g.open_order_request = None
    if g.ipc_recovery:
        g.ipc_recovery["scanned"] = True
    if not (requires_recovery or g.ipc_recovery):
        g.restarting_orders = False
        mark_state_dirty()
        _start_position_sync()


def _reset_missing_order_round():
    g.missing_order_round = None
    g.missing_order_passes = 0
    g.missing_order_oids = frozenset()


def _missing_order_candidates(now):
    pending = {oid: o for oid, o in g.orders.items() if o["status"] not in ORDER_TERMINAL}
    if not pending or g.legacy_orders:
        return frozenset()
    for oid, order in pending.items():
        restored = g.restarting_orders and oid in g.recovery_order_ids and order.get("restored")
        live = (not g.restarting_orders and not g.ipc_recovery and g.pos_synced and not g.position_request
                and not order.get("restored") and order.get("recovering")
                and order["status"] == "UNKNOWN" and oid in g.live_missing
                and order.get("day") == _market_day(now))
        if (not (restored or live)
                or order["profile"] not in CFG["profiles"] or not order.get("contract")
                or (order["profile"] == "stk" and order["contract"] != order.get("instrument", settings()["etf_code"]))
                or (order["profile"] == "opt" and not _is_option_code(order["contract"]))
                or not order.get("day") or order.get("broker_seen") or order.get("broker_id")
                or order.get("broker_terminal") or "reported_filled" in order
                or order["filled"] or order.get("deal_ids") or order.get("fill_fees")
                or order.get("deferred_deals") or order.get("cancel_accepted")
                or now < max(order["sent_wall"] + max(60.0, CFG["order_timeout"]),
                             order.get("expires_at", 0))):
            return frozenset()
    return frozenset(pending)


def _poll_missing_order_recovery(now):
    if g.account_guard and not g.account_guard.checking(now):
        _reset_missing_order_round()
        return
    if ((not g.restarting_orders and not g.live_missing)
            or g.open_order_request is not None or g.state_failed
            or not g.gw.alive()):
        _reset_missing_order_round()
        return
    oids = _missing_order_candidates(now)
    if oids != g.missing_order_oids:
        _reset_missing_order_round()
        g.missing_order_oids = oids
    if not oids or now < g.missing_order_retry_at:
        return
    if g.missing_order_round:
        # 上一轮至少有一条回报超时。连续通过次数重新计算。
        g.missing_order_passes = 0
    round_id = uuid.uuid4().hex
    g.missing_order_round = {"id": round_id, "oids": oids, "lookups": set(),
                             "positions": {}, "open": {}, "parts": {"positions": {}, "open": {}}}
    g.missing_order_retry_at = now + max(5.0, CFG["order_query_sec"])
    requests = [{"t": "QUERY", "what": what, "request_id": round_id, "ipc_recovery": True}
                for what in ("OPEN_ORDERS", "POSITION")]
    for oid in sorted(oids):
        o = g.orders[oid]
        requests.append({"t": "QUERY", "what": "ORDER", "verify_missing": True,
                         "request_id": round_id, "oid": oid, "profile": o["profile"],
                         "code": o["contract"], "day": o["day"]})
    try:
        if all(g.gw.send(msg, timeout=0.05) for msg in requests):
            return
    except Exception as exc:
        log("[接管] 失踪委托核对查询发送异常：%s" % exc)
    _reset_missing_order_round()


def _collect_missing_snapshot(kind, profile, message):
    request = g.missing_order_round
    if request is None or message.get("request_id") != request["id"]:
        return False
    if message.get("error"):
        _reset_missing_order_round()
        return True
    snapshot = _assemble_snapshot(request["parts"][kind], profile, message)
    if snapshot is None:
        return True
    items = snapshot.get("items")
    if kind == "open":
        if not isinstance(items, list) or items:
            _reset_missing_order_round()
            if isinstance(items, list) and items:
                # 首次扫描命中的证据不能因复扫时该委托已终结而丢失。
                for row in items:
                    oid = row.get("oid") if isinstance(row, dict) else None
                    if oid in request["oids"] and g.orders[oid]["profile"] == profile:
                        order = g.orders[oid]
                        _record_broker_evidence(oid, order)
                        order.update(recovering=True, restored=True)
                        g.recovery_order_ids.add(oid)
                        g.restarting_orders = True
                        mark_state_dirty()
                _start_open_order_scan()
            return True
    elif not _valid_position_items(items):
        _reset_missing_order_round()
        return True
    request[kind][profile] = items
    _finish_missing_order_round(request)
    return True


def on_order_lookup(message, profile):
    request = g.missing_order_round
    oid = message.get("oid")
    if (request is None or message.get("request_id") != request["id"]
            or oid not in request["oids"] or g.orders[oid]["profile"] != profile):
        return
    if message.get("absent") is not True or message.get("error") or message.get("found"):
        _reset_missing_order_round()
        if message.get("found") is True:
            _record_broker_evidence(oid, g.orders[oid])
        _query_notice(oid, "发现券商记录，等待回报" if message.get("found") is True
                      else "委托与成交明细核对不完整，保留限制")
        return
    request["lookups"].add(oid)
    _finish_missing_order_round(request)


def _missing_positions_match(positions, oids):
    if not {"stk", "opt"}.issubset(positions):
        return False
    return all(each_book(_missing_positions_match_book, positions, oids))


def _missing_positions_match_book(positions, oids):
    oids = set(oids).intersection(local_orders())
    pos = g.pos
    stock, option = positions["stk"], positions["opt"]
    if not g.restarting_orders or any(g.orders[oid]["profile"] == "stk" for oid in oids):
        amounts = [row["volume"] for row in stock if row["code"] == settings()["etf_code"]]
        if any(qty < 0 for qty in amounts) or sum(amounts) != pos["etf_qty"]:
            return False
        if not g.restarting_orders and _ledger_qty(settings()["etf_code"]) != pos["etf_qty"]:
            return False
    expected = {contract_identity(g.orders[oid]["contract"]): 0 for oid in oids
                if g.orders[oid]["profile"] == "opt"}
    for leg, (code_key, qty_key, _) in OPTION_LEGS.items():
        code, qty = pos[code_key], pos[qty_key]
        owned = _ledger_option_entry(leg)
        identity = contract_identity(code)
        if not g.restarting_orders and (owned or qty):
            if not owned or not identity or owned["qty"] != qty or contract_identity(owned["code"]) != identity:
                return False
            expected.setdefault(identity, 0)
        if owned and contract_identity(owned["code"]) in expected and (code != owned["code"] or qty != owned["qty"]):
            return False
        if identity in expected:
            if _owned_option_qty(leg, code) != qty:
                return False
            expected[identity] += qty
    actual, unconfirmed = _option_position_totals(option)
    if any(not g.restarting_orders or contract_identity(row["code"]) in expected for row in unconfirmed):
        return False
    return all(actual.get(code, 0) == qty for code, qty in expected.items())


def _finish_missing_order_round(request):
    if g.account_guard and not g.account_guard.checking(time.time()):
        _reset_missing_order_round()
        return
    if (request["lookups"] != request["oids"]
            or any(profile not in request[kind] for profile in CFG["profiles"]
                   for kind in ("open", "positions"))):
        return
    now = time.time()
    if (now > g.missing_order_retry_at or g.state_failed
            or not g.gw.alive() or request["oids"] != _missing_order_candidates(now)
            or not _missing_positions_match(request["positions"], request["oids"])):
        for oid in request["oids"]:
            _query_notice(oid, "同轮持仓或通道核对未通过，保留限制")
        _reset_missing_order_round()
        return
    g.missing_order_round = None
    g.missing_order_passes += 1
    if g.missing_order_passes < 3:
        return

    orders = [g.orders[oid] for oid in request["oids"]]
    previous = [order["status"] for order in orders]
    for order in orders:
        order.update(status="REJECTED", auto_resolved_at=now,
                     auto_resolution_reason="missing_after_three_checks")
    if save_state(force=True):
        for oid in request["oids"]:
            g.live_missing.discard(oid)
            g.query_notices.pop(oid, None)
            order = g.orders[oid]
            if order["side"] == "BUY":
                g.accts[order["profile"]]["refresh_after"] = now
            _audit("missing_order_resolved", oid=oid, rounds=3,
                   mode="restart" if g.restarting_orders else "intraday")
        log("[接管] 三轮核对未发现委托或成交，已自动解除 %s"
            % ", ".join(sorted(request["oids"])))
    else:
        for order, status in zip(orders, previous):
            order["status"] = status
            order.pop("auto_resolved_at")
            order.pop("auto_resolution_reason")
        mark_state_dirty()
    _reset_missing_order_round()


def _poll_orders(now):
    if not g.gw:
        return
    _poll_open_order_scan(now)
    for oid, order in list(g.orders.items()):
        if order["status"] in ORDER_TERMINAL or oid in g.legacy_orders:
            continue
        if order.get("deferred_deals"):
            _sub(order["contract"])
        if g.ipc_recovery and oid in g.ipc_recovery["orders"]:
            continue
        if not order.get("recovering") and now - order["sent_wall"] >= CFG["order_timeout"]:
            if not order.get("broker_terminal"):
                order["status"] = "UNKNOWN"
            order["recovering"] = True
            log("[委托] %s 超时，查询委托并保留报单限制" % oid)
            mark_state_dirty()
        if order.get("recovering") and _order_query_due(order, now):
            _send_order_command("QUERY", oid, order, order["profile"])
    for oid, order in list(g.legacy_orders.items()):
        if _order_query_due(order, now):
            for profile in CFG["profiles"]:
                _send_order_command("QUERY", oid, order, profile, ipc_recovery=bool(g.ipc_recovery))
    _poll_missing_order_recovery(now)
    if g.ipc_recovery:
        _poll_ipc_recovery(now)
        return
    if (g.restarting_orders and g.open_order_request is None
            and not g.legacy_orders and not g.state_failed
            and not any(o["status"] not in ORDER_TERMINAL for o in g.orders.values())):
        g.restarting_orders = False
        mark_state_dirty()
        _start_position_sync(recovery=True)


def _new_ipc_recovery(profiles, orders):
    return {"profiles": set(profiles), "orders": set(orders), "stage": "orders",
            "attempts": {}, "verified": set(), "scanned": False}


def _start_ipc_recovery(profiles, *, account_sync=False):
    previous = g.ipc_recovery
    profiles = profiles | previous["profiles"] if previous else profiles
    orders = set(previous["orders"]) if previous else set()
    orders.update(oid for oid, order in g.orders.items()
                  if order["profile"] in profiles and order["status"] not in ORDER_TERMINAL)
    g.ipc_recovery = _new_ipc_recovery(profiles, orders)
    for oid in orders:
        order = g.orders.get(oid)
        if order and order["status"] not in ORDER_TERMINAL:
            order.update(recovering=True, restored=True)
    g.recovery_order_ids.update(orders)
    g.recovery_positions = False
    g.position_request = None
    _start_open_order_scan()
    save_state(force=True)
    if account_sync:
        return
    _alert("CRITICAL", "ipc_recovery", "交易回报出现缺口，暂停策略新报单并重放委托成交",
           profiles=sorted(profiles), orders=len(orders))


def _check_rpt_gaps():
    """按账户采样回报 ring，行情写入失败不会触发交易回报接管。"""
    if not isinstance(g.gw, Router):
        return False
    gaps = set()
    for profile, gateway in g.gw.gws.items():
        if not isinstance(gateway, Gateway) or gateway.rpt is None:
            continue
        try:
            stats = gateway.rpt.stats()
        except (OSError, TypeError, ValueError, struct.error):
            continue
        counters = stats["dropped"], stats["bad_slots"]
        if counters != g.rpt_counters.get(profile, (0, 0)):
            gaps.add(profile)
        g.rpt_counters[profile] = counters
    if gaps:
        _start_ipc_recovery(gaps)
    return bool(gaps)


def _ipc_replay_attempt(message, profile):
    ipc = g.ipc_recovery
    replay_id = message.get("replay_id")
    if not replay_id or not ipc or ipc["stage"] != "orders":
        return None
    oid = message.get("oid")
    attempt = ipc["attempts"].get(oid)
    order = g.orders.get(oid)
    if attempt and attempt["id"] == replay_id and order and order["profile"] == profile:
        return attempt
    return None


def on_order_replay_done(message, profile):
    attempt = _ipc_replay_attempt(message, profile)
    if not attempt or "terminal" not in attempt:
        return
    oid = message["oid"]
    order = g.orders[oid]
    if (attempt["terminal"] == (order["status"], order["filled"])
            and not order.get("deferred_deals")):
        g.ipc_recovery["verified"].add(oid)


def _poll_ipc_recovery(now):
    if g.account_guard and not g.account_guard.checking(now):
        return
    ipc = g.ipc_recovery
    if not ipc["profiles"] <= set(CFG["profiles"]):
        return
    if ipc["stage"] == "positions":
        if g.restarting_orders:
            _start_ipc_recovery(set())
        elif g.position_request is None:
            _start_position_sync(recovery=True)
        return
    if not ipc["scanned"]:
        if g.open_order_request is None:
            _start_open_order_scan()
        return
    if g.open_order_request is not None:
        return

    pending = []
    for oid in ipc["orders"]:
        order = g.orders.get(oid)
        if order is None:
            continue
        if order["status"] == "REJECTED" and (
                order.get("not_sent") or (order.get("auto_resolution_reason") == "missing_after_three_checks"
                                         and not order.get("auto_resolution_reopened"))):
            ipc["verified"].add(oid)
        if oid in ipc["verified"]:
            if order["status"] in ORDER_TERMINAL and not order.get("deferred_deals"):
                continue
            ipc["verified"].discard(oid)
        previous = ipc["attempts"].get(oid, {}).get("sent_at", float("-inf"))
        if now - previous >= CFG["order_query_sec"]:
            pending.append((previous, oid, order))
    for _, oid, order in sorted(pending)[:4]:
        replay_id = uuid.uuid4().hex
        ipc["attempts"][oid] = {"id": replay_id, "sent_at": now}
        _send_order_command("QUERY", oid, order, order["profile"], ipc_recovery=True, replay_id=replay_id)

    if (ipc["orders"] <= ipc["verified"] and not g.state_failed and not g.legacy_orders
            and all(order["status"] in ORDER_TERMINAL for order in g.orders.values())
            and not _check_rpt_gaps()):
        g.restarting_orders = False
        mark_state_dirty()
        ipc["stage"] = "positions"
        _start_position_sync(recovery=True)


def _order_query_due(order, now):
    last = order.get("query_wall")
    if last is not None and now - last < CFG["order_query_sec"]:
        return False
    order["query_wall"] = now
    return True


def _market_session(stamp):
    minute = stamp.hour * 60 + stamp.minute
    if 570 <= minute < 690:
        return "am"
    if 780 <= minute < 900:
        return "pm"
    return ""


def _fresh_bar(ts, now):
    if not isinstance(ts, str) or len(ts) != 12:
        return False
    try:
        stamp = datetime.datetime.strptime(ts, "%Y%m%d%H%M").replace(tzinfo=MARKET_TZ)
    except ValueError:
        return False
    return (stamp.date() == now.date() and _market_session(stamp) == _market_session(now) != ""
            and 0 <= (now - stamp).total_seconds() <= CFG["retry_quote_sec"])


def _quote_stale(code, now):
    """判断某标的的最新报价是否已超过 quote_stale_sec 秒未更新（行情断流检测）。

    与 _fresh_bar 不同：这里用更长阈值（默认 180s），用于区分「行情断流」
    与「网关离线」——网关离线靠 peer_alive 判断，行情断流靠报价停滞判断。
    """
    source_at = g.quote_source_at.get(code)
    if source_at is not None:
        return not 0 <= now - source_at <= float(CFG.get("quote_stale_sec", 180))
    ts = g.last_quote_ts.get(code, "")
    if not ts:
        return True
    try:
        stamp = datetime.datetime.strptime(ts, "%Y%m%d%H%M").replace(tzinfo=MARKET_TZ)
    except ValueError:
        return True
    return (now - stamp.timestamp()) > float(CFG.get("quote_stale_sec", 180))


def _retry_trigger_valid(order, now, ctx, price):
    trigger = order["trigger"]
    pos = g.pos
    if trigger == "tail":
        return _has_legs() and ctx["hhmm"] >= CFG["flat_time"]
    if not ctx.get("features_ready", True):
        return False
    close = ctx["close"]
    if trigger == "breakout":
        if (now.timestamp() - order["signal_wall"] > CFG["open_retry_sec"]
                or ctx["hhmm"] >= CFG["flat_time"]):
            return False
        if order["leg"] == "ETF":
            return not pos["qty"] and not pos["hedge_qty"] and close > ctx["upper"]
        return (CFG["allow_short"] and not pos["etf_qty"] and not pos["hedge_qty"]
                and (not pos["qty"] or pos["contract"] == order["contract"])
                and close < ctx["lower"] * (1.0 - CFG["short_buffer_rate"]))
    if trigger == "line":
        return ((pos["dir"] > 0 and close < min(ctx["exit_up"], ctx["vwap"]))
                or (pos["dir"] < 0 and close > max(ctx["exit_dn"], ctx["vwap"])))
    if trigger == "tp":
        if pos["etf_qty"]:
            cost, mark = pos["etf_px"], _etf_px()
        else:
            cost, mark = portfolio.unit_cost(_engine_module, "OPT"), price
        return cost > 0 and mark / cost - 1.0 >= ctx["stop_rate"]
    return False


def _retry_qty(order, limit, etf_price, equity, now, delta):
    pos = g.pos
    leg, side, code = order["leg"], order["side"], order["contract"]
    remaining = order["qty"] - order["filled"]
    if side == "SELL":
        if leg == "ETF":
            if now - g.broker_pos_at > 10.0:
                return 0
            return min(remaining, pos["etf_qty"], max(0, _etf_can_use() or 0))
        if leg == "OPT":
            return min(remaining, pos["qty"]) if code == pos["contract"] else 0
        return 0

    if limit <= 0:
        return 0
    qty = remaining
    if leg == "ETF":
        qty = min(qty, int(equity * CFG["target_notional"] / limit) - pos["etf_qty"])
        return _etf_lot(qty)
    multiple = _quote_multiplier(code)
    if etf_price <= 0 or not multiple:
        return 0
    if leg == "HEDGE":
        if (not pos["etf_qty"] or now - g.broker_pos_at > 10.0
                or (pos["hedge_qty"] and pos["hedge_contract"] != code)):
            return 0
        # HEDGE 只在"当日买入 ETF 卖不掉"时买入，对应份额 T+1 全部不可卖，
        # 可卖数为 0。不能读券商 can_use：混有自有底仓时会误判"可卖"而少补对冲。
        can_sell = 0
        covered = _planned_coverage()
        if covered is None:
            return 0
        uncovered = max(0, pos["etf_qty"] - can_sell - covered)
        return min(qty, _put_lots(uncovered, delta, multiple))
    unit_notional = abs(delta) * multiple * etf_price
    if unit_notional <= 0:
        return 0
    qty = min(qty, int(equity * min(CFG["target_notional"], CFG["max_notional_x"])
                       / unit_notional) - pos["qty"])
    return qty


def _retry_canceled_order(now):
    if (not g.pos_synced or g.state_failed
            or any(o["status"] not in ORDER_TERMINAL for o in local_orders().values())):
        return
    for oid, o in list(local_orders().items()):
        if not _can_retry(o):
            continue
        if g.account_guard and o["trigger"] == "breakout":
            if not g.account_guard.ready(now):
                continue
            if o.get("account_recheck"):
                levels = g.account_guard.thresholds.get(o.get("signal_id"))
                reason = exposure.recheck(_engine_module, levels, 1 if o["leg"] == "ETF" else -1, now)
                if reason:
                    o["retry_used"] = True
                    _audit("account_signal_rejected", oid=oid, reason=reason)
                    mark_state_dirty()
                    continue
        wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
        original = datetime.datetime.fromtimestamp(o["signal_wall"], MARKET_TZ)
        ctx = g.ctx or {}
        code = o["contract"]
        price = (_option_close_px(code, now) if o["side"] == "SELL" and o["leg"] == "OPT"
                 else g.last_px.get(code, 0.0))
        etf_price = _etf_px() if o["leg"] == "ETF" else _option_etf_px(now)
        equity = _equity()
        same_session = (_market_session(wall)
                        and _market_session(wall) == _market_session(original)
                        and original.date() == wall.date() and o["day"] == g.cur_day)
        eligible = same_session and _order_expires_at(now, o["trigger"], o["signal_wall"]) > now
        if eligible:
            if o["trigger"] in ("breakout", "tp") and not _minute_pair_ready():
                continue
            pricing = _order_price(o["leg"], o["side"], code, price, True, now)
            if (not pricing or not _quoted_px(code, now)
                    or (o["side"] == "BUY" and o["leg"] != "ETF"
                        and not etf_price)):
                continue
            eligible = (equity > 0 and _fresh_bar(ctx.get("ts"), wall)
                        and _retry_trigger_valid(o, wall, ctx, price))
        delta = o.get("delta", 0.0)
        if eligible and o["leg"] in OPTION_LEGS and o["side"] == "BUY":
            delta = _quoted_delta(code, now)
            if delta is None:
                _sub(code)
                continue
        o["retry_used"] = True
        mark_state_dirty()
        if eligible:
            qty = _retry_qty(o, pricing["limit_px"], etf_price, equity, now, delta)
            if qty > 0:
                new_oid = on_intent({
                    "action": o["action"], "side": o["side"], "leg": o["leg"], "qty": qty,
                    "contract": code, "px": price, "strike": o["strike"], "expiry": o["expiry"],
                    "delta": delta, "ref_px": etf_price, "equity": equity, "parent_oid": oid,
                    "priced_limit": pricing["limit_px"],
                    "trigger": o["trigger"], "signal_wall": o["signal_wall"],
                    "overnight_exit_id": o.get("overnight_exit_id"),
                    "reason": "原单 %s 撤余补单" % oid,
                })
                if new_oid:
                    return
                if not _has_uncertain_order():
                    o["retry_used"] = False
                return
        log("[委托] %s 剩余数量未补单，交回后续策略信号" % oid)
        if g.state_failed:
            return


def _fmt_duration(sec):
    sec = max(0, int(sec))
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    return "%02d:%02d:%02d" % (h, m, s)


def _performance_parts(now, *, panel=False):
    total = {leg: realized + g.unrealized_by_leg[leg]
             for leg, realized in g.realized_by_leg.items()}
    prior = g.realized - sum(g.realized_by_leg.values())
    fee_format = "实收 %.2f  估算 %.2f" if panel else "费用实收%.2f 估算%.2f"
    fees = fee_format % (g.fees["actual"], g.fees["estimated"])
    if g.fees["legacy"]:
        fees += "（历史费用未完全核实）"
    if abs(prior) >= 0.005:
        fees += " 历史未归属%+.2f" % prior
    p = g.pos
    hedge = ""
    if p["hedge_qty"]:
        delta = _quoted_delta(p["hedge_contract"], now)
        multiple = _held_multiplier("HEDGE")
        if delta is None or not multiple:
            hedge = "对冲实时敞口待更新"
        else:
            net = p["etf_qty"] + delta * multiple * p["hedge_qty"]
            hedge_format = "Delta %+.5f  净敞口 %+.1f 份" if panel else "对冲Delta %.5f ETF与对冲净敞口%+.1f份"
            hedge = hedge_format % (delta, net)
    return total, fees, hedge


def _performance_text(now):
    total, fees, hedge = _performance_parts(now)
    text = ("ETF%+.2f 认沽%+.2f(方向%+.2f 对冲%+.2f) 组合%+.2f"
            % (total["ETF"], total["OPT"] + total["HEDGE"], total["OPT"], total["HEDGE"],
               g.realized + g.unrealized))
    return text + " " + fees + (" | " + hedge if hedge else "")


def _heartbeat_amount(value):
    return "待核" if value is None else f"{value:,.2f}"


def _chain_status(now):
    """分别返回候选合约和行情，不触发查询或交易。"""
    px = _option_etf_px(now)
    if not px:
        return "等待 ETF 实时报价", ""
    code = (CFG.get("opt_contract_override") or {}).get("P")
    if code:
        label = "指定 " + code
    else:
        key = _chain_key("P", _pick_month())
        rows = g.opt_chains.get(key) if g.chain_day == _market_day(now) else None
        if not rows:
            return ("查询中" if key in g.opt_req else "等待合约列表"), ""
        row = min(rows, key=lambda r: abs(r["strike"] - px))
        code = row["code"]
        label = f"平值 {row['strike']:.3f}  {code}"
        if key in g.opt_req:
            label += "（刷新中）"
    price = _quoted_px(code, now)
    delta = _quoted_delta(code, now)
    source = g.quote_source_at.get(code)
    quote_text = f"{price:.4f} / {now - source:.1f}s" if price and source else "待更新"
    if delta is None:
        delta_text = "待更新"
    else:
        at = min(g.option_deltas[contract_identity(code)][1])
        delta_text = f"{delta:+.3f} / {now - at:.1f}s"
    return label, f"{quote_text}  Delta {delta_text}"


def _heartbeat_book(now, budget):
    """在所属账本内生成标的区块，审计与控制台使用同一份敞口快照。"""
    cfg, p = settings(), g.pos
    code = cfg["etf_code"]
    label = f"{cfg['name']} {code}" if cfg.get("name") else code
    v = budget["exposure"]
    net = v["actual"]
    if net is None:
        direction = "待更新"
    elif abs(net) <= cfg["exposure_tolerance"]:
        direction = "中性" if _has_legs() else "空仓"
    else:
        direction = "多头" if net > 0 else "空头"
    active = sum(o.get("status") not in ORDER_TERMINAL for o in local_orders().values())
    lag = f"{g.last_decision_lag:.1f}s" if g.last_decision_lag > 0 else "-"
    cap = cfg.get("strategy_capital", 0.0)
    equity = cap + g.realized + g.unrealized if cap else _equity()
    equity_label = "策略权益" if cap else "账户权益"
    gap = budget["unprotected"]
    protection = "待更新" if gap is None else f"{gap:.4f}"
    amount = _heartbeat_amount
    pnl, fees, hedge = _performance_parts(now, panel=True)
    if getattr(g, "books", None):
        _audit("budget", **budget)
    candidate, quote = _chain_status(now) if g.market_required else ("", "")
    trades = ""
    if g.attr["LONG"]["n"] or g.attr["SHORT"]["n"]:
        trades = f"多头 {g.attr['LONG']['n']} 笔  空头 {g.attr['SHORT']['n']} 笔"
    target, actual, deviation = exposure.report_fields(_engine_module, now, v)
    return {
        "标的": label,
        "状态": f"{direction}  调仓 {v['progress']}  活跃订单 {active}",
        "盈亏": f"合计 {g.realized + g.unrealized:+,.2f}  ETF {pnl['ETF']:+,.2f}",
        "认沽盈亏": f"方向 {pnl['OPT']:+,.2f}  保护 {pnl['HEDGE']:+,.2f}",
        "盈亏明细": f"已实现 {g.realized:+,.2f}  未实现 {g.unrealized:+,.2f}",
        "权益": f"{equity_label} {equity:,.2f}{g.mark_note}",
        "净敞口": f"{target}  {actual}",
        "敞口偏差": f"{deviation}  未保护 {protection}",
        "现货": f"ETF {p['etf_qty']:,} 份  可卖 {v['sellable']:,}  锁定 {v['locked']:,}",
        "认沽": f"方向 {p['qty']} 张  保护 {p['hedge_qty']} 张",
        "方向持仓": p["contract"] if p["qty"] else "",
        "保护持仓": p["hedge_contract"] if p["hedge_qty"] else "",
        "对冲": hedge,
        "候选认沽": candidate,
        "报价": quote,
        "期权占用": f"{amount(budget['used'])} / {amount(budget['base'])}  含预留 {amount(budget['reserved'])}",
        "可用额度": f"自身 {amount(budget['own'])}  方向 {amount(budget['direction_available'])}",
        "额度借用": f"借入 {amount(budget['borrowed'])}  借出 {amount(budget['lent'])}",
        "交易": f"今日方向 {g.day_trades}/{cfg['max_trades_day']}  决策延迟 {lag}",
        "费用": fees,
        "本次卖出": trades,
    }


LINK_QUIET_SECONDS = 10.0


def _sample_links(now):
    """按 tick 采样，按通道记录异常起止。交易回报缺口仍由 _check_rpt_gaps 独立处理。"""
    samples = {"bus": {"error_count": int(getattr(g.bus, "error_count", 0))}}
    stalled = []
    if g.gw is not None:
        gws = getattr(g.gw, "gws", None)
        gateways = gws.values() if isinstance(gws, dict) else (g.gw,)
        if isinstance(g.gw, Router) and g.gw.market:
            gateways = (*gateways, g.gw.market)
        for gw in gateways:
            prefix = ""
            if isinstance(gw, Gateway):
                prefix = gw.prefix
                stalled.extend(prefix + kind for kind in gw.stalled_readers())
            for kind in ("md", "cmd", "rpt"):
                ring = getattr(gw, kind, None)
                if ring is None:
                    continue
                try:
                    st = ring.stats()
                    if isinstance(st, dict):
                        # 审计只允许通道别名和数值，不能写入含私有后缀的共享内存名。
                        samples[prefix + kind] = {k: st[k] for k in (
                            "write", "read", "depth", "capacity", "high_water", "cursor_valid",
                            "dropped", "bad_slots") if k in st}
                except Exception:
                    samples[prefix + kind] = {"stats_unavailable": True}

    started = {}
    for channel, sample in samples.items():
        unavailable = sample.get("stats_unavailable", False)
        # 外部共享计数可能早于引擎启动。坏槽及处理异常为本进程计数，从零起算。
        current = (sample.get("dropped", 0), sample.get("bad_slots", 0), sample.get("error_count", 0))
        previous = g.link_samples.get(channel, (current[0], 0, 0))
        delta = tuple(a - b if a >= b else a for a, b in zip(current, previous))
        if not unavailable:
            g.link_samples[channel] = current
            g.ipc_drop_samples[channel] = g.ipc_drop_samples.get(channel, 0) + delta[0]
        if any(delta) or unavailable or not sample.get("cursor_valid", True):
            if channel not in g.link_active:
                if unavailable:
                    reason = "统计读取失败"
                elif not sample.get("cursor_valid", True):
                    reason = "游标异常 W=%s R=%s" % (sample.get("write"), sample.get("read"))
                else:
                    reason = "拒写+%d 坏槽+%d 处理错误+%d" % delta
                started[channel] = reason
                _audit("link_anomaly", channel=channel, dropped_delta=delta[0], bad_slots_delta=delta[1],
                       error_delta=delta[2], **sample)
            g.link_active[channel] = now
        elif (channel in g.link_active and now - g.link_active[channel] >= LINK_QUIET_SECONDS
              and sample.get("depth", 0) < sample.get("capacity", 1) and channel not in stalled):
            del g.link_active[channel]
            _audit("link_recovered", channel=channel, **sample)
            log("[链路] %s 已恢复" % channel)

    bad_by_channel = {ch: st["bad_slots"] for ch, st in samples.items() if st.get("bad_slots")}
    bad_slots = sum(bad_by_channel.values())
    dropped = sum(st.get("dropped", 0) for st in samples.values())
    err_count = samples["bus"]["error_count"]
    if started:
        message = "链路异常 " + ", ".join("%s %s" % item for item in started.items())
        log("[链路] " + message)
        _alert("WARNING", "link_anomaly", message,
               channels=list(started), bad_slots=bad_slots, bad_slots_by_channel=bad_by_channel,
               dropped=dropped, error_count=err_count)
    return samples, stalled, bad_slots, dropped, err_count


def _heartbeat(now):
    """共享运行状态只列一次，每个启用标的独立展示持仓、敞口和资金。"""
    samples, stalled, bad_slots, dropped, err_count = _sample_links(now)
    if not CFG.get("heartbeat_enabled", True):
        return
    interval = float(CFG.get("heartbeat_interval", 30.0) or 0)
    if interval <= 0:
        return
    if now - getattr(g, "_last_heartbeat", 0.0) < interval:
        return
    g._last_heartbeat = now
    synced = "对账完成" if g.pos_synced else "接管中(禁交易)"
    occupancy = {channel: (st["depth"], st["capacity"], st["high_water"],
                           g.ipc_drop_samples.get(channel, 0))
                 for channel, st in samples.items() if "capacity" in st}
    g.ipc_drop_samples.clear()
    risk = []
    if g.state_failed:
        risk.append("状态失败")
    if g.gw is not None and not g.gw.alive():
        risk.append("网关离线")
    if g.market_required and not _market_online():
        risk.append("TqSdk 行情离线")
    if any(each_book(_has_uncertain_order)):
        risk.append("未确认订单")
    if g.account_guard and not g.account_guard.ready(now):
        risk.append("账户" + g.account_guard.phase)
    if g.ipc_recovery:
        state = g.ipc_recovery
        phase = ("持仓对账" if state["stage"] == "positions"
                 else "重放 %d/%d" % (len(state["verified"]), len(state["orders"])))
        risk.append("拥塞恢复 " + phase)
    if stalled:
        risk.append("读取停滞 " + ", ".join(stalled))
    if stalled != getattr(g, "_stalled_readers", []):
        g._stalled_readers = stalled
        if stalled:
            _alert("WARNING", "shm_reader_stalled", "共享内存读取停滞：" + ", ".join(stalled),
                   channels=stalled)
    if g.link_active:
        risk.append("链路异常 " + ", ".join(sorted(g.link_active)))
    risk_txt = "正常" if not risk else "/".join(risk)
    n_active = sum(1 for o in g.orders.values()
                   if o.get("status") not in ORDER_TERMINAL)
    start = getattr(g, "start_ts", 0.0)
    details = []
    if g.account_guard:
        details.append(("交易", g.account_guard.describe(now)))
    if occupancy:
        # 按行情、股票、期权分组，避免七条通道挤在同一行。
        groups = {}
        for channel, sample in sorted(occupancy.items()):
            source, _, kind = channel.rpartition(".")
            groups.setdefault(source, []).append("%s %d/%d 峰%d 拒写+%d" % (kind, *sample))
        for source, samples in groups.items():
            details.append(("通道 " + source, "   ".join(samples)))
    if g.market_greek_stats and g.market_required:
        samples = g.market_greek_stats
        details.append(("行情", "Delta 批次 %d  失败 %d  最近 %d 合约 / %.1f ms" %
                        (samples["batches"], samples["failures"], samples["size"], samples["elapsed_ms"])))
    persistence_stats = recovery.format_writer_stats(_engine_module)
    if persistence_stats:
        details.extend(("落盘", sample) for sample in persistence_stats.split(" | "))
    rows = portfolio.status(_engine_module, now)
    duration = _fmt_duration(now - start if start > 0 else 0)
    base = sum(b["base"] for b in rows.values())
    remaining = next(iter(rows.values()))["remaining"]
    pnl = sum(b["realized"] + b["unrealized"] for b in rows.values())
    header = (f"[心跳] {CFG['strategy_id']}  |  运行 {duration}  |  {synced}  |  "
              f"风控 {'注意' if risk else '正常'}  |  活跃订单 {n_active}")
    summary = [
        f"累计盈亏 {pnl:+,.2f} 元    期权剩余 {remaining:,.2f} / {base:,.2f} 元",
        f"链路累计  坏槽 {bad_slots}  拒写 {dropped}  处理异常 {err_count}",
    ]
    if occupancy:
        summary[-1] += f"    引擎队列  交易 {g.bus.q.qsize()}  行情 {g.bus.market_q.qsize()}"
    if risk:
        summary.insert(0, "风险  " + risk_txt)
    books = []
    for code, budget in rows.items():
        with portfolio.select(_engine_module, code):
            books.append(_heartbeat_book(now, budget))
    log(console_view.dashboard(header, summary, books, details))


def _advance_book(now):
    _expire_minute(now)
    exposure.tail(_engine_module, now)
    if g.account_guard:
        g.account_guard.resume(now)
    if not _review_blocked():
        _retry_canceled_order(now)
        _poll_pending_open(now)
    if not _review_blocked(tail=True):
        exposure.advance(_engine_module, now)


def on_tick(_):
    if g.account_guard:
        g.account_guard.poll(time.time())
    _check_rpt_gaps()
    each_book(_refresh_unrealized)
    save_state()
    now = time.time()
    if g.market_process:
        g.market_process.poll(now)
    _poll_market_data(now)
    each_book(_resume_etf_signal, now)
    if g.sqlite_market:
        _poll_market_storage(now)
    else:
        save_history()
    if g.monitor:
        g.monitor.poll(now)
    each_book(_warm_hedge, now)
    _heartbeat(now)
    _check_disk_watermark(now)
    _expire_chain_requests(now)
    each_book(_expire_pending_open, now)
    _poll_orders(now)
    _poll_position_sync(now)
    _poll_market_subscriptions(now)
    _poll_delta_health(now)
    each_book(_advance_book, now)
    portfolio.flush(_engine_module, now)
    each_book(portfolio.observe, _engine_module, now)
    if g.gw and not g.gw.alive():
        if now - getattr(g, "_last_offline_warn", 0) > 30:
            g._last_offline_warn = now
            log("[警告] 适配器心跳超时，暂停下单")
            _alert("WARNING", "gateway_offline",
                   "适配器心跳超时，暂停下单")
    if g.market_required and not _market_online():
        if now - g.last_market_warn >= 60:
            g.last_market_warn = now
            log("[行情] TqSdk 未就绪，等待连接或重连")
            _alert("WARNING", "market_offline", "TqSdk 行情通道未就绪")
    elif g.pos_synced and g.gw is not None:
        # 网关在线但盘中 ETF 报价长时间未更新 → 行情断流（区别于网关离线）。
        # 网关离线是「适配器进程死/卡」，行情断流是「行情源断但进程活着」，
        # 后者不该按「网关离线」拒单/误报，用独立告警码区分。
        wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
        each_book(_warn_stale, now, wall)


def _warn_stale(now, wall):
    if _market_session(wall) and _quote_stale(settings()["etf_code"], now):
        if now - getattr(g, "_last_stale_warn", 0) > 300:
            g._last_stale_warn = now
            _alert("WARNING", "quote_stale",
                   "行情断流：ETF 报价 %d 秒未更新（网关在线）"
                   % CFG.get("quote_stale_sec", 180),
                   etf_code=settings()["etf_code"],
                   stale_sec=CFG.get("quote_stale_sec", 180))


def _mark_px(code, now):
    """mark-to-market 用价：报价断流（超过 quote_stale_sec）返回 0，避免旧价虚增浮盈。

    区别于 _etf_px（直接读 last_px 原值，供选合约/止盈/下单意图等
    各自带 _fresh_bar 校验的路径用）：这里专供浮盈/风控 mark，行情停摆时宁可
    不计浮盈，也不用过期价算出虚假盈亏。ETF 使用分钟线时间，期权使用报价源时间。
    """
    if not code or _quote_stale(code, now):
        return 0.0
    return float(g.last_px.get(code, 0.0))


def _rest_price(code, day, end, now):
    """仅用于休市估值。历史末根以及恢复的价格均不写入交易报价。"""
    stamp, price = g.rest_marks.get(code, ("", 0.0))
    if stamp[:8] != day or stamp > day + end:
        stamp, price = "", 0.0
    if code == settings()["etf_code"]:
        rows = g.day_rows.get(code, {}).get(day, ())
        for row in reversed(rows):
            if row[0] <= day + end and row[4] > 0:
                if row[0] >= stamp:
                    stamp, price = row[0], row[4]
                break
        if end == "1500" and stamp != day + end:
            daily = g.daily.get(code, {}).get(day)
            if daily and daily[1] > 0:
                stamp, price = day + end, daily[1]
    source = g.quote_source_at.get(code)
    ts = (datetime.datetime.fromtimestamp(source, MARKET_TZ).strftime("%Y%m%d%H%M")
          if source is not None and source <= now else g.last_quote_ts.get(code, ""))
    live = g.last_px.get(code, 0.0)
    if (ts[:8] == day and ts <= day + end and 0 < live < math.inf
            and (ts > stamp or (source is not None and ts == stamp))):
        stamp, price = ts, live
    return stamp, price


def _refresh_unrealized():
    now = time.time()
    wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
    today, hm = wall.strftime("%Y%m%d"), wall.strftime("%H%M")
    day, end = today, ""
    if hm < "0930" or wall.weekday() >= 5:
        day, end = g.cur_day, "1500"
    elif "1130" <= hm < "1300":
        end = "1130"
    elif hm >= "1500":
        end = "1500"
    pos = g.pos
    marks, missing, estimates = {}, [], []
    floating = dict.fromkeys(("ETF", "OPT", "HEDGE"), 0.0)
    for code, qty, cost, leg in (
            (settings()["etf_code"], pos["etf_qty"], pos["etf_px"], "ETF"),
            (pos["contract"], pos["qty"], pos["entry_px"], "OPT"),
            (pos["hedge_contract"], pos["hedge_qty"], pos["hedge_px"], "HEDGE")):
        if not qty:
            continue
        multiple = 1 if leg == "ETF" else _held_multiplier(leg)
        if end and day:
            stamp, price = _rest_price(code, day, end, now)
            if price:
                marks[code] = [stamp, price]
                if stamp != day + end:
                    estimates.append("%s取%s:%s" % (leg, stamp[8:10], stamp[10:]))
        else:
            price = _mark_px(code, now)
        basis = cost * qty if leg == "ETF" else portfolio.premium(_engine_module, leg)
        if 0 < price < math.inf and 0 < basis < math.inf and multiple:
            floating[leg] = price * qty * multiple - basis
        else:
            missing.append(leg)
    g.mark_missing = tuple(missing)
    g.unrealized_by_leg = floating
    u = g.unrealized = sum(floating.values())
    g.mark_note = ""
    if end and marks:
        confirmed = all(g.market_quality.get((code, 60, day+end), (0,))[0] == 2
                        for code in (settings()["index_code"], settings()["etf_code"]))
        g.mark_note = "（%s %s）" % ("休市定稿" if confirmed else "临时估值", day)
    if estimates:
        g.mark_note += "（%s）" % "，".join(estimates)
    if missing:
        g.mark_note += "（估值不全，缺少 %s）" % "/".join(missing)
    if end and marks != g.rest_marks:
        g.rest_marks = marks
        mark_state_dirty()
    etf_mark = marks.get(settings()["etf_code"])
    if (end == "1500" and day == today and not missing and g.cur_day == today
            and (not etf_mark or etf_mark[0] == today + "1500")
            and (g.close_day != day or g.close_pnl != g.realized + u)):
        g.close_day, g.close_pnl = day, g.realized + u
        mark_state_dirty()


# ============================================================
# 启动
# ============================================================
def _fresh_state():
    """策略核全局状态字段的默认值清单，bootstrap 用它初始化 g。

    新增/删除状态字段一律在这里登记，而不是散落在 bootstrap / load_state /
    各 handler 里随手 setattr——否则容易漏初始化。
    """
    profiles = CFG["profiles"]
    return {
        "bus": Bus(), "monitor": None, "timings": {}, "bar_received": {}, "warm_at": 0.0,
        "gw": None,
        "bars": {},
        "bar_ts": {},
        "day_rows": {},
        "daily": {},
        "ctx": None, "pending_minute": None, "mark_missing": (),
        "tail_warning": "", "fill_conflicts": {},
        "cur_day": "",
        "target_exposure": None, "rebalance": None, "optimized_day": "", "tail_day": "", "last_decision": "",
        "hist_download_day": "",   # 已完成历史行情下载的交易日（YYYYMMDD），空=未下载
        "history_live_dirty": False,
        "sqlite_market": False,
        "market_writer": None,
        "market_calendar": set(),
        "market_quality": {},
        "market_cleanup": "",
        "market_cleanup_pending": False,
        "market_reclaim_pending": False,
        "market_cleanup_retry_at": 0.0,
        "market_storage_repair": {},
        "market_history_to_save": None,
        "market_storage_retry_at": 0.0,
        "market_floors": {},
        "market_calendar_retry_at": 0.0,
        "last_decision_bar": "",
        "vwap_progress": None,
        "_state_writer": None,
        "_history_writer": None,
        "index_history_revision": 0,
        "index_history_key": None,
        "sigma_map": {},
        "stop_rate": 0.01,
        "last_decision_lag": 0.0,      # 最近一次决策延迟（bar 定稿 → 信号产生，秒）
        "_decision_lag_warn_at": 0.0,  # 决策延迟告警节流
        "pos": _flat_pos(),
        "last_px": {},          # 各代码最新价：ETF 算张数，期权算浮盈
        "rest_marks": {}, "mark_note": "", "close_day": "", "close_pnl": 0.0,
        "last_quote_ts": {},
        "opt_chains": {}, "chain_day": "",
        "opt_req": {},
        "pending_open": None,   # 等期权链期间挂起的开仓指令
        "last_chain_signal_ts": "",
        "pending_hedge": None,  # 等期权链期间挂起的对冲指令（裸多风险）
        "chain_req_at": {},     # key -> 上次请求时间，用于链查询失败后的限流重试
        "subs": set(),          # 已订阅代码，避免重复 SUB
        "sub_retry_at": {},
        "last_option_close_warning": {},
        "orders": {},
        "legacy_orders": {},
        "recovery_order_ids": set(),
        "ipc_recovery": None,
        "rpt_counters": {},
        "account_guard": None,
        "ipc_drop_samples": {},
        "link_samples": {},
        "link_active": {},
        "restarting_orders": False,
        "recovery_positions": False,
        "startup_reconciling": False,
        "open_order_request": None,
        "open_order_parts": {},
        "missing_order_round": None,
        "missing_order_passes": 0,
        "missing_order_oids": frozenset(),
        "missing_order_retry_at": float("-inf"),
        "live_missing": set(),
        "query_notices": {},
        "position_request": None,
        "position_parts": {},
        "state_failed": False,
        "trades": [],
        "attr": {"LONG": {"n": 0, "pnl": 0.0}, "SHORT": {"n": 0, "pnl": 0.0}},
        "acct": {"balance": 0.0, "available": 0.0, "mv": 0.0},
        "accts": dict((p, {"balance": 0.0, "available": 0.0, "mv": 0.0})
                      for p in profiles),
        "broker_pos": [],
        "broker_pos_at": 0.0,
        "realized": 0.0, "fees": trading_fees.empty(),
        "realized_by_leg": dict.fromkeys(("ETF", "OPT", "HEDGE"), 0.0),
        "unrealized_by_leg": dict.fromkeys(("ETF", "OPT", "HEDGE"), 0.0),
        "unrealized": 0.0,
        "day_trades": 0,
        "day_start_equity": 0.0,
        "day_start_equity_day": "",
        "flat_tries": 0,
        "init_equity": float(CFG.get("init_equity", 1000000.0)),
        "last_fill_ts": "",
        "market_required": False,
        "market_process": None,
        "market_expected": "",
        "market_retired": "",
        "market_transport_fault": False,
        "market_option_use": {},
        "market_greek_errors": {},
        "market_greek_alerts": {},
        "market_greek_stats": None,
        "market_session": "",
        "market_history": None,
        "market_history_retry_at": 0.0,
        "last_market_warn": float("-inf"),
        "pending_etf_signal": None,
        "quote_source_at": {},
        "order_books": {},
        "quote_multipliers": {},
        "option_deltas": {},
        "ready_n": {},          # 每个账户的 READY 次数，用于识别适配器重启
        # 接管状态：对账完成前不许交易
        "pos_synced": False,
        "synced": dict((p, False) for p in profiles),
        "opt_pos": [],
        "ledger": {"strategy_id": CFG["strategy_id"], "positions": {}, "journal": []},
        # 信号幂等：{signal_id: 交易日}，持久化防重，按交易日裁剪
        "signal_seen": {},
        # 决策审计：异步队列 + 后台写盘线程（见 _audit_writer_loop）
        "audit_q": None,
        "audit_thread": None,
        # 外部告警通道（邮件）：bootstrap 里按 alerts_enabled 初始化
        "alert_dispatcher": None,
        "last_position_query_at": None,
        "_drift_etf": 0,         # ETF 漂移计数：券商连续无 ETF 但本地仍有持仓
        # P2：对账时券商方向无法确认的期权条目 + 磁盘水位检查节流
        "opt_unconfirmed": [],
        "_last_disk_check": 0.0,
        # P0：状态文件策略标识冲突时置位，禁止 save_state 写回原路径覆盖他人状态
        "state_foreign": False,
        # P1：OPTLIST 分片回报合并缓存（适配器按字节拆包）
        "optlist_parts": {},
        # 控制台心跳：启动时刻（main 里赋值，算运行时长）+ 上次心跳打印时刻（节流）
        "start_ts": 0.0,
        "_last_heartbeat": 0.0,
    }


def bootstrap(*, sqlite_market=False):
    _validate_cfg()
    recovery.validate_paths(_engine_module)
    vars(g).pop("_current", None)
    for key, value in _fresh_state().items():
        setattr(g, key, value)
    portfolio.initialize(_engine_module)

    # 损坏的交易快照禁止继续启动，避免空账本覆盖持仓证据。
    load_state()

    # 恢复 TqSdk 行情缓存。当前交易日覆盖不足时由行情进程回补。
    g.sqlite_market = sqlite_market
    try:
        if sqlite_market and CFG["persist"] and not g.state_foreign:
            _open_market_store()
        elif not sqlite_market:
            load_history()
    except Exception as exc:
        log("[历史缓存] 恢复失败，忽略：%s" % exc)

    for prof in CFG["profiles"]:
        pre = prof + "."
        g.bus.on(pre + "rpt.ready",
                 (lambda m, p=prof: on_ready(p, m)))
        g.bus.on(pre + "rpt.deal", lambda m, p=prof: on_deal(m, p))
        g.bus.on(pre + "rpt.order_ack", lambda m, p=prof: on_order_ack(m, p))
        g.bus.on(pre + "rpt.order_err", lambda m, p=prof: on_order_err(m, p))
        g.bus.on(pre + "rpt.order_st", lambda m, p=prof: on_order_st(m, p))
        g.bus.on(pre + "rpt.order_replay_done", lambda m, p=prof: on_order_replay_done(m, p))
        g.bus.on(pre + "rpt.cancel_result", lambda m, p=prof: on_cancel_result(m, p))
        g.bus.on(pre + "rpt.order_query_err", lambda m, p=prof: on_order_query_err(m, p))
        g.bus.on(pre + "rpt.open_orders", lambda m, p=prof: on_open_orders(m, p))
        g.bus.on(pre + "rpt.account_status", lambda m, p=prof: g.account_guard and g.account_guard.status(p, m))
        g.bus.on(pre + "rpt.eod_trades", lambda m, p=prof: not _guard_snapshot("EOD_TRADES", p, m)
                 and g.monitor and g.monitor.receive("EOD_TRADES", p, m))
        g.bus.on(pre + "rpt.order_lookup", lambda m, p=prof: on_order_lookup(m, p))
        if prof == "stk":
            g.bus.on(pre + "rpt.account", on_account_stk)
        else:
            g.bus.on(pre + "rpt.account", on_account_opt)

    # 持仓必须分账户处理：股票账户只有 ETF，期权账户只有期权
    for prof in CFG["profiles"]:
        if prof == "stk":
            g.bus.on("stk.rpt.position", on_position_stk)
        elif prof == "opt":
            g.bus.on("opt.rpt.position", on_position_opt)

    g.bus.on("mkt.rpt.market_ready", on_market_ready)
    g.bus.on("mkt.rpt.market_health", on_market_health)
    g.bus.on("mkt.rpt.optlist", partial(_market_message, on_optlist))
    g.bus.on("mkt.md.bar", partial(_market_message, on_bar))
    g.bus.on("mkt.md.quote", partial(_market_message, on_quote))
    g.bus.on("mkt.md.greeks", partial(_market_message, on_greeks))
    g.bus.on("mkt.md.bar_update", partial(_market_message, _on_forming_bar))
    g.bus.on("mkt.md.bar_history", partial(_market_message, _on_historical_bar))
    for event in ("hist", "hist_d", "hist_cal", "hist_done"):
        g.bus.on("mkt.md." + event, partial(_market_message, on_market_history))

    g.bus.on("bar.ctx", on_bar_ctx)
    g.bus.on("signal", on_signal)
    g.bus.on("intent", on_intent)
    g.bus.on("sys.tick", on_tick)
    g.bus.on("sys.allocate", lambda _: portfolio.flush(_engine_module, time.time()))

    # 决策审计后台线程：只在明确启用时启动（测试/离线场景可关闭）
    if CFG.get("audit_enabled", True):
        _audit_start()

    # 外部告警通道（邮件）：只在明确启用时初始化并启动后台发送线程。
    # 未启用时 g.alert_dispatcher 保持 None，_alert() 静默返回，不影响交易。
    if CFG.get("alerts_enabled", False):
        g.alert_dispatcher = AlertDispatcher({
            "smtp_host": CFG.get("smtp_host", ""),
            "smtp_port": os.environ.get("IM_SMTP_PORT", CFG["smtp_port"]),
            "smtp_ssl": os.environ.get("IM_SMTP_SSL", CFG["smtp_ssl"]),
            "smtp_starttls": os.environ.get("IM_SMTP_STARTTLS", CFG["smtp_starttls"]),
            "smtp_user": CFG.get("smtp_user", ""),
            "smtp_password": CFG.get("smtp_password", ""),
            "smtp_from": CFG.get("smtp_from", ""),
            "smtp_to": CFG.get("smtp_to", ""),
            "alert_file": CFG.get("alert_file", ""),
            "cooldown_sec": os.environ.get("IM_ALERT_COOLDOWN", CFG["alert_cooldown"]),
            "strategy_id": CFG.get("strategy_id", "default"),
        }, log=log)
        g.alert_dispatcher.start()
        log("外部告警通道已启用（邮件）")


def _timer(bus):
    while True:
        time.sleep(1.0)
        bus.emit("sys.tick")


class MarketProcess:
    """监督独立行情进程，盘前换会话时保持引擎事件循环运行。"""

    def __init__(self, router):
        self.router = router
        self.child = None
        self.retry_at = 0.0
        self.last_healthy = 0.0
        self.launch_day = ""
        self.rotated_day = ""
        self.stop_deadline = None
        try:
            self.configured = all(load_tq_auth())
        except ValueError as exc:
            self.configured = False
            log("[行情] %s" % exc)
        else:
            if not self.configured:
                log("[行情] 请在 config_local.py 的 market 或环境变量中配置 TQ_AUTH_USER 和 TQ_AUTH_PASSWORD")

    def _begin_stop(self, now, retry_delay):
        g.market_retired = g.market_expected
        g.market_expected = ""
        _clear_market_session()
        if self.router.market:
            self.router.market._stop.set()
        if self.child:
            try:
                self.child.stdin.close()
            except OSError as exc:
                log("[行情] 关闭父进程管道失败 (%s)" % type(exc).__name__)
        self.stop_deadline = now + 1
        self.retry_at = now + retry_delay

    def _finish_stop(self, now):
        if self.child and self.child.poll() is None:
            if now >= self.stop_deadline:
                try:
                    self.child.kill()
                except OSError as exc:
                    log("[行情] 结束旧进程失败 (%s)" % type(exc).__name__)
                    self.stop_deadline = now + 1
                else:
                    self.stop_deadline = float("inf")
            return False
        market = self.router.market
        if market and any(reader.is_alive() for reader in market._readers.values()):
            return False
        self._detach()
        return True

    def _detach(self):
        if self.router.market:
            self.router.market.stop()
            self.router.market = None
        self.child = None
        self.stop_deadline = None

    def poll(self, now):
        if self.stop_deadline is not None and not self._finish_stop(now):
            return
        if not self.configured or now < self.retry_at:
            return
        wall = datetime.datetime.fromtimestamp(now, MARKET_TZ)
        day, minute = wall.strftime("%Y%m%d"), wall.strftime("%H%M")
        if self.child and self.child.poll() is not None:
            _audit("market_exit", exit_code=self.child.returncode,
                   stage=g.monitor.last_stage if g.monitor else "unknown")
            log("[行情] TqSdk 进程已退出，等待重启")
            self._begin_stop(now, 5)
            return
        if (self.child and self.launch_day < day and self.rotated_day != day
                and "0855" <= minute < "0915" and day in g.market_calendar):
            self.rotated_day = day
            log("[行情] 盘前重建 TqSdk 会话，刷新合约和订阅")
            self._begin_stop(now, 0)
            return
        if self.child is None:
            g.market_expected = uuid.uuid4().hex
            command = [sys.executable, "-u", os.path.join(HERE, "market_adapter.py"),
                       "--index", settings()["index_code"], "--etf", settings()["etf_code"],
                       "--risk-free-rate", str(CFG["risk_free_rate"]),
                       "--quote-max-age", str(CFG["delta_max_age"]),
                       "--session", g.market_expected, "--managed"]
            try:
                env = dict(os.environ, IM_STRATEGY_ID=CFG["strategy_id"])
                self.child = subprocess.Popen(command, stdin=subprocess.PIPE, env=env,
                                              creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            except OSError as exc:
                log("[行情] 无法启动 TqSdk 进程 (%s)" % type(exc).__name__)
                self.retry_at = now + 5
                return
            if g.monitor:
                g.monitor.last_stage = "导入SDK及初始化通道"
            _audit("market_start", session=g.market_expected)
            self.launch_day = day
            self.last_healthy = now
        if self.router.market is None:
            market = Gateway(g.bus, "mkt")
            try:
                market.attach(wait=0.01)
            except RuntimeError:
                pass
            else:
                self.router.market = market
                market.start()
        if _market_online():
            self.last_healthy = now
        elif now - self.last_healthy > 90:
            _audit("market_restart", reason="heartbeat", offline_sec=now-self.last_healthy,
                   session_ready=bool(g.market_session), attached=bool(self.router.market),
                   stage=g.monitor.last_stage if g.monitor else "unknown")
            log("[行情] TqSdk 进程长时间无有效心跳，重新启动")
            self._begin_stop(now, 5)

    def stop(self):
        if self.stop_deadline is None:
            self._begin_stop(time.time(), 0)
        if self.child is not None:
            try:
                self.child.wait(timeout=1.0)
            except subprocess.TimeoutExpired:
                self.child.kill()
                self.child.wait()
        self._detach()


def main():
    from etf_mom.project_config import warn_dependency_versions
    warn_dependency_versions()
    _apply_local_config()
    bootstrap(sqlite_market=True)
    if not g.state_foreign:
        g.monitor = operations.Monitor(_engine_module)
    try:
        _run_engine()
    except BaseException as exc:
        _audit("engine_error", error=type(exc).__name__)
        if g.monitor:
            g.monitor.close("abnormal")
        raise
    else:
        if g.monitor:
            g.monitor.close("stopped")
    finally:
        _audit_stop()


def _warn_exit_position(state_saved):
    p = g.pos
    if p["dir"] != 0 or p["etf_qty"] > 0 or p["qty"] > 0 or p["hedge_qty"] > 0:
        log("[警告] 退出时仍有持仓：dir=%+d ETF %d 份 认沽 %d 张 对冲 %d 张，%s"
            % (p["dir"], p["etf_qty"], p["qty"], p["hedge_qty"],
               "状态已落盘" if state_saved and CFG["persist"] else "持仓待启动时对账"))
        _alert("WARNING", "exit_with_pos",
               "退出时仍有持仓：ETF %d 份 / 认沽 %d 张 / 对冲 %d 张"
               % (p["etf_qty"], p["qty"], p["hedge_qty"]),
               dir=p["dir"], etf_qty=p["etf_qty"], put_qty=p["qty"],
               hedge_qty=p["hedge_qty"])


def _run_engine():
    recovery.start_writers(_engine_module)
    g.start_ts = time.time()

    gws = {}
    for prof in CFG["profiles"]:
        gw = Gateway(g.bus, prof)
        gw.attach(wait=60.0)
        gw.start()
        gws[prof] = gw
        log("%s 账户通道已连接" % prof)
    g.gw = Router(gws)
    from etf_mom.shm_protocol import TAG_SECRET
    g.account_guard = account_guard.AccountGuard(_engine_module, read_config()["qmt"], TAG_SECRET)

    g.market_required = True
    g.market_process = MarketProcess(g.gw)
    g.market_process.poll(time.time())
    g.gw.send({"t": "QUERY", "what": "ACCOUNT"})
    threading.Thread(target=_timer, args=(g.bus,), daemon=True).start()

    log("引擎启动 | 标的=%s 账户=%s m=%.2f 时点=%s"
        % ("/".join(_market_symbols()), "/".join(CFG["profiles"]),
           CFG["m"], "/".join(CFG["decision_times"])))

    max_sec = CFG["max_seconds"]
    t0 = time.time()
    try:
        while True:
            if max_sec and time.time() - t0 > max_sec:
                log("达到运行时限 %.0fs，退出" % max_sec)
                break
            g.bus.dispatch_pending()
    except KeyboardInterrupt:
        log("收到中断，退出")
    finally:
        log("已实现盈亏 %.0f | 成交 %d 笔 | 多 %d 笔 %.0f | 空 %d 笔 %.0f"
            % (g.realized, len(g.trades),
               g.attr["LONG"]["n"], g.attr["LONG"]["pnl"],
               g.attr["SHORT"]["n"], g.attr["SHORT"]["pnl"]))
        g.account_guard.close()
        flush_deadline = time.monotonic() + 5.0
        if g.market_writer:
            g.market_writer.stop()
        state_saved = recovery.stop_writers(_engine_module)
        if g.market_writer and not g.market_writer.close(max(0, flush_deadline - time.monotonic())):
            log("[行情库] 退出等待超时，缺口将在下次启动时回补")
        each_book(_warn_exit_position, state_saved)
        # 退出前把剩余告警刷盘/发完（最多等 5 秒，不阻塞关机）
        if getattr(g, "alert_dispatcher", None) is not None:
            g.alert_dispatcher.stop(timeout=5.0)
        g.market_process.stop()
        if g.gw is not None:
            g.gw.stop()


# 直接执行脚本时用 __main__ 的状态，经 import 使用时用 engine 的状态。
_engine_module = sys.modules[__name__]
mark_state_dirty = partial(recovery.mark_state_dirty, _engine_module)
mark_history_dirty = partial(recovery.mark_history_dirty, _engine_module)
poll_persistence = partial(recovery.poll_writers, _engine_module)
save_state = partial(recovery.save_state, _engine_module)
load_state = partial(recovery.load_state, _engine_module)
save_history = partial(recovery.save_history, _engine_module)
load_history = partial(recovery.load_history, _engine_module)
_parse_snapshot = partial(recovery._parse_snapshot, _engine_module)
_commit_snapshot = partial(recovery._commit_snapshot, _engine_module)



if __name__ == "__main__":
    main()
