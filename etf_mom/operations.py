"""运行记录和只读盘后核对。交易状态只在引擎事件线程读取。"""
import json
import os
import time
import uuid
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

from etf_mom import market_store, portfolio, recovery, trading_fees
from etf_mom.shm_protocol import contract_identity


def reconcile(e, snapshots, day):
    g = e.g
    p = g.pos
    issues, holdings = [], {}
    for oid, conflicts in g.fill_conflicts.items():
        issues.append("%s 成交冲突待核对 %s" % (oid, conflicts))
    expected = Counter()
    for code, qty, cost, multiple in (
            (e.settings()["etf_code"], p["etf_qty"], p["etf_px"], 1),
            (p["contract"], p["qty"], portfolio.unit_cost(e, "OPT"), e._held_multiplier("OPT")),
            (p["hedge_contract"], p["hedge_qty"], portfolio.unit_cost(e, "HEDGE"), e._held_multiplier("HEDGE"))):
        if code and qty:
            key = contract_identity(code)
            expected[key] += qty
            holdings.setdefault(key, {"local_cost": []})["local_cost"].append(cost)
            holdings[key]["multiple"] = multiple
    ledger = Counter()
    for code, row in g.ledger["positions"].items():
        ledger[contract_identity(code)] += row["qty"]
    broker = Counter()
    reports = defaultdict(list)
    for profile in ("stk", "opt"):
        rows = snapshots.get(("POSITION", profile))
        opens = snapshots.get(("OPEN_ORDERS", profile))
        trades = snapshots.get(("EOD_TRADES", profile))
        if rows is None or opens is None or trades is None:
            issues.append(profile + " 快照不完整")
        for item in trades or ():
            oid = item.get("oid")
            if oid not in g.orders or g.orders[oid].get("profile") != profile:
                issues.append(profile + " 存在未匹配委托或成交")
                continue
            if g.orders[oid].get("instrument", e.settings()["etf_code"]) != e.settings()["etf_code"]:
                continue
            reports[oid].append(item)
        if opens:
            issues.append("%s 未结委托 %d" % (profile, len(opens)))
        for row in rows or ():
            code = contract_identity(row["code"])
            if code not in expected and code not in ledger and code != e.settings()["etf_code"]:
                continue
            if profile == "opt" and row.get("side_flag") != e.QMT_OPTION_RIGHT:
                if row["volume"]:
                    issues.append(code + " 权利仓方向待确认")
                continue
            broker[code] += row["volume"]
            holdings.setdefault(code, {}).setdefault("broker_cost", []).append(row.get("cost"))
    for code in sorted(set(ledger) | set(expected) | set(broker)):
        holdings.setdefault(code, {}).update(local=expected[code], ledger=ledger[code],
                                             broker=broker[code] if ("POSITION", "opt" if e._is_option_code(code) else "stk") in snapshots else None)
        if expected[code] != ledger[code] or broker[code] < expected[code]:
            issues.append(code + " 持仓不符")
        elif broker[code] > expected[code]:
            issues.append(code + " 账户另有份额，归属待核")
        else:
            data = holdings[code]
            if (len(data.get("broker_cost", [])) == len(data.get("local_cost", [])) == 1
                    and type(data["broker_cost"][0]) in (int, float) and data["multiple"]):
                data["cost_gap"] = round((data["broker_cost"][0] - data["local_cost"][0])
                                         * expected[code] * data["multiple"], 4)
    orders = []
    for oid, order in e.local_orders().items():
        if order.get("day") != day and order["status"] in e.ORDER_TERMINAL:
            continue
        row = {k: order.get(k) for k in ("contract", "side", "qty", "filled", "status",
                                         "reported_filled", "terminal_filled", "broker_terminal")}
        row.update(instrument=e.settings()["etf_code"], oid=oid, deal_count=len(order.get("deal_ids", ())))
        orders.append(row)
        records = reports[oid]
        fills = [m for m in records if m["t"] == "DEAL"]
        statuses = [m for m in records if m["t"] == "ORDER_ST"]
        row["differences"] = []
        if statuses:
            terminal = e.QMT_TERMINAL.get(statuses[0].get("status"))
            if terminal != order["status"]:
                issues.append("%s 终态不符 本地%s 券商%s" % (oid, order["status"], terminal))
        unique = {}
        for fill in fills:
            key = str(fill.get("deal_id") or "")
            if not key:
                issues.append("%s 成交编号缺失" % oid)
                continue
            if key in unique and unique[key] == fill:
                continue
            if key not in unique or fill.get("fee"):
                unique[key] = fill
            for diff in trading_fees.differences(order, fill, closing=True):
                row["differences"].append(dict(diff, deal_id=key))
                issues.append("%s/%s %s 本地%s 券商%s 差额%s" %
                              (oid, key, diff["field"], diff["local"], diff["broker"], diff["delta"]))
        fills = list(unique.values())
        row["broker_filled"] = sum(m["qty"] for m in fills)
        row["broker_fee"] = sum(m.get("fee", 0) for m in fills) if fills and all(m.get("fee") for m in fills) else None
        row["local_fee"] = sum(f["fee"] for f in order.get("fill_fees", {}).values())
        if row["broker_fee"] is not None and abs(row["local_fee"]-row["broker_fee"]) >= 0.005:
            issues.append(oid + " 费用差异")
        # 三轮查无记录与适配器明确未提交分开留痕。盘后出现任何迟到记录仍报差异。
        resolved_absent = (order.get("auto_resolution_reason") == "missing_after_three_checks"
                           and order.get("auto_resolved_at") and not order.get("auto_resolution_reopened")
                           and order["status"] == "REJECTED" and not order["filled"]
                           and not order.get("broker_id") and not order.get("broker_seen")
                           and not order.get("deal_ids") and not order.get("fill_fees")
                           and not order.get("broker_terminal") and "reported_filled" not in order)
        if resolved_absent:
            row["auto_resolution_reason"] = order["auto_resolution_reason"]
        expect_absent = order.get("not_sent") or resolved_absent
        if (expect_absent and records) or (not expect_absent and (len(statuses) != 1
                or statuses[0].get("broker_qty") != row["qty"]
                or statuses[0].get("filled") != row["filled"]
                or row["broker_filled"] != row["filled"]
                or set(unique) != set(map(str, order.get("deal_ids", ())))
                or any(contract_identity(m.get("code")) != contract_identity(row["contract"]) for m in records)
                or any(order.get("broker_id") and order["broker_id"] != m.get("broker_id") for m in records))):
            issues.append(oid + " 券商委托或成交不符")
        if (order["status"] not in e.ORDER_TERMINAL or
                any(row[k] is not None and row[k] != row["filled"] for k in ("reported_filled", "terminal_filled"))
                or (row["filled"] and (not row["deal_count"] or row["terminal_filled"] is None))):
            issues.append(oid + " 委托或成交待核")
    if not g.pos_synced or g.restarting_orders or g.ipc_recovery or g.state_failed or g.legacy_orders:
        issues.append("接管或持久化状态待确认")
    return holdings, orders, issues


def write_report(folder, report, audit_path):
    day = report["day"]
    events = Counter()
    if audit_path:
        for path in (Path(str(audit_path) + ".1"), Path(audit_path)):
            if not path.exists():
                continue
            with path.open(encoding="utf8") as f:
                for line in f:
                    try:
                        row = json.loads(line)
                    except ValueError:
                        continue
                    if isinstance(row, dict) and row.get("strategy_id") == report["strategy_id"] and row.get("day") == day:
                        events[row.get("evt", "unknown")] += 1
    report["audit_counts"] = dict(events)
    report["signals"] = max(report["signals"], events["signal"])
    recovery._atomic_write(str(folder / (day + ".json")), report)
    lines = [day + " 盘后核对 " + report["stage"], "对账 " + report["status"],
             "行情 " + str(report["coverage"]), "累计盈亏 " + report["performance"],
             "费用 " + str(report["fees"]), "当日信号 %d" % report["signals"],
             "估值时间及价格 " + str(report["marks"]), "估值状态 " + report["mark_note"],
             "持仓 " + str(report["holdings"]), "委托 " + str(report["orders"]),
             "分标的预算及敞口 " + str(report.get("instruments", {})),
             "行情空档 " + str(report["gaps"]), "审计计数 " + str(dict(events)),
             "待核 " + "，".join(report["issues"])]
    tmp = folder / (day + ".txt.tmp")
    tmp.write_text("\n".join(lines) + "\n", encoding="utf8")
    os.replace(tmp, folder / (day + ".txt"))


class Monitor:
    def __init__(self, e):
        self.e = e
        cfg = e.CFG
        state = Path(cfg["state_file"])
        self.path = state.with_name(state.stem + "_runtime.json")
        self.folder = state.parent / ("reports" if state.stem == "engine_state" else state.stem + "_reports")
        self.pool = ThreadPoolExecutor(1, thread_name_prefix="runtime")
        self.run_id = uuid.uuid4().hex
        self.last_write = self.retry = 0
        self.request = None
        self.stage = self.warned = self.day = ""
        self.gaps = []
        self.last = {}
        self.needs_review = any(e.each_book(e._has_legs))
        self.reviewed = set()
        self.disconnected = False
        self.check_sync = False
        self.review_reason = ""
        self.session = ""
        self.report_job = None
        self.last_stage = "启动"
        if not cfg["persist"]:
            return
        try:
            prev = json.loads(self.path.read_text(encoding="utf8"))
            if prev.get("strategy_id") == cfg["strategy_id"]:
                if (not isinstance(prev.get("last"), dict) or not isinstance(prev.get("gaps"), list)
                        or any(not isinstance(s, str) or not e._bar_wall(s) for s in prev["last"].values())
                        or any(not isinstance(x, dict) or not isinstance(x.get("start"), str) for x in prev["gaps"])):
                    raise ValueError("无效运行记录")
                self.last = prev["last"]
                self.gaps = prev["gaps"]
                if prev["status"] != "stopped":
                    e.log("[运行] 上次未正常结束，最后记录 %s" % prev["wall"])
                    e._audit("unclean_exit", previous_wall=prev["wall"], previous_run=prev["run"])
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            e.log("[运行] 旧运行记录无法读取")
            self.last, self.gaps = {}, []
        e._audit("engine_start", run=self.run_id, pid=os.getpid())
        self.record(time.time())

    def submit(self, fn, *args):
        def work():
            try:
                fn(*args)
            except Exception as exc:
                self.e.log("[运行] %s 写入失败 %s" % (fn.__name__, type(exc).__name__))
                self.e._audit("monitor_error", operation=fn.__name__, error=type(exc).__name__)
                return False
            return True
        return self.pool.submit(work)

    def record(self, now, status="running"):
        self.last_write = now
        if not self.e.CFG["persist"]:
            return
        self.submit(recovery._atomic_write, str(self.path), {
            "run": self.run_id, "strategy_id": self.e.CFG["strategy_id"], "pid": os.getpid(),
            "wall": datetime.fromtimestamp(now, self.e.MARKET_TZ).isoformat(), "status": status,
            "last": dict(self.last), "gaps": self.gaps[-100:], "market_stage": self.last_stage})

    def close(self, status):
        self.e._audit("engine_exit", run=self.run_id, status=status)
        self.record(time.time(), status)
        self.pool.shutdown(wait=True)

    def interrupt(self, reason, symbol=None):
        e = self.e
        affected = e.g.routes.get(symbol)
        if not self.needs_review and affected:
            self.reviewed = set(e.g.books) - {affected}
        if not self.disconnected:
            e._audit("feed_interrupted", reason=reason, last=dict(self.last))
            e.log("[行情] 实时中断 " + reason)
            self.disconnected = True
            self.check_sync = True
        self.needs_review = True
        for code in ([affected] if affected else portfolio.codes(e)):
            self.reviewed.discard(code)
            e.g.execution_queue.pop(code, None)
            with portfolio.select(e, code):
                e.g.pending_minute = None
                e.g.pending_open = e.g.pending_etf_signal = e.g.pending_hedge = None

    def bar(self, code, ts, now):
        e = self.e
        day = ts[:8]
        prev = self.last.get(code, "")
        if prev >= ts:
            return
        missing = [day + t for t in market_store.MINUTE_ENDS
                   if t not in market_store.TAILS and prev < day + t < ts]
        if missing:
            gap = dict(code=code, start=missing[0], end=missing[-1], minutes=len(missing))
            self.gaps.append(gap)
            e._audit("live_gap", **gap)
            e.log("[行情] %(code)s 实时空档 %(start)s 至 %(end)s，共%(minutes)d分钟" % gap)
            self.interrupt("分钟线不连续", code)
        self.last[code] = ts
        self.last_stage = "实时行情"
        if missing:
            self.record(now)

    def review(self, now, wall):
        e, g = self.e, self.e.g
        if not self.needs_review or not e._market_session(wall):
            return
        def wait(reason):
            if reason != self.review_reason:
                self.review_reason = reason
                e.log("[恢复] 等待" + reason)
                e._audit("recovery_wait", reason=reason)
        if not e._market_online() or g.market_transport_fault or not g.gw.alive():
            return wait("行情及交易通道恢复")
        def discard_retries():
            if e.settings()["etf_code"] in self.reviewed:
                return
            for order in e.local_orders().values():
                if e._can_retry(order):
                    order["retry_used"] = True
                    e.mark_state_dirty()
        e.each_book(discard_retries)
        pending = any(e.each_book(e._has_pending))
        if self.check_sync and not (g.restarting_orders or g.position_request or g.ipc_recovery or pending):
            self.check_sync = False
            e._start_open_order_scan()
            return wait("未结委托复查")
        if (self.check_sync or not g.pos_synced or g.state_failed or g.restarting_orders
                or g.ipc_recovery or pending or g.position_request):
            return wait("双账户对账及委托终态")
        e.each_book(self._review_instrument, now, wall, wait)
        if self.reviewed.issuperset(portfolio.codes(e)):
            self.needs_review = self.disconnected = False
            self.reviewed.clear()

    def _review_instrument(self, now, wall, wait):
        e, g = self.e, self.e.g
        index, etf = e.settings()["index_code"], e.settings()["etf_code"]
        if etf in self.reviewed:
            return
        ts = g.last_quote_ts.get(index, "")
        if not e._fresh_bar(ts, wall) or ts != g.last_quote_ts.get(etf):
            return wait("同一分钟的实时指数和ETF")
        required = [ts[:8]+t for t in market_store.MINUTE_ENDS if t <= ts[8:]]
        if any(not g.bar_ts.get(c, set()).issuperset(required) for c in (index, etf)):
            return wait("当日历史分钟线补齐")
        if not e._quoted_px(etf, now):
            return wait("ETF有效报价")
        for leg in ("OPT", "HEDGE"):
            key, qty, _ = e.OPTION_LEGS[leg]
            if g.pos[qty] and (not e._quoted_px(g.pos[key], now)
                               or e._quoted_delta(g.pos[key], now) is None):
                return wait("持仓期权报价及对冲Delta")
        rows = g.day_rows[index][ts[:8]]
        row = next((r for r in reversed(rows) if r[0] == ts), None)
        if row is None:
            return
        e._on_index_bar(row, review=True)
        if not g.ctx.get("features_ready") and ts[8:] < e.CFG["flat_time"]:
            return wait("指标预热")
        self.reviewed.add(etf)
        self.review_reason = ""
        e._audit("recovery_review", bar=ts, held=e._has_legs())
        e.log("[恢复] %s 行情、持仓及委托检查完成" % ts)
        if e._has_legs():
            g.bus.dispatch("bar.ctx", dict(g.ctx, exit_only=True))

    def receive(self, kind, profile, m):
        rid = m.get("request_id")
        if not isinstance(rid, str) or not rid.startswith("eod-"):
            return False
        req = self.request
        if req and req["id"] == rid:
            key = kind, profile
            msg = self.e._assemble_snapshot(req["parts"], key, m)
            if msg and not msg.get("error") and isinstance(msg.get("items"), list):
                if not all(isinstance(item, dict) for item in msg["items"]):
                    return True
                if kind == "EOD_TRADES" and any(
                        item.get("t") not in ("DEAL", "ORDER_ST") or not isinstance(item.get("oid"), str)
                        or (item["t"] == "DEAL" and (not item.get("deal_id") or type(item.get("qty")) is not int))
                        for item in msg["items"]):
                    return True
                if kind != "POSITION" or self.e._valid_position_items(msg["items"]):
                    req["rows"][key] = msg["items"]
        return True

    def poll(self, now):
        e, g = self.e, self.e.g
        wall = datetime.fromtimestamp(now, e.MARKET_TZ)
        if now - self.last_write >= 30:
            self.record(now)
        session = e._market_session(wall)
        if session:
            if g.market_session:
                self.session = g.market_session
            start = wall.replace(hour=9 if session == "am" else 13, minute=30 if session == "am" else 0,
                                 second=0, microsecond=0).timestamp()
            if self.session and (not e._market_online() or g.market_transport_fault):
                self.interrupt("会话不可用")
            else:
                for code in e._market_symbols():
                    if now - max(start, e._bar_wall(self.last.get(code, ""))) > e.CFG["quote_stale_sec"]:
                        self.interrupt("报价超时", code)
            self.review(now, wall)
        elif e.CFG["persist"] and wall.strftime("%H%M") >= "1505":
            self.after_close(now, wall)

    def after_close(self, now, wall):
        e, g = self.e, self.e.g
        day, hm = wall.strftime("%Y%m%d"), wall.strftime("%H%M")
        if day not in g.market_calendar and not any(day in g.day_rows.get(c, {}) for c in e._market_symbols()):
            return
        if day != self.day:
            self.day, self.stage, self.request, self.retry = day, "", None, 0
        if self.report_job and self.report_job.done():
            if not self.report_job.result():
                self.retry = now + 30
            self.report_job = None
        coverage = {c: sum((c, 60, day+t) in g.market_quality and g.market_quality[c,60,day+t][0] == 2
                           for t in market_store.MINUTE_ENDS) for c in e._market_symbols()}
        final = all(coverage[c] == 240 and g.market_quality.get((c,86400,day+"1500"), (0,))[0] == 2
                    for c in coverage)
        if not final and hm >= "1535" and self.warned != day:
            self.warned = day
            e.log("[收盘] 15:35 行情尚未定稿，继续回补")
            e._alert("WARNING", "close_pending", "收盘行情尚未定稿")
            e._audit("close_pending")
        stage = "初核" if hm < "1530" else ("定稿" if final else "临时")
        if self.request is None:
            if self.stage == stage and now < self.retry:
                return
            rid = "eod-" + uuid.uuid4().hex
            self.request = dict(id=rid, sent=now, rows={}, parts={})
            for kind in ("POSITION", "OPEN_ORDERS", "EOD_TRADES"):
                try:
                    e.g.gw.send(dict(t="QUERY", what=kind, request_id=rid), timeout=0)
                except Exception as exc:
                    e._audit("close_query_failed", kind=kind, reason=type(exc).__name__)
            return
        req = self.request
        if len(req["rows"]) < 6 and now-req["sent"] < 10:
            return
        self.request = None
        holdings, orders, issues = {}, [], []
        instruments = portfolio.status(e, now, closing=True)
        marks, performance, notes = {}, [], []
        realized, unrealized = defaultdict(float), defaultdict(float)
        fees = dict(actual=0, estimated=0, legacy=False)
        signals, net = 0, 0.0
        for code, info in instruments.items():
            with portfolio.select(e, code):
                h, o, problems = reconcile(e, req["rows"], day)
                holdings.update(h)
                orders.extend(o)
                if e._has_legs() and ("估值不全" in g.mark_note or g.close_day != day):
                    problems.append("估值待确认")
                if g.rebalance:
                    reason = g.tail_warning or g.rebalance.get("wait") or "等待委托终态或执行条件"
                    info.update(unfinished_reason=reason,
                                remaining_positions={k: g.pos[k] for k in
                                                     ("etf_qty", "qty", "contract", "hedge_qty", "hedge_contract")})
                    problems.append("调仓未完成 %s 剩余持仓%s 未保护敞口%s" %
                                    (reason, info["remaining_positions"], info["unprotected"]))
                issues.extend(code + " " + problem for problem in problems)
                info.update(fees=dict(g.fees), marks=dict(g.rest_marks))
                marks.update(g.rest_marks)
                notes.append(code + g.mark_note)
                performance.append(code + " " + e._performance_text(now))
                net += g.realized + g.unrealized
                signals += sum(d == day for d in g.signal_seen.values())
                for key in ("actual", "estimated"):
                    fees[key] += g.fees[key]
                fees["legacy"] |= g.fees["legacy"]
                for leg in g.realized_by_leg:
                    realized[leg] += g.realized_by_leg[leg]
                    unrealized[leg] += g.unrealized_by_leg[leg]
        if not g.gw.alive():
            issues.append("交易适配器心跳异常")
        if not final:
            issues.append("行情待定稿")
        status = "待确认" if issues else "通过"
        report = dict(day=day, strategy_id=e.CFG["strategy_id"], stage=stage, status=status,
                      wall=wall.isoformat(), coverage=coverage, holdings=holdings, orders=orders,
                      issues=issues, marks=marks, fees=fees, instruments=instruments,
                      performance=" | ".join(performance), net=net, mark_note=" ".join(notes),
                      gross=None if fees["legacy"] else net+fees["actual"]+fees["estimated"],
                      realized=dict(realized), unrealized=dict(unrealized), signals=signals,
                      gaps=[x for x in self.gaps if x["start"][:8] == day])
        self.stage = stage
        self.retry = now + (300 if issues else float("inf"))
        self.report_job = self.submit(write_report, self.folder, report, e.CFG["audit_file"] if e.CFG["audit_enabled"] else None)
        e.log("[收盘] %s | 对账%s %s" % (stage, status, "，".join(issues)))
        e._audit("close_report", stage=stage, status=status, issues=issues)

