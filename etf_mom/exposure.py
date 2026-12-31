"""目标敞口决策与成交驱动的调仓。由引擎事件线程串行调用。"""
import datetime
import time
import uuid

from etf_mom import portfolio

LEVELS = (-1, -0.5, 0, 0.5, 1)


def infer(p):
    """仅在接管未记录目标的旧状态时使用。"""
    if p["qty"]:
        return -0.5 if p["tp_done"] else -1
    if (not p["etf_qty"] or p["hedge_done_qty"] >= p["etf_qty"]
            or (p["hedge_qty"] and not p["dir"])):
        return 0
    return 0.5 if p["tp_done"] else 1


def target(g):
    return infer(g.pos) if g.target_exposure is None else g.target_exposure


def locked(p, day):
    if p["etf_day"] and p["etf_day"] < day:
        return 0
    qty = p.get("locked_qty")
    return p["etf_qty"] if qty is None else min(p["etf_qty"], qty)


def roll_day(e, today):
    g = e.g
    if g.rebalance and g.rebalance["day"] != today:
        # 保留已成交的仓位。昨日未成交的开仓意图不能变成今天的新委托。
        g.target_exposure = infer(g.pos) if g.rebalance["stage"] else 0
        g.rebalance = None
    g.pending_minute = g.pending_etf_signal = g.pending_open = g.pending_hedge = None
    g.tail_warning = ""
    if g.pos["etf_qty"] and not g.pos["etf_day"]:
        g.pos["etf_day"] = today
    g.pos["locked_qty"] = locked(g.pos, today)


def per_lot(e, leg, now):
    code = e.g.pos[e.OPTION_LEGS[leg][0]]
    return abs(e._quoted_delta(code, now) or 0) * e._held_multiplier(leg)


def view(e, now):
    g, p = e.g, e.g.pos
    basis = e._equity() * e.settings()["target_notional"]
    px = e._option_etf_px(now)
    frozen = locked(p, g.cur_day)
    shares = p["etf_qty"]
    valid = True
    for leg, (_, key, _) in e.OPTION_LEGS.items():
        if p[key]:
            unit = per_lot(e, leg, now)
            valid = valid and unit > 0
            shares -= unit * p[key]
    actual = (shares * px / basis if valid and px and basis > 0 else
              0.0 if not e._has_legs() else None)
    goal = target(g)
    plan = g.rebalance
    return dict(target=goal, actual=actual, gap=None if actual is None else goal - actual,
                sellable=p["etf_qty"] - frozen, locked=frozen,
                stage=plan["stage"] if plan else None,
                progress=(plan.get("wait") or "执行中") if plan else "空闲")


def report_fields(e, now, snapshot=None):
    v = view(e, now) if snapshot is None else snapshot
    e._audit("exposure", **v)
    actual = "待更新" if v["actual"] is None else f"{v['actual']:+.4f}"
    gap = "待更新" if v["actual"] is None else f"{v['gap']:+.4f}"
    return f"目标 {v['target']:+.2f}", f"实际 {actual}", f"偏差 {gap}"


def report(e, now, snapshot=None):
    return " | ".join(report_fields(e, now, snapshot))


def tail(e, now):
    """交易时钟和实时行情共用一个尾盘入口。委托仍走正常持仓和报价校验。"""
    g, cfg = e.g, e.settings()
    wall = datetime.datetime.fromtimestamp(now, e.MARKET_TZ)
    day = wall.strftime("%Y%m%d")
    if (wall.weekday() >= 5 or e._market_session(wall) != "pm"
            or wall.strftime("%H%M") < cfg["flat_time"]
            or (g.market_calendar and max(g.market_calendar) >= day and day not in g.market_calendar)):
        return
    if g.cur_day != day:
        if (g.cur_day > day or (day not in g.market_calendar
                                and not e._fresh_bar(g.last_quote_ts.get(cfg["etf_code"]), wall))):
            return
        e.each_book(e._roll_book, day, g.cur_day)
        g.cur_day = day
        e._prune_intraday_data(day)
        e.mark_state_dirty()
    if g.tail_day != day:
        e._signal(dict(action="CLOSE", trigger="tail", target=0, reason="尾盘归零",
                       ts=day + cfg["flat_time"]))
    if g.rebalance and g.rebalance["trigger"] == "tail":
        reason = g.rebalance.get("wait", "")
        if g.state_failed:
            reason = "状态写盘失败"
        elif not g.gw or not g.gw.alive():
            reason = "交易网关离线"
        elif (not g.pos_synced or g.restarting_orders or g.ipc_recovery
              or e._has_uncertain_order() or e._review_blocked(tail=True)):
            reason = "持仓或委托待核对"
        elif g.market_required and (not e._market_online() or g.market_transport_fault):
            reason = "行情通道不可用"
        if reason and g.tail_warning != reason:
            e._alert("CRITICAL", "tail_wait_" + cfg["etf_code"], "尾盘未完成：" + reason)
            e._audit("tail_wait", instrument=cfg["etf_code"], reason=reason)
        g.tail_warning = reason


def decide(e, ctx):
    g, cfg, p = e.g, e.settings(), e.g.pos
    now = time.time()
    wall = datetime.datetime.fromtimestamp(now, e.MARKET_TZ)
    day, hhmm = ctx["today"], ctx["hhmm"]
    if (day != g.cur_day or not e._market_session(wall)
            or not e._fresh_bar(ctx.get("ts"), wall)):
        return
    plan = g.rebalance
    if hhmm >= cfg["flat_time"] or wall.strftime("%H%M") >= cfg["flat_time"]:
        tail(e, now)
        advance(e, now)
        return
    guard = g.account_guard
    if guard:
        guard.capture(ctx, now)
    if not g.pos_synced or not ctx.get("features_ready", True):
        return
    if g.last_decision == ctx["ts"]:
        advance(e, now)
        return
    close = ctx["close"]
    current = target(g)
    # 反向计划归零阶段不重复发旧方向的止损。
    active = plan["stage"] if plan else current
    if not plan and not active:
        if g.pending_open:
            active = -1
        elif g.pending_etf_signal:
            active = 1 if g.pending_etf_signal["action"] == "OPEN_LONG" else -1
        else:
            active = next((1 if o["leg"] == "ETF" else -1 for o in e.local_orders().values()
                           if o["leg"] in ("ETF", "OPT") and o["side"] == "BUY"
                           and (o["status"] not in e.ORDER_TERMINAL or e._can_retry(o))), 0)
    decision = (hhmm in cfg["decision_times"] and not ctx.get("exit_only")
                and (not guard or guard.ready(now)))
    up = decision and close > ctx["upper"]
    down = decision and cfg["allow_short"] and close < ctx["lower"] * (1 - cfg["short_buffer_rate"])
    if up and down:
        e._alert("WARNING", "breakout_conflict", "多空突破冲突，归零")
        e._signal(dict(action="CLOSE", trigger="conflict", target=0, reason="多空冲突"))
        return
    direction = 1 if up else -1 if down else 0
    if direction and not ctx.get("index_only") and (
            e._directional_open_block() or g.day_trades >= cfg["max_trades_day"]):
        direction = 0
    if active:
        stop = (close < min(ctx["exit_up"], ctx["vwap"]) if active > 0
                else close > max(ctx["exit_dn"], ctx["vwap"]))
        if stop:
            reverse = direction if direction * active < 0 else 0
            e._signal(dict(action="CLOSE", trigger="line", target=reverse,
                           pair_ts=ctx["ts"] if reverse and ctx.get("index_only") else "",
                           reason="触线先归零再反转" if reverse else "触线止损"))
            return
        if not ctx.get("index_only") and e._has_legs() and abs(active) == 1 and not p["tp_done"] and not plan:
            long = active > 0
            cost = p["etf_px"] if long else portfolio.unit_cost(e, "OPT")
            mark = e._quoted_px(cfg["etf_code"] if long else p["contract"], now)
            actual = view(e, now)["actual"]
            if (cost > 0 and mark > 0 and mark / cost - 1 >= ctx["stop_rate"]
                    and actual is not None and actual * active > 0.5):
                e._signal(dict(action="TP_HALF", frac=0.5, target=active / 2,
                               trigger="tp", reason="阶梯止盈至半仓"))
                return
    if ctx.get("index_only"):
        return
    if direction:
        e._signal(dict(action="OPEN_LONG" if up else "OPEN_SHORT", target=direction,
                       trigger="breakout", reason="突破上界" if up else "跌破下界(含缓冲)"))
        return
    if plan:
        advance(e, now)
    elif (hhmm >= min(cfg["decision_times"]) and g.optimized_day != day
          and e._has_legs() and (p["entry_day"] < day or
                                 p["etf_qty"] > locked(p, day))):
        e._signal(dict(action="CLOSE", trigger="optimize", target=current, reason="跨日持仓优化"))


def start(e, sig):
    g, now = e.g, time.time()
    old = target(g)
    goal = sig.get("target", old / 2 if sig["action"] == "TP_HALF" else 0)
    if goal not in LEVELS or (not g.pos_synced and sig.get("trigger") != "tail"):
        return
    trigger = sig.get("trigger") or ("tp" if sig["action"] == "TP_HALF" else "line")
    if (g.rebalance and g.rebalance["target"] == goal and trigger != "tail"
            and g.rebalance["signal_id"] == sig.get("signal_id")):
        advance(e, now)
        return
    # 反向指令先作为最终目标保存，第一阶段只能执行归零。
    stage = 0 if goal and (old * goal < 0 or trigger == "line") else goal
    g.pending_minute = g.pending_etf_signal = g.pending_open = g.pending_hedge = None
    g.execution_queue.pop(e.settings()["etf_code"], None)
    g.target_exposure = goal
    if trigger == "tail":
        g.tail_day = g.cur_day
    g.rebalance = dict(id=uuid.uuid4().hex, day=g.cur_day, target=goal, stage=stage,
                       previous=old, action=sig["action"], trigger=trigger, reason=sig.get("reason", ""),
                       signal_id=sig.get("signal_id"), wall=sig.get("signal_wall", now),
                       row=sig.get("row"), counted=False, attempts={}, wait="",
                       pair_ts=sig.get("pair_ts", ""))
    if g.account_guard and abs(goal) == 1 and trigger in ("breakout", "line"):
        g.rebalance["levels"] = sig.get("levels") or g.account_guard.thresholds.get(sig.get("signal_id"))
        g.rebalance["recheck"] = bool(sig.get("recheck") or not g.account_guard.ready(now))
    e.mark_state_dirty()
    e._audit("target_start", **view(e, now), trigger=trigger, signal_id=sig.get("signal_id"))
    for oid, order in list(e.local_orders().items()):
        if order["status"] not in e.ORDER_TERMINAL:
            if order["status"] in ("SENT", "ACK", "PARTIAL") and not order.get("recovering"):
                e._request_cancel(oid, order)
        elif e._can_retry(order):
            order["retry_used"] = True
    advance(e, now)


def _wait(e, plan, reason):
    if plan["wait"] != reason:
        plan["wait"] = reason
        e.mark_state_dirty()
        v = view(e, time.time())
        e.log("[调仓等待] %s 目标%+.2f 偏差%s" % (reason, plan["target"], v["gap"]))
        e._audit("target_wait", **v, reason=reason)
        exhausted = "达到上限" in reason
        code = "tail_flat_failed" if exhausted and plan["trigger"] == "tail" else "exposure_wait"
        e._alert("CRITICAL" if exhausted else "WARNING", code, reason, **v)


def _finish(e, plan, now, aborted=""):
    g, p = e.g, e.g.pos
    if aborted:
        if plan["counted"] and plan["stage"] and e._has_legs():
            # 成交部分保持原调仓目标以展示剩余偏差，过期后不再自动追单。
            g.target_exposure = plan["target"]
        else:
            g.target_exposure = plan["previous"] if plan["stage"] and e._has_legs() else 0
        e._alert("WARNING", "target_incomplete", aborted, **view(e, now))
    else:
        goal = plan["target"]
        p["tp_done"] = abs(goal) == 0.5
        p["dir"] = (goal > 0) - (goal < 0)
        p["hedge_done_qty"] = p["etf_qty"] if not goal else 0
        if (g.ctx or {}).get("hhmm", "") >= min(e.settings()["decision_times"]):
            g.optimized_day = g.cur_day
    g.rebalance = g.pending_hedge = None
    p["overnight_exit"] = None
    e.mark_state_dirty()
    v = view(e, now)
    e._audit("target_end", **v, reason=aborted, requested=plan["target"])
    if not aborted and v["gap"] is not None and abs(v["gap"]) > e.settings()["exposure_tolerance"]:
        e._alert("WARNING", "target_residual", "最小交易单位限制，仍有敞口偏差", **v)


def recheck(e, levels, direction, now):
    ctx = e.g.ctx or {}
    wall = datetime.datetime.fromtimestamp(now, e.MARKET_TZ)
    if not levels or not levels.get("ts"):
        return "原决策突破线缺失"
    stamp = ctx.get("ts", "")
    if (not ctx.get("features_ready") or not e._minute_pair_ready() or stamp < levels["ts"]
            or not e._fresh_bar(stamp, wall)):
        return "恢复行情未对齐或已过期"
    close = ctx.get("close", 0)
    limit = levels.get("upper" if direction > 0 else "short")
    if not limit or not 0 < close < float("inf") or not 0 < limit < float("inf"):
        return "突破数据无效"
    if (close - limit) * direction <= 0:
        return "原决策分钟突破已失效"
    return ""


def _open_block(e, plan, now):
    cfg, g = e.settings(), e.g
    wall = datetime.datetime.fromtimestamp(now, e.MARKET_TZ)
    source = datetime.datetime.fromtimestamp(plan["wall"], e.MARKET_TZ)
    if (not 0 <= now - plan["wall"] < cfg["open_retry_sec"]
            or wall.strftime("%H%M") >= cfg["flat_time"]
            or e._market_session(wall) != e._market_session(source) or wall.date() != source.date()):
        return "方向信号已过期"
    if not plan["counted"] and g.day_trades >= cfg["max_trades_day"]:
        return "方向交易次数达上限"
    if plan["target"] < 0 and not cfg["allow_short"]:
        return "禁止做空"
    if g.market_required and e._hist_download_needed():
        return "历史行情不完整"
    if plan.get("recheck"):
        reason = recheck(e, plan.get("levels"), plan["target"], now)
        if reason:
            return reason
    return e._directional_open_block()


def _count(e, plan):
    if not plan["counted"]:
        plan["counted"] = True
        e.g.day_trades += 1
        e.mark_state_dirty()


def record_fill(e, order, day):
    if day != e.g.cur_day:
        return
    plan = e.g.rebalance
    rid = order.get("rebalance_id")
    if not rid:
        if order["side"] == "BUY" and order["leg"] in ("ETF", "OPT"):
            e.g.day_trades += 1
        return
    if order.get("directional") and not any(
            o is not order and o.get("rebalance_id") == rid and o.get("directional")
            and o["filled"] for o in e.local_orders().values()):
        if plan and plan["id"] == rid:
            _count(e, plan)
        else:
            e.g.day_trades += 1


def _contract(e, plan, leg, now):
    p = e.g.pos
    code_key, qty_key, _ = e.OPTION_LEGS[leg]
    hedge = leg == "HEDGE"
    if p[qty_key]:
        row = dict(code=p[code_key], strike=p["hedge_strike" if hedge else "strike"],
                   expiry=p["hedge_expiry" if hedge else "expiry"])
    else:
        month = e._pick_month()
        row = e._pick_contract("P", month)
        if not row:
            e._request_chain("P", month, now)
            return None
    if not hedge:
        plan["row"] = row
    code = row["code"]
    e._sub(code)
    e._option_timing(plan["signal_id"], code, now)
    if not e._quoted_px(code, now) or e._quoted_delta(code, now) is None:
        return None
    return row


def _submit(e, plan, leg, side, qty, now, row=None, release=None, directional=False):
    g, cfg = e.g, e.settings()
    code = row["code"] if row else cfg["etf_code"]
    px = e._option_close_px(code, now) if row else e._etf_close_px(now)
    if not px:
        return _wait(e, plan, "等待有效报价 " + code)
    if directional:
        block = _open_block(e, plan, now)
        if block:
            return _finish(e, plan, now, block)
    legacy = "%s:%s:%s" % (plan["stage"], leg, side)
    key = legacy + ":" + e.contract_identity(code)
    attempts = plan["attempts"].get(key, plan["attempts"].get(legacy, 0))
    if attempts >= cfg["flat_max_tries"]:
        return _wait(e, plan, "调仓重试达到上限 " + key)
    if plan.get("retry_after", 0) > now:
        return
    retry = e._is_retry(plan, leg, side, code)
    pricing = e._order_price(leg, side, code, px, retry, now)
    if not pricing:
        return _wait(e, plan, "等待有效补单参考价 " + code)
    limit = pricing["limit_px"]
    requested = qty
    qty = portfolio.request(e, plan, leg, side, code, limit, qty, now)
    if qty is None:
        return
    if side == "BUY":
        if portfolio.necessary(e, leg, plan) and (qty < requested or
                portfolio.capacity(e, leg, now, plan) + 1e-8 < requested * portfolio.unit(
                    e, leg, limit, e._quote_multiplier(code))):
            if not plan.get("shortfall"):
                plan["shortfall"] = True
                v = view(e, now)
                v["unprotected"] = portfolio.protection(e, now, v)
                e._audit("protection_shortfall", needed=requested, **v)
                e._alert("CRITICAL", "protection_shortfall_" + cfg["etf_code"],
                         cfg["etf_code"] + " 必要保护资金不足，仍有未对冲敞口", needed=requested, **v)
        if not qty:
            return _wait(e, plan, "资金或权利金不足 " + key)
    plan["wait"] = ""
    plan["attempts"][key] = attempts + 1
    action = plan["action"]
    if not plan["stage"]:
        action = "CLOSE"
    elif plan["stage"] and plan["trigger"] == "line":
        action = "OPEN_LONG" if plan["stage"] > 0 else "OPEN_SHORT"
    trigger = "breakout" if directional else plan["trigger"]
    flat_round = None
    if plan["trigger"] == "tail":
        flat_round = plan["id"] + "-" + str(attempts)
    intent = dict(action=action, side=side, leg=leg, contract=code, qty=qty,
                  px=px, equity=e._equity(), ref_px=e._option_etf_px(now) if row else e._etf_px(),
                  reason=plan["reason"],
                  trigger=trigger, signal_id=plan["signal_id"], signal_wall=plan["wall"],
                  strike=(row or {}).get("strike", 0), expiry=(row or {}).get("expiry", ""),
                  delta=e._quoted_delta(code, now) if row else 1.0,
                  overnight_exit_id=release, rebalance_id=plan["id"], directional=directional,
                  flat_round=flat_round, priced_limit=limit, attempt_key=key)
    oid = e.on_intent(intent)
    if not oid:
        # 未下发的委托不消耗重试次数，等待下一次资金、行情或网关更新。
        plan["attempts"][key] = attempts
        plan["retry_after"] = now + cfg["order_query_sec"]
        return _wait(e, plan, "委托受阻，检查报价、资金、限额和持仓归属 " + key)
    if g.orders[oid]["qty"] < requested:
        _wait(e, plan, "资金或权利金限制，部分调仓 " + key)


def _can_transfer(e, n, now):
    """原保护仓随 ETF 卖出转为净空头前，检查方向仓预算与到期日。"""
    p, cfg = e.g.pos, e.settings()
    if not n or (p["qty"] and p["contract"] != p["hedge_contract"]):
        return False
    days = e._days_left(p["hedge_expiry"])
    if 0 <= days < cfg["min_days_expiry"]:
        return False
    cost = portfolio.premium(e, "OPT") + portfolio.premium(e, "HEDGE") * n / p["hedge_qty"]
    notional = (p["qty"] + n) * per_lot(e, "HEDGE", now) * e._option_etf_px(now)
    b = portfolio.budgets(e)[cfg["etf_code"]]
    return (not b["borrowed"] and cost <= b["base"]
            and 0 < notional <= e._equity() * cfg["max_notional_x"])


def _reuse_hedge(e, plan, n, now):
    """卖出现货后，原保护仓中可沿用的部分按原始成本转入方向仓。"""
    p = e.g.pos
    if not _can_transfer(e, n, now) or _open_block(e, plan, now):
        return False
    code = p["hedge_contract"]
    mult = e._held_multiplier("HEDGE")
    hedge_cost = portfolio.premium(e, "HEDGE")
    moved = hedge_cost * n / p["hedge_qty"]
    portfolio.set_premium(e, "OPT", portfolio.premium(e, "OPT") + moved)
    portfolio.set_premium(e, "HEDGE", hedge_cost - moved)
    cost = p["qty"] * p["entry_px"] + n * p["hedge_px"]
    p.update(contract=code, qty=p["qty"] + n, entry_px=cost / (p["qty"] + n),
             volume_multiple=mult, strike=p["hedge_strike"], expiry=p["hedge_expiry"],
             hedge_qty=p["hedge_qty"] - n, entry_day=e.g.cur_day, hedge_done_qty=0)
    e._ledger_set("HEDGE", code, p["hedge_qty"])
    e._ledger_set("OPT", code, p["qty"])
    if not p["hedge_qty"]:
        p.update(hedge_contract="", hedge_px=0.0, hedge_volume_multiple=0, hedge_strike=0.0, hedge_expiry="")
    _count(e, plan)
    e.mark_state_dirty()
    e._audit("hedge_to_direction", contract=code, qty=n, **view(e, now))
    return True


def advance(e, now):
    """每次仅授权一条新委托。已确认的 ETF 分笔成交可同步释放等量保护。"""
    g, cfg, p = e.g, e.settings(), e.g.pos
    plan = g.rebalance
    if (not plan or not g.pos_synced or g.state_failed or g.ipc_recovery or g.restarting_orders
            or e._review_blocked(tail=True) or e._has_uncertain_order()):
        return
    wall = datetime.datetime.fromtimestamp(now, e.MARKET_TZ)
    if (plan["day"] != g.cur_day or g.cur_day != wall.strftime("%Y%m%d")
            or not e._market_session(wall)):
        return
    if wall.strftime("%H%M") >= cfg["flat_time"] and plan["trigger"] != "tail":
        return
    if plan.get("release_id") and e._release_confirmed_hedge(now):
        return
    if e._has_pending():
        # 委托超时、被新目标接替或越过交易时段后，不允许方向单继续等待成交。
        for oid, order in list(e.local_orders().items()):
            if order["status"] not in ("SENT", "ACK", "PARTIAL") or order.get("recovering"):
                continue
            if (order.get("rebalance_id") != plan["id"] or
                    (order.get("directional") and (g.account_guard and not g.account_guard.ready(now)
                                                   or _open_block(e, plan, now)))):
                e._request_cancel(oid, order)
        return
    # 前一轮的成交与撤单已核对，才能为新目标建立解保护额度。
    if not plan.get("release_id"):
        p["overnight_exit"] = None
    for leg, (code, qty, _) in e.OPTION_LEGS.items():
        if p[qty] and e._ownership_blocks(leg, "SELL", p[code]):
            return _wait(e, plan, "等待确认期权归属 " + p[code])
    stage = plan["stage"]
    if (stage and plan["trigger"] in ("breakout", "line") and g.account_guard
            and not g.account_guard.ready(now)):
        plan["recheck"] = True
        if now - plan["wall"] >= cfg["open_retry_sec"]:
            return _finish(e, plan, now, "方向信号已过期")
        return _wait(e, plan, "等待双账户在线及对账通过")
    if stage and not e._minute_pair_ready():
        if plan["trigger"] in ("breakout", "line") and now - plan["wall"] >= cfg["open_retry_sec"]:
            return _finish(e, plan, now, "方向信号已过期")
        return _wait(e, plan, "等待指数与ETF分钟对齐")
    if stage and abs(stage) == 1 and plan["trigger"] in ("breakout", "line"):
        block = _open_block(e, plan, now)
        if block:
            return _finish(e, plan, now, block)
    basis = e._equity() * cfg["target_notional"]
    # 现货首单仍按定稿分钟价，认沽张数及保护需求按实时 ETF 价计算。
    frozen = locked(p, g.cur_day)
    price_for_puts = stage < 0 or (stage == 0 and (frozen or p["hedge_qty"]))
    px = e._option_etf_px(now) if price_for_puts else e._quoted_px(cfg["etf_code"], now)
    if (p["etf_qty"] or stage) and (not px or not basis > 0):
        e._sub(cfg["etf_code"])
        return _wait(e, plan, "等待有效ETF价格及策略资金")
    shares = stage * basis / px if stage else 0
    stock = max(frozen, e._etf_lot(shares))
    tol = cfg["exposure_tolerance"] * basis / px if px else 0
    stock_tol = tol
    held = p["etf_qty"]
    if plan.get("release_id") and p["overnight_exit"]:
        release = p["overnight_exit"]
        if release["etf_start"] - release["etf_sold"] > held:
            return _wait(e, plan, "等待ETF成交核对")
    if not stage and not e._has_legs():
        return _complete_stage(e, plan, now)
    # 无现货的纯平仓不依赖 Delta。其余计算均需要逐腿有效 Delta。
    if not stage and not held:
        leg = "OPT" if p["qty"] else "HEDGE"
        if leg == "HEDGE":
            if not plan.get("release_id"):
                plan["release_id"] = e._start_hedge_release()["id"]
            if not e._release_confirmed_hedge(now):
                if p["overnight_exit"]["attempts"] >= 2:
                    _wait(e, plan, "解除保护重试达到上限")
                elif not e._quoted_px(p["hedge_contract"], now):
                    _wait(e, plan, "等待解除保护所需报价")
            return
        return _submit(e, plan, leg, "SELL", p["qty"], now, {"code": p["contract"]})
    hunit = per_lot(e, "HEDGE", now) if p["hedge_qty"] else 0
    ounit = per_lot(e, "OPT", now) if p["qty"] else 0
    if (p["hedge_qty"] and not hunit) or (p["qty"] and not ounit):
        return _wait(e, plan, "等待持仓认沽实时Delta和乘数")
    for code_key, qty_key, _ in e.OPTION_LEGS.values():
        if p[qty_key] and not e._option_close_px(p[code_key], now):
            return _wait(e, plan, "等待持仓认沽有效报价")
    if stage >= 0 and p["qty"]:
        return _submit(e, plan, "OPT", "SELL", p["qty"], now, {"code": p["contract"]})
    if held > stock and (held - stock > tol or stock == frozen or p["hedge_qty"]):
        sell = held - stock
        if sell != held:
            sell = e._etf_lot(sell)
        if sell:
            if e._etf_can_use() is not None and now - g.broker_pos_at <= 10:
                sell = min(sell, max(0, e._etf_can_use()))
                if sell != held:
                    sell = e._etf_lot(sell)
                if not sell:
                    return _wait(e, plan, "等待券商更新可卖份额")
            keep = 0
            if stage < 0 and p["hedge_qty"]:
                # 预留最终方向仓。若超预算，先按归零路径拆除保护，随后单独申请 OPT。
                spare = max(0, p["hedge_qty"] - e._put_lots(stock, hunit, 1))
                keep = min(spare, e._put_lots(-shares - p["qty"] * ounit, hunit, 1))
                if keep and not _can_transfer(e, keep, now):
                    plan["stage"] = 0
                    e.mark_state_dirty()
                    return advance(e, now)
            if stage <= 0 and p["hedge_qty"] and not plan.get("release_id"):
                release = e._start_hedge_release()
                release["keep"] = keep
                plan["release_id"] = release["id"]
            return _submit(e, plan, "ETF", "SELL", sell, now,
                           release=plan.get("release_id"), directional=bool(keep))
    # 正向目标中的可卖现货先按原规则处理。只在需要计算锁定仓保护时切换价格，
    # 避免解除保护前后使用不同的现货目标份额，反复卖出再买入。
    if stage > 0 and held and (p["hedge_qty"] or frozen > shares):
        live = e._option_etf_px(now)
        if not live:
            return _wait(e, plan, "等待保护所需ETF实时报价")
        shares = stage * basis / live
        tol = cfg["exposure_tolerance"] * basis / live
    protect = max(0, held - max(0, shares))
    hrow = None
    if protect > tol and not hunit:
        hrow = _contract(e, plan, "HEDGE", now)
        if not hrow:
            g.pending_hedge = dict(month=e._pick_month(), contract=(e._pick_contract("P", e._pick_month()) or {}).get("code"))
            return _wait(e, plan, "等待保护合约报价和Delta")
        hunit = abs(e._quoted_delta(hrow["code"], now)) * e._quote_multiplier(hrow["code"])
    g.pending_hedge = None
    hedge = e._put_lots(protect, hunit, 1) if protect else 0
    if (hunit and hedge > p["hedge_qty"] and g.account_guard and not g.account_guard.ready(now)
            and plan["trigger"] in ("line", "tail") and not stage):
        # 单侧掉线时不向上取整穿过净零敞口。
        safe = int(max(0, frozen - p["qty"] * ounit) / hunit)
        if safe < hedge:
            g.account_guard._warn("整张保护将超过已确认现货缺口，限制保护数量")
            hedge = max(p["hedge_qty"], safe)
    excess = p["hedge_qty"] - hedge
    if excess > 0 and stage < 0:
        reuse = min(excess, e._put_lots(held - shares - hedge*hunit - p["qty"]*ounit, hunit, 1))
        if _reuse_hedge(e, plan, reuse, now):
            plan.pop("release_id", None)
            p["overnight_exit"] = None
            return advance(e, now)
    if excess and (not hedge or abs(protect - hunit*p["hedge_qty"]) > tol):
        if excess > 0:
            return _submit(e, plan, "HEDGE", "SELL", excess, now,
                           {"code": p["hedge_contract"]}, directional=stage > 0)
        hrow = hrow or _contract(e, plan, "HEDGE", now)
        if not hrow:
            return _wait(e, plan, "等待保护合约报价")
        return _submit(e, plan, "HEDGE", "BUY", -excess, now, hrow)
    if stock > held and stock - held > stock_tol and e._etf_lot(stock - held):
        if not held:
            e._request_chain("P", e._pick_month())
        return _submit(e, plan, "ETF", "BUY", e._etf_lot(stock - held), now, directional=True)
    if stage < 0:
        need = held - shares - p["hedge_qty"] * hunit
        row = _contract(e, plan, "OPT", now)
        if row is None:
            return _wait(e, plan, "等待方向认沽报价和Delta")
        unit = abs(e._quoted_delta(row["code"], now)) * e._quote_multiplier(row["code"])
        diff = e._put_lots(need, unit, 1) - p["qty"]
        if diff and abs(need - p["qty"] * unit) > tol:
            return _submit(e, plan, "OPT", "BUY" if diff > 0 else "SELL", abs(diff),
                           now, row, directional=diff > 0)
    _complete_stage(e, plan, now)


def _complete_stage(e, plan, now):
    if plan["stage"] != plan["target"]:
        ts = plan.get("pair_ts")
        if ts:
            stamps = [e.g.last_quote_ts.get(e.settings()[k], "") for k in ("index_code", "etf_code")]
            if max(stamps) > ts or now >= plan["wall"] + 60:
                return _finish(e, plan, now, "行情未及时对齐，放弃反转")
            if min(stamps) != ts:
                return _wait(e, plan, "等待同分钟ETF确认反转")
            plan.pop("pair_ts")
        v = view(e, now)
        if v["actual"] is None or abs(v["actual"]) > e.settings()["exposure_tolerance"]:
            return _finish(e, plan, now, "归零偏差超出容差，放弃反转")
        if e.g.account_guard and not e.g.account_guard.ready(now):
            plan["recheck"] = True
            return _wait(e, plan, "等待双账户恢复后复核反转")
        block = _open_block(e, plan, now)
        if block:
            return _finish(e, plan, now, block)
        plan["previous"] = 0
        plan["stage"] = plan["target"]
        plan.pop("release_id", None)
        e.g.pos["overnight_exit"] = None
        e.mark_state_dirty()
        e._audit("target_reverse", **v)
        return advance(e, now)
    _finish(e, plan, now)

