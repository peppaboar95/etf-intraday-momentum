"""逐笔费用只随已确认成交入账。成交价和持仓成本始终保留原值。"""
import math
from decimal import Decimal, ROUND_HALF_UP


AMOUNT_TOLERANCE = Decimal("0.005")


def empty():
    return {"actual": 0.0, "estimated": 0.0, "legacy": False}


def estimate(cfg, leg, qty, price):
    return qty * (price * cfg["etf_commission_rate"] if leg == "ETF" else cfg["opt_commission"])


def actual(msg):
    value = msg.get("fee")
    if (msg.get("deal_id") and msg.get("fee_source") in ("m_dCommission", "m_dComission")
            and type(value) in (int, float) and 0 < value < math.inf):
        return value


def normalized_price(order, value):
    tick = Decimal("0.001" if order["leg"] == "ETF" else "0.0001")
    return Decimal(str(value)).quantize(tick, rounding=ROUND_HALF_UP)


def differences(order, msg, *, closing=False):
    """按成交编号比较原始证据。金额使用成交乘数，不套用后来的调整乘数。"""
    key = str(msg["deal_id"])
    local = order.get("fill_fees", {}).get(key)
    diffs = []

    def compare(field, ours, theirs, tolerance=0):
        if ours == theirs:
            return
        delta = None
        if type(ours) in (int, float) and type(theirs) in (int, float):
            delta = round(theirs - ours, 10)
            if abs(delta) < tolerance:
                return
        diffs.append(dict(field=field, local=ours, broker=theirs, delta=delta))

    if msg.get("side"):
        compare("方向", order["side"], msg["side"])
    if not local or local.get("inferred"):
        if closing:
            compare("逐笔证据", None, "无法完整核验")
        return diffs
    compare("数量", local["qty"], msg.get("qty"))
    price = msg.get("price")
    if type(price) not in (int, float) or not 0 < price < math.inf:
        compare("价格", local["price"], None)
        return diffs
    ours = normalized_price(order, local["price"])
    theirs = normalized_price(order, price)
    compare("价格", float(ours), float(theirs))
    mult = local.get("multiple") or (1 if order["leg"] == "ETF" else order.get("volume_multiple"))
    if mult and type(msg.get("qty")) is int:
        mult = Decimal(str(mult))
        if "amount" not in msg:
            # 旧回报没有独立金额证据，沿用双方按报价精度推算的口径。
            amount = ours * local["qty"] * mult
            broker = theirs * msg["qty"] * mult
        else:
            # 成交均价可能跨多个价位。核金额须先乘完整均价，不能使用核价时的舍入值。
            amount = Decimal(str(local["price"])) * local["qty"] * mult
            value = msg["amount"]
            broker = (Decimal(str(value)) if type(value) in (int, float)
                      and math.isfinite(value) else None)
        if broker is None:
            compare("金额", float(amount), None)
        else:
            # 沿用差额的十位小数精度，消除浮点均价还原时的尾差。
            delta = round(broker - amount, 10)
            if abs(delta) >= AMOUNT_TOLERANCE:
                diffs.append(dict(field="金额", local=float(amount), broker=float(broker),
                                  delta=float(delta)))
    elif closing:
        compare("成交乘数", None, "无法完整核验")
    if closing and msg.get("fee"):
        compare("手续费", local["fee"], msg["fee"], .005)
    return diffs


def book(engine, order, msg, qty, price):
    fee = actual(msg)
    kind = "estimated" if fee is None else "actual"
    if fee is None:
        fee = estimate(engine.settings(), order["leg"], qty, price)
    engine.g.fees[kind] += fee
    if msg.get("deal_id"):
        order.setdefault("fill_fees", {})[str(msg["deal_id"])] = {
            "qty": qty, "price": price, "fee": fee, "kind": kind,
            "multiple": 1 if order["leg"] == "ETF" else order["volume_multiple"]}
    return fee, kind


def correct(engine, order, msg, qty, price):
    g = engine.g
    fee = actual(msg)
    row = order.get("fill_fees", {}).get(str(msg["deal_id"]))
    if (fee is None or not row or row["kind"] != "estimated"
            or row["qty"] != qty or normalized_price(order, row["price"]) != normalized_price(order, price)):
        return
    diff = row["fee"] - fee
    g.fees["estimated"] -= row["fee"]
    g.fees["actual"] += fee
    row.update(fee=fee, kind="actual")
    g.realized += diff
    g.realized_by_leg[order["leg"]] += diff
    if order["day"] <= g.close_day:
        g.close_pnl += diff
    if engine.settings().get("strategy_capital") and order["day"] < g.day_start_equity_day:
        g.day_start_equity += diff
    engine.mark_state_dirty()
    engine._audit("fee_corrected", oid=msg["oid"], deal_id=msg["deal_id"], fee=fee, pnl_delta=diff)


def restore(engine, snap, state):
    saved = snap.get("fees")
    if saved is not None:
        state["fees"] = dict(saved)
        return
    fees = state["fees"] = empty()
    p = state["pos"]
    # 已平仓的旧记录已按旧规则扣费，不能重算。只补可归属的在持买入费用。
    fees["legacy"] = bool(state["trades"] or state["realized"])
    for leg, code, qty, price in (
            ("ETF", engine.settings()["etf_code"], p["etf_qty"], p["etf_px"]),
            ("OPT", p["contract"], p["qty"], p["entry_px"]),
            ("HEDGE", p["hedge_contract"], p["hedge_qty"], p["hedge_px"])):
        if not qty:
            continue
        buys = [o for o in state["orders"].values() if o.get("side") == "BUY"
                and o.get("leg") == leg and o.get("contract") == code and o.get("filled", 0)
                and o.get("day", "") >= (p["etf_day"] if leg == "ETF" else p["entry_day"])]
        if not price or sum(o["filled"] for o in buys) != qty:
            fees["legacy"] = True
            continue
        for o in buys:
            cost = estimate(engine.settings(), leg, o["filled"], price)
            fees["estimated"] += cost
            state["realized"] -= cost
            state["realized_by_leg"][leg] -= cost
            if o["day"] <= state["close_day"]:
                state["close_pnl"] -= cost
            if engine.settings().get("strategy_capital") and o["day"] < state["day_start_equity_day"]:
                state["day_start_equity"] -= cost
            if len(buys) == len(o.get("deal_ids", ())) == 1:
                key = str(next(iter(o["deal_ids"])))
                o["fill_fees"] = {key: dict(qty=qty, price=price, fee=cost, kind="estimated", inferred=True)}
