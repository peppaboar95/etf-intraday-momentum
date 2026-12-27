"""首单沿用固定偏移，补单按盘口和动态滑点边界定价。"""
import math
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR


def _positive(value):
    return value if type(value) in (float, int) and 0 < value < math.inf else 0


def price(cfg, leg, side, ref, retry, book, now):
    """ref 的交易时段及有效期由引擎核验。盘口缺失时仍可计算边界。"""
    if not _positive(ref):
        return None
    buying = side == "BUY"
    stock = leg == "ETF"
    slip = cfg["etf_slip_pct" if stock else "opt_slip_pct"]
    digits = 3 if stock else 4
    if not retry or not cfg["retry_opponent_price"]:
        limit = round(ref * (1 + slip if buying else 1 - slip), digits)
        return dict(ref=ref, limit_px=limit, slip=slip, reason="固定偏移") if _positive(limit) else None

    tick = Decimal(str(_positive(book.get("price_tick")) or (0.001 if stock else 0.0001)))
    offset = Decimal(str(slip))
    raw = Decimal(str(ref)) * (1 + offset if buying else 1 - offset)
    rounding = ROUND_FLOOR if buying else ROUND_CEILING
    boundary = (raw / tick).to_integral_value(rounding=rounding) * tick
    if not _positive(float(boundary)):
        return None
    bid, ask = (_positive(book.get(k)) for k in ("bid_price1", "ask_price1"))
    opponent = ask if buying else bid
    size = _positive(book.get("ask_volume1" if buying else "bid_volume1"))
    source = _positive(book.get("source_at"))
    limit = boundary
    if not source or not 0 <= now - source <= cfg["order_book_max_age"]:
        reason = "盘口过期" if source else "缺少盘口"
    elif bid and ask and bid >= ask:
        reason = "盘口交叉"
    elif not opponent or not size:
        reason = "缺少有效对手盘"
    else:
        other = Decimal(str(opponent))
        try:
            if other % tick:
                reason = "对手价不在价位上"
            else:
                limit = min(other, boundary) if buying else max(other, boundary)
                reason = "对手价" if limit == other else ("上限保护" if buying else "下限保护")
        except InvalidOperation:
            # 部分行情源使用极大浮点数标记空档，超出十进制取余精度。
            reason = "对手价异常"
    return dict(ref=ref, bid_price1=bid, ask_price1=ask, source_at=source, opponent_volume=size,
                price_tick=float(tick), slip=slip, boundary=float(boundary), limit_px=float(limit),
                reason=reason)
