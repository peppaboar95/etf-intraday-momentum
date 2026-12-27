"""单线程事件循环内切换标的账本。账户、行情缓存、订单表和写盘器全局共享。"""
from collections import ChainMap
from contextlib import contextmanager
from copy import deepcopy
import math
import re

PERSIST = """pos ledger day_trades flat_tries realized realized_by_leg fees rest_marks close_day
close_pnl signal_seen day_start_equity day_start_equity_day trades target_exposure rebalance
optimized_day tail_day last_decision fill_conflicts""".split()
LOCAL = PERSIST + """ctx pending_minute mark_missing tail_warning hist_download_day last_decision_bar vwap_progress index_history_key
sigma_map stop_rate _pc_day _prev_close _sigma_keys pending_open last_chain_signal_ts
pending_hedge pending_etf_signal warm_at attr unrealized_by_leg unrealized last_fill_ts
_drift_etf mark_note _warmup_warn_at last_decision_lag _decision_lag_warn_at _last_stale_warn""".split()


def _field(name):
    def get(g):
        try:
            return vars(g).get('_current', vars(g))[name]
        except KeyError:
            raise AttributeError(name) from None

    def set_value(g, value):
        vars(g).get('_current', vars(g))[name] = value
    return property(get, set_value)


class BookFields:
    pass


for field in LOCAL:
    setattr(BookFields, field, _field(field))


def enabled(cfg):
    rows = cfg.get('instruments', [])
    if not isinstance(rows, list):
        raise ValueError('instruments 必须是列表')
    seen, active = set(), []
    for row in rows:
        if not isinstance(row, dict) or type(row.get('enabled', True)) is not bool:
            raise ValueError('标的配置格式错误')
        if not row.get('enabled', True):
            continue
        if set(row) - {'enabled', 'name', 'index_code', 'etf_code', 'opt_underlying',
                       'priority', 'strategy_capital'}:
            raise ValueError('未知标的配置字段')
        for key in ('index_code', 'etf_code'):
            code = row.get(key)
            if not isinstance(code, str) or not re.fullmatch(r'\d{6}\.(SH|SZ)', code) or code in seen:
                raise ValueError('标的代码无效或重复 ' + key)
            seen.add(code)
        cap = row.get('strategy_capital')
        if (row['etf_code'] != row.get('opt_underlying') or type(cap) not in (int, float)
                or not 0 < cap < math.inf or type(row.get('priority')) is not int or row['priority'] < 1):
            raise ValueError('标的资金、期权标的或优先级错误')
        active.append(row)
    if rows and not active:
        raise ValueError('未启用交易标的')
    return active


def initialize(e):
    g = e.g
    g.books, g.routes, g.execution_queue, g.grant = {}, {}, {}, None
    for row in enabled(e.CFG):
        code = row['etf_code']
        g.books[code] = {k: deepcopy(vars(g)[k]) for k in LOCAL if k in vars(g)}
        g.books[code]['settings'] = ChainMap(row, e.CFG)
        g.routes[row['index_code']] = g.routes[code] = code
    if g.books:
        g._current = next(iter(g.books.values()))


def codes(e):
    return getattr(e.g, 'books', {}) or (e.CFG['etf_code'],)


@contextmanager
def select(e, code):
    if not getattr(e.g, 'books', None):
        yield
        return
    old = e.g._current
    e.g._current = e.g.books[code]
    try:
        yield
    finally:
        e.g._current = old


def each(e, fn, *args):
    results = []
    for code in codes(e):
        with select(e, code):
            results.append(fn(*args))
    return results


def matches(e, code, leg, contract):
    if leg == 'ETF':
        return contract == code
    return (leg in e.OPTION_LEGS and e._is_option_code(contract)
            and e.contract_identity(contract).endswith(code[-3:]))


def unit(e, leg, limit, multiple):
    if leg == 'ETF':
        return limit * (1 + e.CFG['etf_commission_rate'])
    return limit * multiple + e.CFG['opt_commission']


def reserved(e, order):
    if order['status'] in e.ORDER_TERMINAL or order.get('side') != 'BUY':
        return 0
    left = order['qty'] - order['filled']
    if left <= 0:
        return 0
    mult = order.get('volume_multiple') or e._quote_multiplier(order['contract'])
    if not order.get('px') or (order['leg'] != 'ETF' and not mult):
        return math.inf
    return left * unit(e, order['leg'], order['px'], mult)


def cash(e, profile, now):
    acct = e.g.accts[profile]
    if ('refresh_after' in acct or acct.get('day') != e._market_day(now)
            or not 0 <= now - acct.get('received', 0) <= 10):
        return 0
    covered = acct.get('broker_frozen', ())
    pending = sum(reserved(e, o) for oid, o in e.g.orders.items()
                  if o.get('profile') == profile and oid not in covered)
    free = acct['available'] - acct.get('spent_since_snapshot', 0) - pending
    return free if 0 < free < math.inf else 0


def record_cash_fill(e, oid, order, principal, fee):
    """共享账户按逐笔成交暂扣。卖出只用于解释余额净变动，不提前增加购买力。"""
    account = e.g.accts[order['profile']]
    if not account.get('day') or order.get('day') != account['day']:
        return
    if order['side'] == 'BUY':
        if oid in account.get('broker_frozen', ()):
            return
        account.setdefault('cash_anchor', account['available'])
        account['spent_since_snapshot'] = account.get('spent_since_snapshot', 0) + principal + fee
        account['buy_principal'] = account.get('buy_principal', 0) + principal
    elif order['side'] == 'SELL':
        account['sale_proceeds'] = account.get('sale_proceeds', 0) + principal
        account['sale_fees'] = account.get('sale_fees', 0) + fee
    else:
        return
    account['cash_fill_at'] = e.time.time()


def reconcile_cash(e, profile, account):
    """QMT 采样时间可能比实际余额更新快。只用已观察到的余额变化抵扣占用。"""
    previous = e.g.accts.get(profile, {})
    if previous.get('day') != account['day']:
        return
    active = {oid: o for oid, o in e.g.orders.items()
              if o.get('profile') == profile and o.get('side') == 'BUY'
              and o['status'] not in e.ORDER_TERMINAL}
    covered = set(previous.get('broker_frozen', ())).intersection(active)
    account['broker_frozen'] = covered
    anchor = previous.get('cash_anchor', previous['available'])
    drop = anchor - account['available']
    spent = previous.get('spent_since_snapshot', 0)
    if spent:
        # 同一批买卖可能合并到账。手续费另记，余额完全未变不能证明已扣款。
        net = previous['buy_principal'] - previous.get('sale_proceeds', 0)
        fees = spent - previous['buy_principal'] + previous.get('sale_fees', 0)
        reflected = (drop + .005 >= previous['buy_principal']
                     or net > 0 and drop > 0 and drop + .005 >= net
                     or net <= 0 and drop != 0 and net - .005 <= drop <= net + fees + .005)
        if account['received'] <= previous['cash_fill_at'] or not reflected:
            for key in ('cash_anchor', 'cash_fill_at', 'spent_since_snapshot',
                        'buy_principal', 'sale_proceeds', 'sale_fees'):
                if key in previous:
                    account[key] = previous[key]
            return
        drop -= previous['buy_principal']
    elif not drop and previous.get('sale_proceeds'):
        for key in ('sale_proceeds', 'sale_fees', 'cash_fill_at'):
            account[key] = previous[key]
    # 仅收到委托回报不代表资金缓存已冻结；未证实的在途买单仍逐笔预留。
    candidates = {oid for oid, o in active.items() if oid not in covered
                  and o.get('broker_seen_at', math.inf) < account['received']}
    if candidates and drop + .005 >= sum(reserved(e, active[oid]) for oid in candidates):
        covered.update(candidates)


def premium(e, leg):
    """剩余买入成本。旧快照以持仓均价和已保存的乘数还原。"""
    p = e.g.pos
    _, qty, px = e.OPTION_LEGS[leg]
    if not p[qty]:
        return 0.0
    mult = p.get(e.POSITION_MULTIPLIER[leg]) or e._held_multiplier(leg)
    cost = p.get('premium_cost', {}).get(leg, p[qty] * p[px] * mult)
    return cost if 0 < cost < math.inf else math.inf


def set_premium(e, leg, amount):
    costs = e.g.pos.setdefault('premium_cost', {})
    if 0 < amount < math.inf:
        costs[leg] = amount
    else:
        costs.pop(leg, None)


def unit_cost(e, leg):
    """按当前合约单位折算持仓成本，保留成交原始价格。"""
    p = e.g.pos
    qty = p[e.OPTION_LEGS[leg][1]]
    scale = qty * e._held_multiplier(leg)
    cost = premium(e, leg)
    return cost / scale if scale and math.isfinite(cost) else 0.0


def _usage(e):
    base = round(e._equity() * (1 - e.settings()['target_notional']), 2)
    costs = {leg: premium(e, leg) for leg in e.OPTION_LEGS}
    frozen = sum(reserved(e, o) for o in e.local_orders().values() if o.get('profile') == 'opt')
    used = sum(costs.values()) + frozen
    return dict(base=base, direction=costs['OPT'], hedge=costs['HEDGE'], reserved=frozen,
                used=used, own=max(0, base-used), borrowed=max(0, used-base))


def budgets(e):
    rows = dict(zip(codes(e), each(e, _usage, e)))
    left = max(0, sum(r['base'] - r['used'] for r in rows.values()))
    borrowed = sum(r['borrowed'] for r in rows.values())
    for r in rows.values():
        r['lent'] = min(r['own'], borrowed)
        borrowed -= r['lent']
        r['remaining'] = left
        r['direction_available'] = min(left, r['own'])
    return rows


def display_budgets(e):
    # 未能确认剩余成本时拒绝新增期权，并用 null 表示金额待核。
    return {code: {k: v if math.isfinite(v) else None for k, v in row.items()}
            for code, row in budgets(e).items()}


def necessary(e, leg, plan):
    return bool(leg == 'HEDGE' and plan and plan['stage'] == 0
                and (plan['trigger'] in ('line', 'tail') or
                     (plan['trigger'] == 'breakout' and plan['previous'] * plan['target'] < 0)))


def capacity(e, leg, now, plan):
    if leg == 'ETF':
        return cash(e, 'stk', now)
    b = budgets(e)[e.settings()['etf_code']]
    borrow = necessary(e, leg, plan) and e.CFG['allow_hedge_budget_borrow']
    return min(cash(e, 'opt', now), b['remaining'] if borrow else b['direction_available'])


def allocate(requests, available, priority=False):
    """按限价含费的整手/整张分配。比例模式先向下取整，再按小数余量分配。"""
    ordered = sorted(requests, key=lambda r: (r['priority'], r['code']))
    demand = sum(r['lots'] * r['unit'] for r in ordered)
    factor = min(1, available / demand) if demand else 0
    result = {r['code']: 0 for r in ordered}
    if not priority:
        for r in ordered:
            count = int(r['lots'] * factor)
            result[r['code']] = count
            available -= count * r['unit']
        ordered.sort(key=lambda r: -(r['lots'] * factor - result[r['code']]))
        for r in ordered:
            if result[r['code']] < r['lots'] and available + 1e-8 >= r['unit']:
                result[r['code']] += 1
                available -= r['unit']
    for r in ordered:
        count = min(r['lots'] - result[r['code']], max(0, int((available + 1e-8) / r['unit'])))
        result[r['code']] += count
        available -= count * r['unit']
    return result


def request(e, plan, leg, side, contract, limit, qty, now):
    g, cfg = e.g, e.settings()
    selling = side == 'SELL'
    if len(codes(e)) < 2 or (selling and not plan['stage']):
        return qty
    code = cfg['etf_code']
    stock = leg == 'ETF'
    lot = 100 if stock and not selling else 1
    mult = 1 if stock or selling else e._quote_multiplier(contract)
    if not mult or limit <= 0:
        return None
    cost = 0 if selling else unit(e, leg, limit, mult) * lot
    key = (code, plan['id'], leg, contract, cost, side, limit, plan['stage'])
    if g.grant and g.grant[0] == key:
        return min(qty, g.grant[1] * lot)
    prior = g.execution_queue.get(code)
    first = prior['first'] if prior and prior['key'][1] == plan['id'] else now
    rank = 0 if necessary(e, leg, plan) else 1 if selling or leg == 'HEDGE' else 2
    profile = 'sell' if selling else 'stk' if stock else 'opt'
    g.execution_queue[code] = dict(code=code, key=key, first=first, rank=rank, leg=leg,
                             priority=cfg['priority'], lots=qty // lot, unit=cost,
                             stamp=(g.ctx or {}).get('ts'), profile=profile)
    return None


def _eligible(e, r):
    plan = e.g.rebalance
    return not e._review_blocked(tail=True) and plan and plan['id'] == r['key'][1] and not e._has_pending()


def flush(e, now):
    """只给当前计划一次性授权。重新计算差额、报价及风控后才能下单。"""
    g = e.g
    queue = getattr(g, 'execution_queue', None)
    if not queue or g.grant:
        return
    for code, r in list(queue.items()):
        with select(e, code):
            if not _eligible(e, r):
                del queue[code]
    if not queue:
        return
    oldest = min(queue.values(), key=lambda r: r['first'])
    stamp = oldest['stamp']
    if now - oldest['first'] < 2 and any(
            (book['ctx'] or {}).get('ts') != stamp or
            (code not in queue and (book['rebalance'] or book['pending_etf_signal'] or book['pending_open']))
            for code, book in g.books.items()):
        return
    for rank, profile in ((0, 'opt'), (1, 'sell'), (1, 'opt'), (2, 'stk'), (2, 'opt')):
        group = [r for r in queue.values() if r['rank'] == rank and r['profile'] == profile]
        if not group:
            continue
        free = cash(e, profile, now) if profile != 'sell' else 0
        if profile == 'opt':
            b = budgets(e)
            free = min(free, next(iter(b.values()))['remaining'])
            if rank or not e.CFG['allow_hedge_budget_borrow']:
                for r in group:
                    r['lots'] = min(r['lots'], int((b[r['code']]['own'] + 1e-8) / r['unit']))
        if profile == 'sell':
            grants = {r['code']: r['lots'] for r in group}
        else:
            grants = allocate(group, free, profile == 'stk' and e.CFG['stock_allocation_mode'] == 'priority')
        for r in sorted(group, key=lambda r: r['priority']):
            code = r['code']
            del queue[code]
            with select(e, code):
                if not _eligible(e, r):
                    continue
                g.grant = (r['key'], grants[code])
                try:
                    e.exposure.advance(e, now)
                finally:
                    g.grant = None


def protection(e, now, v):
    p = e.g.pos
    goal = v['stage'] if v['stage'] is not None else v['target']
    if not p['etf_qty']:
        return 0.0
    px = e._option_etf_px(now)
    basis = e._equity() * e.settings()['target_notional']
    unit = e.exposure.per_lot(e, 'HEDGE', now) if p['hedge_qty'] else 0
    if not px or not basis or (p['hedge_qty'] and not unit):
        return None
    return max(0, (p['etf_qty'] - p['hedge_qty'] * unit) * px / basis - max(0, goal))


def observe(e, now):
    # 仅用于盘后报告。盘中下单仍须通过实时双时间戳校验。
    if not getattr(e.g, 'books', None):
        return
    v = e.exposure.view(e, now)
    if v['actual'] is not None:
        p = e.g.pos
        e.g._current['observation'] = dict(at=now, day=e.g.cur_day, actual=v['actual'],
            gap=protection(e, now, v), target=v['target'], stage=v['stage'],
            holdings=(p['etf_qty'], p['qty'], p['hedge_qty'], p['contract'], p['hedge_contract']))


def status(e, now, closing=False):
    b = display_budgets(e)
    for code, row in b.items():
        with select(e, code):
            v = e.exposure.view(e, now)
            gap = protection(e, now, v)
            last = getattr(e.g, '_current', {}).get('observation')
            p = e.g.pos
            if (closing and last and last['day'] == e._market_day(now)
                    and (last['target'], last['stage']) == (v['target'], v['stage'])
                    and last['holdings'] == (p['etf_qty'], p['qty'], p['hedge_qty'],
                                             p['contract'], p['hedge_contract'])):
                row['observed_at'] = last['at']
                v.update(actual=last['actual'], gap=v['target']-last['actual'])
                gap = last['gap']
            row.update(exposure=v, unprotected=gap, trades=e.g.day_trades,
                       realized=e.g.realized, unrealized=e.g.unrealized)
    return b
