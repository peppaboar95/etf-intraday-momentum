"""快行情、异步 Delta 回报与双市场换档。只用模拟时钟、行情和账户。"""
import asyncio
import datetime
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import engine as e
from etf_mom import exposure, portfolio
from etf_mom.project_config import OPTION_DATA_DEFAULTS, validate_option_data
from tests import test_engine
from tests.test_portfolio import PUT, SH, SZ, heartbeat_columns
from tests.test_safety import fixture


def tick(code, now, px):
    e.on_quote(dict(code=code, source_at=now, price=px, volume_multiple=10000))


def chain(c):
    base = 10000100 if c == SH else 90000100
    return [dict(code=str(base + i) + c[-3:] + 'O', strike=i / 10, expiry='20261223')
            for i in range(50, 71)]


class FastMarketTests(unittest.TestCase):
    def test_dual_flat_warmup_uses_live_prices_without_changing_signal(self):
        with fixture() as (t, g), patch.object(e, '_market_online', return_value=True):
            g.market_required = True
            for c, px in ((SH, 6.2), (SZ, 5.8)):
                with portfolio.select(e, c):
                    g.opt_chains[e._chain_key('P', e._pick_month())] = chain(c)
                    tick(c, t.now, px)
                    self.assertEqual(e._pick_contract('P', e._pick_month())['strike'], px)
                    self.assertEqual(e._etf_px(), 6)
            e.each_book(e._warm_hedge, t.now)
            self.assertEqual(g.subs, {r['code'] for r in chain(SH)[9:16] + chain(SZ)[5:12]})
            self.assertEqual(len(t.messages('SUB')), 2)
            t.now += 1
            tick(SH, t.now, 6.3)
            e.each_book(e._warm_hedge, t.now)
            self.assertEqual(t.messages('SUB')[-1]['codes'], [chain(SH)[16]['code']])
            self.assertFalse(t.messages('ORDER'))

    def test_edge_refresh_throttles_and_rejects_old_day_reply(self):
        with fixture() as (t, g), patch.object(e, '_market_online', return_value=True):
            g.market_required = True
            key = e._chain_key('P', e._pick_month())
            g.opt_chains[key] = chain(SH)
            tick(SH, t.now, 6.9)
            e._warm_hedge(t.now)
            t.now += 1
            e._warm_hedge(t.now)
            first, = t.messages('OPTLIST')
            e.on_optlist(dict(first, err='timeout', rows=[]))
            t.now += 1
            e._warm_hedge(t.now)
            self.assertEqual(len(t.messages('OPTLIST')), 1)
            self.assertEqual(e._pick_contract('P', e._pick_month())['strike'], 6.9)
            t.now += 60
            tick(SH, t.now, 6.9)
            e._warm_hedge(t.now)
            _, second = t.messages('OPTLIST')
            t.now += 86400
            e._warm_hedge(t.now)
            e.on_optlist(dict(second, rows=chain(SH)))
            self.assertNotIn(key, g.opt_chains)
            self.assertNotEqual(g.opt_req[key]['id'], second['request_id'])

    def test_reselect_before_first_fill_and_keep_held_contract(self):
        with fixture() as (t, g):
            rows = chain(SH)
            g.opt_chains[e._chain_key('P', e._pick_month())] = rows
            tick(SH, t.now, 6)
            tick(rows[10]['code'], t.now, .12)
            t.seed_option_delta(rows[10]['code'])
            t.plan(SH, -1)
            self.assertEqual(g.execution_queue[SH]['key'][3], rows[10]['code'])
            t.now += 1
            tick(SH, t.now, 6.6)
            t.flush()
            self.assertFalse(t.messages('ORDER'))
            next_put = rows[16]['code']
            tick(next_put, t.now, .15)
            t.seed_option_delta(next_put)
            exposure.advance(e, t.now)
            t.flush()
            order, = t.messages('ORDER')
            self.assertEqual((order['code'], order['qty']), (next_put, 7))
            t.fill(order['oid'], 7, .15, 'short')
            tick(SH, t.now, 6)
            self.assertEqual(exposure._contract(e, {'signal_id': None}, 'OPT', t.now)['code'], next_put)
            self.assertEqual(len(t.messages('ORDER')), 1)

    def test_pending_open_reselects_when_crossing_strike(self):
        with fixture(False) as (t, g), patch.dict(e.CFG, opt_contract_override={}):
            rows = chain(SH)
            g.opt_chains[e._chain_key('P', e._pick_month())] = rows
            g.last_quote_ts[e.settings()['index_code']] = g.ctx['ts']
            tick(SH, t.now, 6)
            t.bar('1029', close=5800)
            self.assertEqual(g.pending_open['row']['code'], rows[10]['code'])
            t.now += 1
            tick(SH, t.now, 6.21)
            for row in (rows[10], rows[12]):
                tick(row['code'], t.now, .12)
                t.seed_option_delta(row['code'])
                e._poll_pending_open(t.now)
                if row is rows[10]:
                    self.assertFalse(t.messages('ORDER'))
            order, = t.messages('ORDER')
            self.assertEqual(order['code'], rows[12]['code'])

    def test_tick_and_delta_expire_independently_no_live_bar_fallback(self):
        with fixture() as (t, g):
            g.market_required = True
            code = PUT[SH]
            self.assertFalse(e._option_etf_px(t.now))
            self.assertFalse(e._quoted_px(code, t.now))
            tick(SH, t.now, 6)
            tick(code, t.now, .12)
            e.on_greeks(dict(code=code, option_at=t.now, underlying_at=t.now, delta=-.5,
                             option_px=.12, underlying_px=6))
            t.now += 5.1
            self.assertFalse(e._quoted_px(code, t.now))
            self.assertFalse(e._option_etf_px(t.now))
            self.assertEqual(e._quoted_delta(code, t.now), -.5)
            tick(SH, t.now, 6.02)
            self.assertIsNone(e._quoted_delta(code, t.now))
            tick(SH, t.now, 6)
            tick(code, t.now, .125)
            self.assertIsNone(e._quoted_delta(code, t.now))
            t.now += 5
            tick(code, t.now, .12)
            self.assertIsNone(e._quoted_delta(code, t.now))

    def test_live_heartbeat_distinguishes_quote_and_delta_readiness(self):
        with fixture() as (t, g), patch.object(e, '_market_online', return_value=True):
            g.market_required = True
            for c in (SH, SZ):
                tick(c, t.now, 6)
                tick(PUT[c], t.now - 1, .12)
            e._ensure_chain_day(t.now)
            tick(SZ, t.now, 6.1)
            g.option_deltas.pop(e.contract_identity(PUT[SZ]))
            with patch.object(e, 'log') as log, patch.object(e.console_view, 'columns', return_value=110):
                e._heartbeat(t.now)
            _, sh, sz = heartbeat_columns(log.call_args.args[0])
            self.assertIn(PUT[SH] + ' 0.1200 / 1.0s Delta -0.500 / 0.0s', sh)
            self.assertIn(PUT[SZ] + ' 0.1200 / 1.0s Delta 待更新', sz)
            self.assertFalse(t.messages('OPTLIST'))

    def test_preheat_retries_rejected_batch_nonblocking(self):
        with fixture() as (t, g), patch.object(e, '_market_online', return_value=True):
            g.opt_chains[e._chain_key('P', e._pick_month())] = chain(SH)
            g.gw.send.return_value = False
            e._warm_hedge(t.now)
            self.assertEqual(g.gw.send.call_args.kwargs['timeout'], 0)
            self.assertFalse(g.subs)
            g.gw.send.return_value = True
            t.now += e.CFG['order_query_sec'] + 1
            e._warm_hedge(t.now)
            self.assertEqual(len(g.subs), 7)

    def test_limits_validated(self):
        for key, bad in [('preheat_strikes', -1), ('delta_refresh_sec', 0),
                         ('delta_etf_move', float('nan')), ('option_quote_sec', True)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_option_data(dict(OPTION_DATA_DEFAULTS, **{key: bad}))


class AsyncDeltaTests(unittest.TestCase):
    def setUp(self):
        t = self.t = test_engine.MarketPipelineTests()
        self.addCleanup(t.doCleanups)
        t.setUp()
        self.addCleanup(t.feed.close)
        self.etf = SimpleNamespace(last_price=6.)
        self.put = SimpleNamespace(last_price=.12, option_class='PUT', underlying_symbol='SSE.510500')
        t.feed.underlying_quotes['SSE.510500'] = self.etf
        t.feed.quotes[t.CONTRACT] = self.put

    def sample(self, etf_move, put_move, lag):
        t = self.t

        def stamp(at):
            return datetime.datetime.fromtimestamp(at, e.MARKET_TZ).isoformat()

        self.put.datetime = self.etf.datetime = stamp(t.now - lag)

        async def query(symbols, **kw):
            self.put.datetime = self.etf.datetime = stamp(t.now)
            self.put.last_price *= 1 + put_move
            self.etf.last_price *= 1 + etf_move
            return test_engine._TqFrame([SimpleNamespace(instrument_id=symbols[0],
                                                         option_class='PUT', delta=-.52)])
        t.api.query_option_greeks = query
        asyncio.run(t.feed._query_deltas())

    def test_continuous_small_moves_keep_delta_with_original_timestamps(self):
        t = self.t
        t.feed.greeks_poll_after = float('inf')
        for i in range(100):
            t.now += 1
            anchor = self.etf.last_price
            self.sample(.001 * (-1)**i, -.01 * (-1)**i, 1)
            t.feed._poll_greeks(t.now)
            msg, = t.rings['md'].pop_all()
            self.assertEqual(msg['underlying_px'], anchor)
            self.assertEqual((msg['option_at'], msg['underlying_at']), (t.now-1, t.now-1))
            tick(t.ETF, t.now, self.etf.last_price)
            tick(t.CONTRACT, t.now, self.put.last_price)
            e.on_greeks(msg)
            self.assertEqual(e._quoted_delta(t.CONTRACT, t.now), -.52)
        self.assertEqual(t.feed.greek_batches, 100)
        self.assertFalse(t.submitted(t.opt))

    def test_large_moves_or_excessive_lag_rejected(self):
        for args in ((.003, 0, .5), (0, .04, 1), (0, 0, 1.1)):
            with self.subTest(args=args):
                self.sample(*args)
                self.assertFalse(self.t.feed.pending_greeks)
                self.assertEqual(self.t.feed.greek_errors[self.t.CONTRACT], 'input_moved')
        self.sample(.001, .02, 1)
        self.assertIn(self.t.CONTRACT, self.t.feed.pending_greeks)
