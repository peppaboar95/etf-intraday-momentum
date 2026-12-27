"""交易安全回归。使用模拟网关、模拟时钟和临时快照。"""
import json
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import engine as e
from etf_mom import exposure, operations
from etf_mom import portfolio as pf
from tests import test_exposure
from tests import test_portfolio as tp


@contextmanager
def fixture(dual=True):
    t = tp.PortfolioTests() if dual else test_exposure.TargetTests()
    try:
        t.setUp()
        yield t, t.g
        t.assertEqual(t.g.bus.error_count, 0)
    finally:
        t.doCleanups()


def bar(code, ts, px):
    e.on_bar(dict(code=code, ts=ts, o=px, h=px, l=px, c=px, v=100))


def warm_index(g, etf):
    # 固定已预热的历史波动率，隔离当日两个实时事件的先后顺序。
    index = tp.INDEX[etf]
    g.last_quote_ts[index] = g.cur_day + '1028'
    g.last_quote_ts[etf] = g.cur_day + '1028'
    g.index_history_key = (g.cur_day, g.index_history_revision)
    g.sigma_map = {'1029': .01}
    g.stop_rate = .02
    e._store_bar(index, (g.cur_day + '0931', 6000, 6000, 6000, 6000, 100), True)


class SafetyChecks(unittest.TestCase):
    def test_loss_gate_uses_latest_mark(self):
        with fixture() as (t, g), pf.select(e, tp.SZ):
            t.seed(tp.SZ, 1)
            warm_index(g, tp.SZ)
            g.day_start_equity_day, g.day_start_equity = g.cur_day, 300000
            e._refresh_unrealized()
            bar(tp.SZ, g.cur_day+'1029', 5.7)
            bar(tp.INDEX[tp.SZ], g.cur_day+'1029', 6200)
            t.flush()
            e._refresh_unrealized()
            self.assertAlmostEqual(g.unrealized, -12000)
            self.assertTrue(e._daily_loss_breached())
            self.assertFalse(t.messages('ORDER'))

    def test_take_profit_independent_of_arrival_order(self):
        def run(index_first):
            with fixture() as (t, g):
                t.seed(tp.SH, 1)
                warm_index(g, tp.SH)
                g.last_px[tp.SH] = 6.18
                events = [(tp.INDEX[tp.SH], 6000), (tp.SH, 6.)]
                for code, px in events if index_first else reversed(events):
                    bar(code, g.cur_day+'1029', px)
                t.flush()
                return [(o['side'], o['kind'], o['qty']) for o in t.messages('ORDER')]
        self.assertEqual(run(True), [])
        self.assertEqual(run(False), [])

    def test_paired_bar_expires_and_cannot_replay(self):
        for expiry in ('time', 'new_minute'):
            with self.subTest(expiry=expiry), fixture() as (t, g):
                warm_index(g, tp.SH)
                bar(tp.INDEX[tp.SH], g.cur_day+'1029', 6200)
                self.assertIsNotNone(g.pending_minute)
                with patch.object(e, '_alert') as alert:
                    if expiry == 'time':
                        t.now += 60
                        e.on_tick(None)
                    else:
                        t.now += 56
                        bar(tp.INDEX[tp.SH], g.cur_day+'1030', 6000)
                    self.assertTrue(any('minute_expired' in c.args[1] for c in alert.call_args_list))
                bar(tp.SH, g.cur_day+'1029', 6.)
                t.flush()
                self.assertFalse(t.messages('ORDER'))
                self.assertFalse(g.signal_seen)

    def test_wait_does_not_extend_deadline_or_repeat_signal(self):
        with fixture() as (t, g):
            warm_index(g, tp.SH)
            start = t.now
            bar(tp.INDEX[tp.SH], g.cur_day+'1029', 6200)
            self.assertIsNotNone(g.pending_minute)
            with pf.select(e, tp.SZ):
                self.assertIsNone(g.pending_minute)
            t.now += 30
            t.update_accounts()
            for _ in range(2):
                bar(tp.SH, g.cur_day+'1029', 6.)
                bar(tp.INDEX[tp.SH], g.cur_day+'1029', 6200)
            t.flush()
            order, = g.orders.values()
            self.assertEqual(order['signal_wall'], start)
            self.assertEqual(len(g.signal_seen), 1)

    def test_index_stop_before_pair_then_delayed_fill_reverses_once(self):
        with fixture() as (t, g):
            warm_index(g, tp.SH)
            t.seed(tp.SH, 1)
            bar(tp.INDEX[tp.SH], g.cur_day+'1029', 5800)
            t.flush()
            hedge, = t.messages('ORDER')
            self.assertEqual(hedge['kind'], 'HEDGE')
            self.assertTrue(g.rebalance.get('pair_ts'))
            bar(tp.SH, g.cur_day+'1029', 6.)
            self.assertFalse(g.rebalance.get('pair_ts'))
            t.now += 65
            t.update_accounts()
            t.seed_option_delta(tp.PUT[tp.SH])
            t.fill(hedge['oid'], hedge['qty'], .12, 'protect')
            t.flush()
            self.assertEqual([m['kind'] for m in t.messages('ORDER')], ['HEDGE', 'OPT'])

    def test_lunch_drops_pending_decision_without_replay(self):
        with fixture() as (t, g):
            warm_index(g, tp.SH)
            t.now += 3600
            bar(tp.INDEX[tp.SH], g.cur_day+'1129', 6200)
            self.assertIsNotNone(g.pending_minute)
            t.now += 55
            e.on_tick(None)
            self.assertIsNone(g.pending_minute)
            bar(tp.SH, g.cur_day+'1129', 6.)
            self.assertFalse(t.messages('ORDER'))

    def test_opening_loss_and_missing_quote_block_only_direction(self):
        with fixture(False) as (t, g):
            t.seed(1)
            g.day_start_equity_day, g.day_start_equity = g.cur_day, 300000
            g.last_px.pop(t.ETF)
            self.assertIn("估值不全", e._directional_open_block())
            g.last_px[t.ETF] = 5.7
            with patch.object(e, '_audit') as audit:
                self.assertIn("熔断", e._directional_open_block())
                self.assertAlmostEqual(audit.call_args.kwargs['loss_rate'], .04)
            exposure.start(e, dict(action='CLOSE', trigger='line', target=0))
            self.assertEqual(t.messages('ORDER')[0]['kind'], 'HEDGE')

    def test_unreadable_snapshot_cannot_authorize_fresh_entry(self):
        with fixture() as (t, g), tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'broken.json'
            path.write_text('{', encoding='utf8')
            with patch.dict(e.CFG, persist=True, state_file=str(path),
                            history_file=str(Path(tmp) / 'history.json')):
                with self.assertRaisesRegex(RuntimeError, 'broken.json'):
                    e.bootstrap()
                self.assertEqual(path.read_bytes(), b'{')
                self.assertFalse(e.save_state(force=True))
                self.assertEqual(path.read_bytes(), b'{')

    def test_tail_arms_without_new_index_bar(self):
        with fixture(False) as (t, g):
            t.seed(1)
            t.bar('1454', send=False)
            t.now += 60
            t.update_accounts()
            t.seed_option_delta(t.PUT)
            bar(t.ETF, g.cur_day+'1455', 6.)
            e.on_tick(None)
            self.assertEqual(g.target_exposure, 0)
            order, = t.messages('ORDER')
            self.assertEqual((order['kind'], order['qty']), ('HEDGE', 8))
            t.fill(order['oid'], 8, .12, 'protection')
            e.on_tick(None)
            self.assertEqual(len(t.messages('ORDER')), 1)
            self.assertIsNone(g.rebalance)

    def test_tail_wait_restart_and_recover_without_index(self):
        with fixture(False) as (t, g), tempfile.TemporaryDirectory() as tmp:
            t.seed(1)
            t.bar('1455', send=False)
            g.option_deltas.clear()
            with patch.dict(e.CFG, persist=True, state_file=str(Path(tmp)/'state.json'),
                            history_file=str(Path(tmp)/'history.json')):
                e.on_tick(None)
                self.assertTrue(g.tail_warning)
                self.assertFalse(t.messages('ORDER'))
                self.assertTrue(e.recovery.stop_writers(e))
                e.bootstrap()
            t.connect()
            self.assertEqual(g.rebalance['trigger'], 'tail')
            self.assertFalse(g.pos_synced)
            e.on_tick(None)
            self.assertFalse(t.messages('ORDER'))
            g.pos_synced = True
            t.update_quotes()
            g.gw.alive.return_value = False
            e.on_tick(None)
            self.assertFalse(t.messages('ORDER'))
            g.gw.alive.return_value = True
            t.now += e.CFG['order_query_sec']
            t.update_accounts()
            e.on_tick(None)
            self.assertEqual(len(t.messages('ORDER')), 1)

    def test_tail_index_only_recovery_still_needs_sync(self):
        with fixture(False) as (t, g):
            t.seed(1)
            t.bar('1455', send=False)
            g.monitor = operations.Monitor(e)
            self.addCleanup(g.monitor.pool.shutdown)
            g.monitor.check_sync = True
            exposure.tail(e, t.now)
            self.assertFalse(t.messages('ORDER'))
            g.monitor.check_sync = False
            e._advance_book(t.now)
            self.assertEqual(len(t.messages('ORDER')), 1)

    def test_tail_report_records_unfinished_protection(self):
        with fixture() as (t, g), tempfile.TemporaryDirectory() as tmp, patch.dict(
                e.CFG, state_file=str(Path(tmp)/'engine_state.json')):
            t.seed(tp.SH, 1)
            t.now = e._bar_wall(g.cur_day+'1455')
            g.market_calendar.add(g.cur_day)
            bar(tp.SH, g.cur_day+'1455', 6.)
            e.on_tick(None)
            self.assertEqual(g.rebalance['trigger'], 'tail')
            self.assertFalse(t.messages('ORDER'))
            monitor = operations.Monitor(e)
            try:
                t.now += 600
                wall = e.datetime.datetime.fromtimestamp(t.now, e.MARKET_TZ)
                monitor.after_close(t.now, wall)
                monitor.after_close(t.now+11, wall)
                self.assertTrue(monitor.report_job.result())
                report = json.loads((monitor.folder/(g.cur_day+'.json')).read_text(encoding='utf8'))
                self.assertEqual(report['status'], '待确认')
                book = report['instruments'][tp.SH]
                self.assertEqual(book['remaining_positions']['etf_qty'], 40000)
                self.assertEqual(book['unprotected'], 1)
                self.assertTrue(book['unfinished_reason'])
            finally:
                monitor.close('stopped')

    def test_closed_day_does_not_start_tail(self):
        with fixture(False) as (t, g):
            t.seed(1)
            t.bar('1455', send=False)
            g.market_calendar = {'20261204', '20261208'}
            e.on_tick(None)
            self.assertEqual(g.target_exposure, 1)
            self.assertFalse(t.messages('ORDER'))

    def test_unfilled_entry_revoked_on_stop(self):
        with fixture(False) as (t, g):
            t.bar('1029', 6200)
            oid = t.messages('ORDER')[-1]['oid']
            t.status(oid, 50, 0)
            # 首笔仍未成交，下一个指数分钟触线，未到方向信号的 180 秒上限。
            t.now += 56  # 10:30:01，尚未到 60 秒的超时检查。
            t.update_quotes(5800)
            g.ctx.update(today=g.cur_day, features_ready=True)
            e.on_bar_ctx(g.ctx)
            self.assertTrue(any(m['oid'] == oid for m in t.messages('CANCEL')))
            t.status(oid, 53, 10000)
            self.assertEqual(g.orders[oid]['status'], 'WAIT_DEALS')
            self.assertEqual(len(t.messages('ORDER')), 1)
            t.fill(oid, 10000, 6., 'late')
            hedge = t.messages('ORDER')[-1]
            self.assertEqual((hedge['kind'], hedge['qty']), ('HEDGE', 2))
            t.fill(oid, 10000, 6., 'late')
            self.assertEqual(len(t.messages('ORDER')), 2)

    def test_cancel_race_full_fill_waits_for_order_terminal(self):
        with fixture(False) as (t, g):
            t.bar('1029', 6200)
            oid = t.messages('ORDER')[0]['oid']
            t.status(oid, 50, 0)
            t.bar('1030', 5800)
            t.fill(oid, 40000, 6., 'late')
            self.assertEqual(g.orders[oid]['status'], 'WAIT_DEALS')
            self.assertEqual(len(t.messages('ORDER')), 1)
            t.status(oid, 56, 40000)
            e.on_tick(None)
            self.assertEqual([o['kind'] for o in t.messages('ORDER')], ['ETF', 'HEDGE'])

    def test_conflicting_fill_is_persistent_and_isolated(self):
        with fixture() as (t, g), tempfile.TemporaryDirectory() as tmp:
            t.plan(tp.SH, 1)
            t.settle()
            oid, = g.orders
            original = g.realized
            t.fill(oid, 40000, 6.00001, oid)
            self.assertFalse(g.fill_conflicts)
            with patch.dict(e.CFG, persist=True, state_file=str(Path(tmp)/'state.json'),
                            history_file=str(Path(tmp)/'history.json')):
                for _ in range(2):
                    t.fill(oid, 39000, 5.9, oid)
                self.assertEqual(len([m for m in t.messages('QUERY') if m.get('oid') == oid]), 1)
                self.assertTrue(e.recovery.stop_writers(e))
                e.bootstrap()
            self.assertEqual(g.realized, original)
            self.assertEqual(g.pos['etf_qty'], 40000)
            self.assertIn('成交冲突', e._directional_open_block())
            self.assertIn(oid, g.fill_conflicts)
            with pf.select(e, tp.SZ):
                self.assertFalse(e._directional_open_block())

    def test_damaged_snapshot_fields_always_keep_original(self):
        with fixture() as (t, g), tempfile.TemporaryDirectory() as tmp:
            t.seed(tp.SH, 1)
            file = Path(tmp)/'state.json'
            data = e.recovery._capture_state(e).args[1]
            data['recovery_order_ids'] = []
            with patch.dict(e.CFG, persist=True, state_file=str(file)):
                for field, value in [('qty', -1), ('etf_qty', 1.5), ('etf_px', 0)]:
                    data['books'][tp.SH]['pos'][field] = value
                    raw = json.dumps(data).encode()
                    file.write_bytes(raw)
                    with self.assertRaises(RuntimeError):
                        e.bootstrap()
                    self.assertEqual(file.read_bytes(), raw)
                    data['books'][tp.SH]['pos'][field] = {'qty':0, 'etf_qty':40000, 'etf_px':6}[field]
                with patch('builtins.open', side_effect=PermissionError('denied')):
                    with self.assertRaisesRegex(RuntimeError, 'denied'):
                        e.load_state()
                self.assertEqual(file.read_bytes(), raw)

    def test_reconciliation_catches_different_fill_price(self):
        with fixture(False) as (t, g):
            oid = t.order('OPEN_LONG', 'BUY', 'ETF', t.ETF, 100, 6.)
            deal = dict(t='DEAL', oid=oid, code=t.ETF, deal_id='one', price=6.,
                        qty=100, fee=1.25, fee_source='m_dCommission')
            e.on_deal(deal, 'stk')
            t.status(oid, 56, 100)
            snaps = {(k,p): [] for k in ('POSITION','OPEN_ORDERS','EOD_TRADES')
                     for p in ('stk','opt')}
            snaps['POSITION','stk'] = [dict(code=t.ETF, volume=100, cost=5.5)]
            snaps['EOD_TRADES','stk'] = [
                dict(t='ORDER_ST', oid=oid, broker_qty=100, filled=100, code=t.ETF,
                     broker_id='1234', status=56),
                dict(deal, broker_id='1234', price=5.5)]
            _, rows, issues = operations.reconcile(e, snaps, g.cur_day)
            self.assertTrue(issues)
            self.assertEqual({i['field']:i['delta'] for i in rows[0]['differences']},
                             {'价格': -.5, '金额': -50})
            status, fill = snaps['EOD_TRADES','stk']
            fill.update(price=6., side='SELL', amount=599)
            status.update(status=54)
            issues = str(operations.reconcile(e, snaps, g.cur_day)[2])
            for label in ('终态', '方向', '金额'):
                self.assertIn(label, issues)
            self.assertFalse(g.fill_conflicts)
            self.assertEqual(g.pos['etf_qty'], 100)

    def test_multiplier_change_preserves_partial_and_added_cost(self):
        with fixture(False) as (t, g):
            oid = t.order('OPEN_SHORT', 'BUY', 'OPT', t.PUT, 8, .12)
            t.fill(oid, 8, .12, 'open')
            e.on_quote(dict(code=t.PUT, volume_multiple=12000, price=.1, source_at=t.now))
            sell = t.order('CLOSE', 'SELL', 'OPT', t.PUT, 2, .10)
            t.fill(sell, 2, .1, 'reduce')
            self.assertAlmostEqual(pf.premium(e, 'OPT'), 7200)
            add = t.order('OPEN_SHORT', 'BUY', 'OPT', t.PUT, 2, .11)
            t.fill(add, 2, .11, 'add')
            self.assertAlmostEqual(pf.premium(e, 'OPT'), 9840)
            self.assertAlmostEqual(pf.unit_cost(e, 'OPT'), .1025)
            self.assertAlmostEqual(g.unrealized, -240)
            self.assertAlmostEqual(g.realized, -12*e.CFG['opt_commission'])
            t.now += 1
            e.on_quote(dict(code=t.PUT, volume_multiple=12000, price=.105, source_at=t.now))
            e.on_bar_ctx(g.ctx)
            self.assertEqual(t.messages('ORDER')[-1]['action'], 'TP_HALF')

    def test_hedge_to_direction_after_adjustment_conserves_cost(self):
        with fixture(False) as (t, g):
            t.seed(0, yesterday=True)
            e.on_quote(dict(code=t.PUT, volume_multiple=12000, price=.10, source_at=t.now))
            t.seed_option_delta(t.PUT, -5/12)
            g.ctx['close'] = 5800
            e.on_bar_ctx(g.ctx)
            t.settle()
            self.assertEqual(g.pos['qty'], 8)
            self.assertAlmostEqual(pf.premium(e, 'OPT'), 9600)
            self.assertEqual(pf.premium(e, 'HEDGE'), 0)
            self.assertAlmostEqual(pf.unit_cost(e, 'OPT'), .10)
            e._refresh_unrealized()
            self.assertAlmostEqual(g.unrealized, 0.)
            self.assertAlmostEqual(g.realized, -240000*e.CFG['etf_commission_rate'])

    def test_adjusted_option_close_and_next_day_baseline(self):
        with fixture(False) as (t, g):
            oid = t.order('OPEN_SHORT', 'BUY', 'OPT', t.PUT, 8, .12)
            t.fill(oid, 8, .12, 'buy')
            t.now = e._bar_wall(g.cur_day+'1500')
            e.on_quote(dict(code=t.PUT, volume_multiple=12000, price=.10, source_at=t.now))
            e._refresh_unrealized()
            self.assertAlmostEqual(g.close_pnl, -8*e.CFG['opt_commission'])
            t.now += 86400
            e._roll_book('20261208', g.cur_day)
            self.assertAlmostEqual(g.day_start_equity, 300000-8*e.CFG['opt_commission'])

    def test_multiplier_change_preserves_cost(self):
        with fixture() as (t, g), pf.select(e, tp.SZ):
            t.plan(tp.SZ, -1)
            t.settle()
            e.on_quote(dict(code=tp.PUT[tp.SZ], volume_multiple=12000,
                            price=.10, source_at=t.now))
            e._refresh_unrealized()
            self.assertAlmostEqual(pf.premium(e, 'OPT'), 9600.)
            floating = g.unrealized
            t.plan(tp.SZ, 0)
            t.settle()
            with self.subTest(stage='mark'):
                self.assertAlmostEqual(floating, 0.)
            with self.subTest(stage='exit'):
                self.assertAlmostEqual(g.realized, -80.)


if __name__ == '__main__':
    unittest.main(verbosity=2)
