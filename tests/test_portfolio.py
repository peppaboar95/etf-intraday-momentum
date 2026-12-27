"""双标的共用账户。只使用模拟回报、模拟时钟与临时文件。"""
import json
import tempfile
from pathlib import Path
from unittest.mock import Mock, patch

import engine as e
from etf_mom import exposure, recovery
from etf_mom import portfolio as pf
from tests.test_engine import TimedEngineTestCase

SH, SZ = '510500.SH', '159915.SZ'
PUT = {SH: '10000001.SHO', SZ: '90000001.SZO'}
INDEX = {SH: '000905.SH', SZ: '399006.SZ'}


def heartbeat_columns(msg):
    """按表头和分隔符核对各列归属，忽略对齐空格。"""
    summary, table, _ = msg.split('\n  ---', 2)
    rows = [line.split('|')[1:] for line in table.splitlines() if '|' in line]
    return summary, *(' '.join(' '.join(col).split()) for col in zip(*rows))


class PortfolioTests(TimedEngineTestCase):
    def setUp(self):
        super().setUp()
        rows = [dict(index_code=INDEX[c], etf_code=c, opt_underlying=c,
                     priority=i, strategy_capital=300000, enabled=True)
                for i, c in enumerate((SH, SZ), 1)]
        e.CFG.update(instruments=rows, opt_contract_override={}, daily_max_loss=.03,
                     max_trades_day=4, target_notional=.8, etf_slip_pct=.001,
                     etf_commission_rate=.00005, opt_commission=5, opt_slip_pct=.02)
        self.reset()

    def reset(self, price=.12):
        e.bootstrap()
        self.connect()
        self.g.cur_day = '20261207'
        self.g.pos_synced = True
        self.g.synced = dict.fromkeys(e.CFG['profiles'], True)
        for c in (SH, SZ):
            with pf.select(e, c):
                self.update_quotes(6200, {c: 6, PUT[c]: price})
                self.g.ctx.update(today=self.g.cur_day, features_ready=True)
                self.g.opt_chains[e._chain_key('P', e._pick_month())] = [
                    dict(code=PUT[c], expiry='20261223', strike=6)]
        self.assertEqual(len(self.g.opt_chains), 2)

    def seed(self, c, level, price=.12):
        with pf.select(e, c):
            p = self.g.pos
            day = self.g.cur_day
            p.update(etf_day=day, etf_px=6, etf_qty=40000, locked_qty=40000, entry_day=day,
                     dir=(level > 0)-(level < 0), tp_done=abs(level) == .5)
            e._ledger_apply('ETF', 'BUY', c, 40000)
            h, d = int(8*(1-max(level, 0))), int(-8*min(0, level))
            if h:
                p.update(hedge_qty=h, hedge_contract=PUT[c], hedge_px=price, hedge_volume_multiple=10000)
                self.verified_option('HEDGE', PUT[c], h)
            if d:
                p.update(qty=d, contract=PUT[c], entry_px=price, volume_multiple=10000)
                self.verified_option('OPT', PUT[c], d)
            self.g.target_exposure = level

    def plan(self, c, level, trigger=None):
        with pf.select(e, c):
            action = {0:'CLOSE', 1:'OPEN_LONG', -1:'OPEN_SHORT'}.get(level, 'TP_HALF')
            exposure.start(e, dict(action=action, target=level,
                                   trigger=trigger or ('breakout' if level else 'line')))

    def flush(self):
        pf.flush(e, self.now)
        self.assertFalse(self.g.bus.error_count)

    def settle(self):
        for _ in range(10):
            self.flush()
            live = [(k, o) for k, o in self.g.orders.items() if o['status'] not in e.ORDER_TERMINAL]
            if not live:
                break
            for oid, o in live:
                self.fill(oid, o['qty']-o['filled'], o['ref'], oid)
        self.assertFalse(self.g.execution_queue)
        self.assertFalse(any(e.each_book(e._has_pending)))

    def test_dual_locked_transitions(self):
        for old in exposure.LEVELS:
            for new in exposure.LEVELS:
                with self.subTest(old=old, new=new):
                    self.reset()
                    for c in (SZ, SH):
                        self.seed(c, old)
                        self.plan(c, new)
                    self.settle()
                    for c in (SH, SZ):
                        with pf.select(e, c):
                            self.assertIsNone(e.g.rebalance)
                            self.assertEqual(exposure.view(e, self.now)['actual'], new)
                            self.assertEqual(self.g.pos['etf_qty'], 40000)
                            self.assertEqual(e._ledger_qty(PUT[c]), self.g.pos['qty'] + self.g.pos['hedge_qty'])
                            self.assertEqual(e._ledger_qty(PUT[SZ if c == SH else SH]), 0)

    def test_stock_allocation_modes_reverse_arrival_and_fees(self):
        for mode, priority, first, second in [('priority', 1, 40000, 19900),
                                               ('priority', 3, 19900, 40000),
                                               ('proportional', 1, 30000, 29900)]:
            with self.subTest(mode=mode, priority=priority):
                e.CFG.update(stock_allocation_mode=mode)
                e.CFG['instruments'][0]['priority'] = priority
                self.reset()
                self.g.accts['stk']['available'] = 360000
                self.g.books[SH]['ctx']['ts'] = '202612071028'
                for c in (SZ, SH):
                    with pf.select(e, c):
                        self.g.ctx['ts'] = '202612071029'
                        e.on_bar_ctx(self.g.ctx)
                        self.flush()
                        if c == SZ:
                            self.assertFalse(self.messages('ORDER'))
                buys = {o['instrument']:o['qty'] for o in self.g.orders.values()}
                self.assertEqual(buys, {SH:first, SZ:second})
                self.assertLess(pf.cash(e, 'stk', self.now), 601)
                self.assertLessEqual(sum(pf.reserved(e, o) for o in self.g.orders.values()), 360000)

    def test_two_second_cutoff_and_expiry(self):
        self.g.books[SH]['ctx'] = None
        self.g.accts['stk']['available'] = 90000
        self.plan(SZ, 1)
        self.now += 1.99
        self.flush()
        self.assertFalse(self.g.orders)
        self.now += .01
        self.flush()
        oid, = self.g.orders
        o = self.g.orders[oid]
        self.assertEqual(o['qty'], 14900)
        self.fill(oid, o['qty'], 6, 'a')
        self.now += 179
        self.update_accounts()
        e.each_book(exposure.advance, e, self.now)
        self.flush()
        self.assertIsNone(self.g.books[SZ]['rebalance'])
        self.assertEqual(len(self.g.orders), 1)

    def test_budget_dynamic_and_single_enabled(self):
        e.CFG.update(target_notional=.75, premium_cap=.9)
        e.CFG['instruments'][1]['enabled'] = False
        e.bootstrap()
        self.assertEqual(e._market_symbols(), (INDEX[SH], SH))
        self.assertEqual(pf.budgets(e)[SH]['remaining'], 75000)

    def test_borrow_and_release_only_on_confirmed_fill(self):
        self.reset(1)
        self.seed(SH, 1)
        self.seed(SZ, .5, .25)
        self.plan(SH, 0)
        self.flush()
        oid, = self.g.orders
        self.assertEqual(self.g.orders[oid]['qty'], 8)
        self.fill(oid, 8, 1, 'hedged')
        b = pf.budgets(e)
        self.assertEqual([b[SH]['used'], b[SH]['borrowed'], b[SH]['direction_available']], [80000,20000,0])
        self.assertEqual([b[SZ]['lent'], b[SZ]['remaining'], b[SZ]['direction_available']], [20000,30000,30000])
        self.assertFalse(exposure._can_transfer(e, 2, self.now))
        self.plan(SH, 1)
        self.flush()
        sell = self.messages('ORDER')[-1]
        self.assertEqual(pf.budgets(e)[SH]['borrowed'], 20000)
        self.fill(sell['oid'], 1, 1, 'one')
        self.assertEqual(pf.budgets(e)[SH]['borrowed'], 10000)
        self.fill(sell['oid'], 1, 1, 'two')
        self.assertEqual(pf.budgets(e)[SZ]['lent'], 0)

    def test_own_cap_direction_take_profit_and_disabled_borrow(self):
        for goal, trigger in [(-1, 'breakout'), (.5, 'tp'), (0, 'tail')]:
            with self.subTest(goal=goal):
                self.reset(1.8)
                if goal >= 0:
                    self.seed(SZ, 1)
                e.CFG['allow_hedge_budget_borrow'] = trigger != 'tail'
                self.plan(SZ, goal, trigger)
                self.flush()
                order, = self.g.orders.values()
                self.assertEqual(order['qty'], 3)
                self.assertEqual(pf.budgets(e)[SZ]['borrowed'], 0)
                self.assertLessEqual(pf.budgets(e)[SZ]['used'], 60000)

    def test_missing_stock_buy_blocks_stop_until_verified_then_hedge_resumes(self):
        self.seed(SH, 1)
        with pf.select(e, SH):
            oid = self.order("OPEN_LONG", "BUY", "ETF", SH, 100, 6.)
        self.now += 61
        e._poll_orders(self.now)
        e.on_order_query_err(dict(oid=oid, missing=True), "stk")
        self.plan(SH, 0)
        for passed in range(3):
            with pf.select(e, SH):
                self.update_quotes(5800, {SH: 6, PUT[SH]: .12})
                exposure.advance(e, self.now)
            self.flush()
            self.assertEqual(len(self.messages('ORDER')), 1)
            e._poll_orders(self.now)
            request = self.g.missing_order_round["id"]
            for profile in ("stk", "opt"):
                e.on_open_orders(dict(request_id=request, items=[]), profile)
            e.on_position_stk(dict(request_id=request, items=[dict(code=SH, volume=40000, can_use=0)]))
            e.on_position_opt(dict(request_id=request, items=[]))
            e.on_order_lookup(dict(oid=oid, request_id=request, absent=True), "stk")
            self.now += 5
        with pf.select(e, SZ):
            self.update_quotes(5800, {SZ: 6, PUT[SZ]: .12})
        with pf.select(e, SH):
            self.assertFalse(e._has_uncertain_order())
            self.update_quotes(5800, {SH: 6, PUT[SH]: .12})
            exposure.advance(e, self.now)
        self.flush()
        _, hedge = self.messages("ORDER")
        self.assertEqual((hedge["kind"], hedge["side"], hedge["qty"]), ("HEDGE", "BUY", 8))
        self.assertEqual(self.g.books[SH]["pos"]["locked_qty"], 40000)

    def test_simultaneous_stops_prorate_and_critical(self):
        self.reset(1)
        with patch.object(e, '_alert') as alerts:
            for c in (SZ, SH):
                self.seed(c, 1)
                self.plan(c, 0)
            self.flush()
            rows = pf.budgets(e)
            self.assertLessEqual(sum(r['used'] for r in rows.values()), 120000)
            self.assertEqual([o['qty'] for o in self.g.orders.values()], [6, 5])
            self.assertEqual(len([a for a in alerts.call_args_list if a.args[0]=='CRITICAL']), 2)
            self.assertTrue(all(r['unprotected'] == 1 for r in pf.status(e, self.now).values()))

    def test_necessary_before_direction_and_no_forced_sale(self):
        self.reset(1)
        self.plan(SZ, -1)
        self.seed(SH, 1)
        self.plan(SH, 0)
        self.flush()
        self.assertEqual([(o['leg'], o['qty']) for o in self.g.orders.values()], [('HEDGE',8), ('OPT',3)])
        self.assertFalse(self.messages('CANCEL'))

    def test_partial_cancel_duplicate_and_snapshot(self):
        self.plan(SZ, -1)
        self.flush()
        oid, = self.g.orders
        self.fill(oid, 3, .12, 'a')
        self.fill(oid, 3, .12, 'a')
        self.assertEqual(self.g.books[SZ]['day_trades'], 1)
        before = pf.budgets(e)
        self.assertEqual(before[SZ]['reserved'], 5*(1224+5))
        self.assertEqual(before[SZ]['direction'], 3600)
        with tempfile.TemporaryDirectory() as folder, patch.dict(e.CFG, state_file=str(Path(folder)/'test.json')):
            recovery._capture_state(e)()
            e.bootstrap()
            with patch.dict(e.CFG, persist=True):
                self.assertTrue(recovery.load_state(e))
            self.assertTrue(self.g.restarting_orders)
            self.assertEqual(pf.budgets(e), before)
            self.fill(oid, 3, .12, 'a')
            self.assertEqual(pf.budgets(e), before)
            self.status(oid, 53, 3)
            self.assertEqual(pf.budgets(e)[SZ]['reserved'], 0)
            self.assertEqual(self.g.pos['qty'], 0)

    def test_old_snapshot_migration(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'v2.json'
            original = json.dumps(dict(v=2, day=self.g.cur_day, realized=33, pos=dict(
                etf_qty=40000, hedge_qty=8, hedge_contract=PUT[SH], hedge_volume_multiple=10000,
                hedge_done_qty=40000, hedge_px=.12)))
            path.write_text(original)
            with patch.dict(e.CFG, state_file=str(path), persist=True):
                recovery.load_state(e)
            self.assertEqual(path.read_text(), original)
            self.assertEqual(e.each_book(exposure.target, self.g), [0,0])
            self.assertEqual(self.g.books[SZ]['pos']['etf_qty'], 0)
            self.assertEqual(self.g.books[SH]['realized'], 33)
            self.assertFalse(self.messages('ORDER'))

    def test_independent_signals_risk_and_profit(self):
        for risk in ('loss', 'count'):
            self.reset()
            self.g.books[SH].update(day_start_equity=300000, day_start_equity_day=self.g.cur_day,
                                    realized=-9300 if risk == 'loss' else 0,
                                    day_trades=4 if risk == 'count' else 0)
            for c in (SH, SZ):
                with pf.select(e, c):
                    e.on_bar_ctx(self.g.ctx)
            self.settle()
            self.assertEqual(self.g.pos['etf_qty'], 0)
            self.assertEqual(self.g.books[SZ]['pos']['etf_qty'], 40000)
            self.assertEqual(self.g.books[SZ]['day_trades'], 1)
            self.assertLess(self.g.books[SZ]['realized'], 0)

    def test_market_routing_and_chain(self):
        self.g.opt_chains.clear()
        for c in (SH, SZ):
            with pf.select(e, c):
                e._request_chain('P', '2612')
        for message in reversed(self.messages('OPTLIST')):
            c = message['underlying']
            e.on_optlist(dict(message, rows=[dict(code=PUT[c], strike=6, expiry='20261223')]))
        self.g.last_quote_ts.clear()
        for i, c in enumerate((SH, SZ)):
            e.on_quote(dict(code=c, price=6, source_at=self.now))
            e.on_bar(dict(code=INDEX[c], ts='202612071029', o=1, h=3, l=1, c=i+1, v=1))
            with pf.select(e, c):
                self.assertEqual(e._pick_contract('P', '2612')['code'], PUT[c])
        self.assertEqual([b['ctx']['close'] for b in self.g.books.values()], [1,2])
        self.assertEqual(len(e._market_symbols()), 4)


    def test_direction_orders_proportional_with_partial_cash(self):
        self.g.accts['opt']['available'] = 1229*9
        self.g.last_px[PUT[SZ]] = .24
        self.plan(SZ, -1)
        self.plan(SH, -1)
        self.flush()
        self.assertEqual([o['qty'] for o in self.g.orders.values()], [3, 3])
        self.assertLessEqual(sum(pf.reserved(e, o) for o in self.g.orders.values()), 1229*9)

    def test_shared_stock_cash_ignores_stale_balance_after_buy_and_sell(self):
        e.on_account_stk(dict(balance=500000, available=21161.27))
        with pf.select(e, SH):
            self.g.last_px[SH] = 6.661
            buy = self.order("OPEN_LONG", "BUY", "ETF", SH, 3100, 6.661)
            self.assertEqual(self.g.orders[buy]["qty"], 3100)
        self.seed(SZ, 1)
        with pf.select(e, SZ):
            self.g.pos.update(locked_qty=0, etf_day="20261204")
            self.g.last_px[SZ] = 2.416
            sell = self.order("CLOSE", "SELL", "ETF", SZ, 1200, 2.416)
        for oid, qty, px, fee in ((buy, 3100, 6.661, 6.19473), (sell, 1200, 2.416, .86976)):
            report = dict(oid=oid, qty=qty, price=px, fee=fee, fee_source="m_dCommission", deal_id=oid)
            e.on_deal(report, "stk")
            e.on_deal(report, "stk")
            self.status(oid, 56, qty)
        for available in (21161.27, float("nan"), 21161.27):
            self.now += 1
            e.on_account_stk(dict(balance=500000, available=available))
            self.assertAlmostEqual(pf.cash(e, 'stk', self.now), 21161.27 - 3100*6.661 - 6.19473)
            self.assertEqual(e._buy_qty(3100, 'ETF', 'stk', 300000, 6.66, self.now, 1), 0)
        self.now += 1
        e.on_account_stk(dict(balance=500000, available=3408.73))
        self.assertAlmostEqual(pf.cash(e, 'stk', self.now), 3408.73)
        self.assertEqual(e._buy_qty(3100, 'ETF', 'stk', 300000, 6.66, self.now, 1), 500)
        self.assertEqual(self.g.books[SH]['pos']['etf_qty'], 3100)
        self.assertEqual(self.g.books[SZ]['pos']['etf_qty'], 38800)

    def test_partial_fill_and_ack_do_not_release_reservations_on_unchanged_cash(self):
        self.plan(SZ, -1)
        self.flush()
        oid, = self.g.orders
        self.status(oid, 50, 0)
        self.now += 1
        self.update_accounts()
        self.assertEqual(pf.cash(e, 'opt', self.now), 500000 - 8*1229)
        self.fill(oid, 3, .12, 'three')
        self.now += 1
        self.update_accounts()
        self.assertEqual(pf.cash(e, 'opt', self.now), 500000 - 3*1205 - 5*1229)
        self.now += 1
        e.on_account_opt(dict(available=500000 - 3*1205, balance=500000))
        self.assertEqual(pf.cash(e, 'opt', self.now), 500000 - 3*1205 - 5*1229)

    def test_confirmed_broker_freeze_is_not_deducted_twice(self):
        self.plan(SZ, -1)
        self.flush()
        oid, = self.g.orders
        self.status(oid, 50, 0)
        self.now += 1
        e.on_account_opt(dict(available=20000, balance=500000, source_at=self.now))
        self.assertEqual(pf.cash(e, 'opt', self.now), 20000)
        self.assertEqual(pf.budgets(e)[SZ]['reserved'], 8*1229)
        self.fill(oid, 3, .12, 'three')
        self.assertEqual(pf.cash(e, 'opt', self.now), 20000)
        self.assertEqual(pf.budgets(e)[SZ]['reserved'], 5*1229)
        self.status(oid, 53, 3)
        self.assertEqual(pf.budgets(e)[SZ]['reserved'], 0)
        self.now += 1
        self.update_accounts()
        e.on_tick(None)
        new = self.messages('ORDER')[-1]
        self.assertEqual(new['qty'], 5)
        self.fill(new['oid'], 5, .12, 'remaining')
        self.assertEqual(self.g.books[SZ]['day_trades'], 1)
        self.assertEqual(pf.budgets(e)[SZ]['used'], 9600)

    def test_new_target_does_not_cancel_other_etf(self):
        for c in (SH, SZ):
            self.plan(c, 1)
        self.flush()
        self.plan(SZ, 0, 'tail')
        cancels = self.messages('CANCEL')
        self.assertEqual(len(cancels), 1)
        self.assertEqual(self.g.orders[cancels[0]['oid']]['instrument'], SZ)
        self.assertEqual(self.g.books[SH]['rebalance']['stage'], 1)
        self.assertIsNone(e.on_intent(dict(action='OPEN_SHORT', side='BUY', leg='OPT',
                                           contract=PUT[SZ], px=.1, equity=300000, qty=1)))
        self.assertEqual(len(self.g.orders), 2)

    def test_p0_before_p1_sell(self):
        self.seed(SH, -1)
        self.plan(SH, -.5, 'tp')
        self.seed(SZ, 1)
        self.plan(SZ, 0, 'line')
        self.flush()
        self.assertEqual([(o['leg'], o['side']) for o in self.g.orders.values()],
                         [('HEDGE','BUY'), ('OPT','SELL')])

    def test_account_reconciliation_and_vwap_repair_are_local(self):
        for c in (SH, SZ):
            self.seed(c, .5)
            self.g.books[c]['vwap_progress'] = dict(through='202612071029')
        e._store_bar(INDEX[SZ], ('202612071018', 1,1,1,1,1), True)
        self.assertIsNone(self.g.books[SZ]['vwap_progress'])
        self.assertTrue(self.g.books[SH]['vwap_progress'])
        e._reconcile_stk([dict(code=SH,volume=50000), dict(code=SZ,volume=30000)])
        e._reconcile_opt({'10000001.SH':7,'90000001.SZ':3})
        self.assertEqual(e.each_book(lambda: e.g.pos['etf_qty']), [40000, 30000])
        self.assertEqual(e.each_book(lambda: e.g.pos['hedge_qty']), [4, 3])

    def test_pre_close_borrow_snapshot_and_close_report(self):
        import datetime

        from etf_mom import operations
        self.seed(SH, 0, 1)
        self.seed(SZ, .5, .25)
        self.g.books[SZ]['realized'] = 100
        self.g.books[SH]['realized'] = -20
        e.each_book(pf.observe, e, self.now)
        wall = datetime.datetime(2026,12,7,15,6,tzinfo=e.MARKET_TZ)
        self.now = wall.timestamp()
        self.g.market_calendar.add(self.g.cur_day)
        with tempfile.TemporaryDirectory() as folder, patch.dict(
                e.CFG, state_file=str(Path(folder)/'engine_state.json'), audit_enabled=False):
            monitor = operations.Monitor(e)
            try:
                monitor.after_close(self.now, wall)
                monitor.request['rows'] = {(kind, profile): [] for kind in
                    ('POSITION','OPEN_ORDERS','EOD_TRADES') for profile in ('stk','opt')}
                monitor.after_close(self.now, wall)
                self.assertTrue(monitor.report_job.result())
                report = json.loads((monitor.folder/'20261207.json').read_text(encoding='utf8'))
                self.assertEqual(report['net'], 80)
                self.assertEqual(report['instruments'][SH]['borrowed'], 20000)
                self.assertEqual(report['instruments'][SZ]['lent'], 20000)
                self.assertEqual(report['instruments'][SH]['unprotected'], 0)
                self.assertIn('observed_at', report['instruments'][SH])
            finally:
                monitor.close('stopped')

    def test_four_instruments_share_one_market_feed(self):
        import market_adapter
        feed = market_adapter.MarketAdapter(Mock(), {k:Mock() for k in ('cmd','md','rpt')},
                    INDEX[SH], SH, symbols=e._market_symbols(), history_days=(14,250))
        try:
            specs = feed._history_ranges({}, self.now)
            self.assertEqual(len(specs), 8)
            self.assertEqual({(r[0], r[1]) for r in specs},
                             {(c, p) for c in e._market_symbols() for p in (60, 86400)})
            self.assertEqual(feed._history_ranges(dict(ranges=specs), self.now), specs)
        finally:
            feed.close()

    def test_misassigned_snapshot_stops_before_write(self):
        self.plan(SZ, -1)
        self.flush()
        with tempfile.TemporaryDirectory() as folder, patch.dict(
                e.CFG, state_file=str(Path(folder)/'test.json')):
            recovery._capture_state(e)()
            path = Path(e.CFG['state_file'])
            snap = json.loads(path.read_text(encoding='utf8'))
            next(iter(snap['orders'].values()))['instrument'] = SH
            wrong = json.dumps(snap)
            path.write_text(wrong)
            with patch.dict(e.CFG, persist=True), self.assertRaises(RuntimeError):
                recovery.load_state(e)
            self.assertTrue(e.g.state_foreign)
            self.assertEqual(path.read_text(), wrong)

    def test_all_user_stock_funding_examples(self):
        for cash, left, right in [(48,24,24), (40,24,16), (36,24,12), (30,24,6), (24,24,0), (20,20,0)]:
            with self.subTest(cash=cash):
                self.reset()
                self.g.accts['stk']['available'] = cash*10000
                self.plan(SZ, 1)
                self.plan(SH, 1)
                self.flush()
                orders = {o['instrument']:pf.reserved(e,o) for o in self.g.orders.values()}
                self.assertLessEqual(sum(orders.values()), cash*10000)
                for c, target in ((SH,left),(SZ,right)):
                    self.assertLess(abs(orders.get(c,0)-target*10000), 901)


    def test_option_multiplier_change_preserves_buy_cost(self):
        self.plan(SZ, -1)
        self.settle()
        self.assertEqual(pf.budgets(e)[SZ]['direction'], 9600)
        e.on_quote(dict(code=PUT[SZ], volume_multiple=12000))
        self.assertEqual(self.g.books[SZ]['pos']['volume_multiple'], 12000)
        self.assertEqual(pf.budgets(e)[SZ]['direction'], 9600)
        self.plan(SZ, -.5, 'tp')
        self.flush()
        sell = self.messages('ORDER')[-1]
        self.fill(sell['oid'], 2, .12, 'reduce')
        self.assertEqual(pf.budgets(e)[SZ]['direction'], 7200)

    def test_borrowed_hedge_and_own_cost_recover(self):
        self.reset(1)
        self.seed(SH, 1)
        self.plan(SH, 0)
        self.settle()
        with tempfile.TemporaryDirectory() as folder, patch.dict(
                e.CFG, state_file=str(Path(folder)/'test.json')):
            recovery._capture_state(e)()
            e.bootstrap()
            with patch.dict(e.CFG, persist=True):
                recovery.load_state(e)
            self.assertFalse(self.g.pos_synced)
            self.assertEqual(pf.budgets(e)[SH]['borrowed'], 20000)
            self.assertEqual(pf.budgets(e)[SZ]['remaining'], 40000)


    def test_local_quote_interruption_keeps_other_book(self):
        from etf_mom import operations
        self.g.monitor = operations.Monitor(e)
        try:
            self.plan(SH, 1)
            self.plan(SZ, 1)
            self.g.monitor.interrupt('报价超时', INDEX[SZ])
            self.assertEqual(e.each_book(e._review_blocked), [False, True])
            self.assertEqual(set(self.g.execution_queue), {SH})
            self.g.monitor.interrupt('会话不可用')
            self.assertEqual(e.each_book(e._review_blocked), [True, True])
            self.assertFalse(self.g.execution_queue)
        finally:
            self.g.monitor.close('stopped')

    def test_protection_while_other_cancel_unconfirmed(self):
        self.plan(SZ, -1)
        self.flush()
        oid, = self.g.orders
        self.plan(SZ, 0)
        self.cancel_result(oid)
        self.seed(SH, 1)
        self.plan(SH, 0)
        self.now += 2
        self.flush()
        self.assertEqual(self.messages('ORDER')[-1]['kind'], 'HEDGE')
        self.assertEqual(pf.budgets(e)[SZ]['reserved'], 8*1229)

    def test_heartbeat_groups_books_and_audits_once(self):
        for row, name in zip(e.CFG['instruments'], ('中证500ETF', '创业板ETF')):
            row['name'] = name
        self.seed(SH, .5)
        self.plan(SZ, -1)
        self.flush()
        self.g.books[SH].update(day_trades=2, last_decision_lag=.5, realized=125)
        self.g.books[SZ].update(day_trades=1, last_decision_lag=1.2, realized=-50)
        self.g.books[SH]['realized_by_leg']['ETF'] = 125
        self.g.books[SZ]['realized_by_leg']['OPT'] = -50
        events = []
        def audit(event, **fields):
            events.append((e.settings()['etf_code'], event))
        with patch.object(e, 'log') as log, patch.object(e, '_audit', side_effect=audit), \
                patch.object(e.console_view, 'columns', return_value=110):
            with pf.select(e, SZ):
                e._heartbeat(self.now)
                self.assertEqual(e.settings()['etf_code'], SZ)
            e._heartbeat(self.now + 1)
        msg, = [c.args[0] for c in log.call_args_list if c.args[0].startswith('[心跳]')]
        summary, sh, sz = heartbeat_columns(msg)
        self.assertIn('中证500ETF 510500.SH', sh)
        self.assertIn('创业板ETF 159915.SZ', sz)
        self.assertIn('累计盈亏 +75.00 元', summary)
        self.assertIn('活跃订单 1', summary)
        self.assertNotIn('510500.SH', summary)
        self.assertEqual(msg.count('期权剩余'), 1)
        self.assertIn('多头 调仓 空闲 活跃订单 0', sh)
        self.assertIn('ETF 40,000 份', sh)
        self.assertIn('保护 4 张', sh)
        self.assertIn(PUT[SH], sh)
        self.assertIn('今日方向 2/4 决策延迟 0.5s', sh)
        self.assertIn('合计 +125.00', sh)
        self.assertIn('活跃订单 1', sz)
        self.assertIn('ETF 0 份', sz)
        self.assertIn('今日方向 1/4 决策延迟 1.2s', sz)
        self.assertIn('合计 -50.00', sz)
        self.assertCountEqual(events, [(c, event) for c in (SH, SZ) for event in ('budget', 'exposure')])

    def test_heartbeat_missing_quote_only_affects_its_book(self):
        self.seed(SH, 1)
        self.seed(SZ, -1)
        self.g.option_deltas.clear()
        with patch.object(e, 'log') as log, patch.object(e.console_view, 'columns', return_value=110):
            e._heartbeat(self.now)
        msg = log.call_args.args[0]
        _, sh, sz = heartbeat_columns(msg)
        self.assertIn('510500.SH 多头', sh)
        self.assertIn('159915.SZ', sz)
        self.assertIn('实际 +1.0000', sh)
        self.assertIn('实际 待更新 偏差 待更新', sz)
        self.assertIn('未保护 待更新', sz)
        self.assertNotIn('None', msg)
