"""双账户登录、断线和恢复测试。所有账户和 QMT 回调均由内存桩提供。"""
from types import SimpleNamespace
from unittest.mock import Mock, patch

import engine as e
import qmt_adapter_stk
import qmt_adapter_opt
from etf_mom import account_guard, exposure
from tests import test_engine as support


class GuardTests(support.TimedEngineTestCase):
    def setUp(self):
        super().setUp()
        self.g.gw = e.Router({p: Mock() for p in account_guard.PROFILES})
        for gw in self.g.gw.gws.values():
            gw.alive.return_value = gw.send.return_value = True
            gw.rpt.stats.return_value = {}
        accounts = {p: {"account": "test-" + p} for p in account_guard.PROFILES}
        self.guard = self.g.account_guard = account_guard.AccountGuard(e, accounts, "example")

    def status(self, p, state="online", **fields):
        msg = dict(profile=p, key=self.guard.keys[p], state=state, epoch=1, source_at=self.now,
                   callback_at=self.now, source="callback")
        msg.update(fields)
        self.g.bus.dispatch(p + ".rpt.account_status", msg)

    def snapshots(self, stock=None):
        for p in account_guard.PROFILES:
            self.status(p)
        self.guard.poll(self.now)
        self.assertEqual(self.guard.phase, "恢复对账")
        rid = self.g.open_order_request["id"]
        for p in account_guard.PROFILES:
            e.on_open_orders(dict(request_id=rid, items=[]), p)
        e._poll_orders(self.now)
        rid = self.g.position_request["id"]
        for p in account_guard.PROFILES:
            self.g.bus.dispatch(p + ".rpt.position", dict(request_id=rid, items=(stock or []) if p == "stk" else []))
        self.assertTrue(self.g.pos_synced)
        self.now += .1
        self.update_accounts()
        self.guard.poll(self.now)
        return self.guard.request["id"]

    def finish(self, rid, overrides=None):
        for p in account_guard.PROFILES:
            for kind in account_guard.SNAPSHOTS:
                msg = dict(request_id=rid, items=(overrides or {}).get((kind, p), []))
                self.g.bus.dispatch(p + ".rpt." + kind.lower(), msg)
        self.guard.poll(self.now)

    def recover(self):
        self.finish(self.snapshots())
        self.assertTrue(self.guard.ready(self.now))

    def test_heartbeat_and_cached_balance_do_not_prove_login(self):
        self.status("opt")
        self.status("stk", key="wrong")
        self.guard.poll(self.now)
        self.assertFalse(self.guard.connected(self.now))
        self.assertFalse(self.guard.authorize(dict(leg="OPT", side="BUY", directional=True), self.now))
        self.assertIsNone(self.g.open_order_request)
        self.status("stk", callback_at=self.now - 11)
        self.assertFalse(self.guard.connected(self.now))

    def test_login_is_not_recovery_and_old_snapshot_cannot_resume(self):
        rid = self.snapshots()
        old = self.guard.token
        self.status("opt", "offline")
        self.assertNotEqual(self.guard.token, old)
        self.status("opt", epoch=2)
        self.assertFalse(self.guard.ready(self.now))
        self.now += 2
        self.finish(rid)
        self.assertFalse(self.guard.ready(self.now))

    def test_reconcile_requires_complete_matched_reports(self):
        rid = self.snapshots()
        self.finish(rid, {("EOD_TRADES", "opt"): [{"t": "DEAL", "oid": "other", "deal_id": "x"}]})
        self.assertFalse(self.guard.ready(self.now))

    def test_permit_never_outlives_peer_login_evidence(self):
        self.recover()
        self.status("opt", callback_at=self.now - 9.75)
        msg = {"kind": "ETF"}
        self.guard.stamp(msg, self.now)
        self.assertAlmostEqual(msg["permit_until"], self.now + .25)
        self.now += .3
        self.assertFalse(self.guard.ready(self.now))

    def test_expired_status_revokes_permit(self):
        self.recover()
        old = self.guard.token
        self.now += 5
        self.guard.poll(self.now)
        self.assertFalse(self.guard.ready(self.now))
        self.assertNotEqual(self.guard.token, old)
        for gw in self.g.gw.gws.values():
            gw.cmd.set_permit.assert_called_with(self.guard.token)

    def test_disconnect_interrupts_three_missing_rounds_and_ignores_empty_positions(self):
        self.recover()
        self.g.missing_order_passes = 2
        self.g.missing_order_round = {"id": "old"}
        self.g.pos.update(etf_qty=5000, etf_day=self.g.cur_day)
        self.status("stk", "offline")
        for _ in range(3):
            e._finish_missing_order_round({"id": "old"})
            e.on_position_stk({"items": []})
        self.assertEqual(self.g.missing_order_passes, 0)
        self.assertIsNone(self.g.missing_order_round)
        self.assertEqual(self.g.pos["etf_qty"], 5000)

    def signal(self, close=6341, hhmm="1029"):
        ctx = self.g.ctx = dict(ts=self.g.cur_day + hhmm, today=self.g.cur_day, hhmm=hhmm,
                                features_ready=True, upper=6338, lower=6300, close=close,
                                decision_wall=self.now)
        self.g.last_quote_ts.update({e.settings()[k]: ctx["ts"] for k in ("index_code", "etf_code")})
        exposure.decide(e, ctx)
        return self.guard.deferred[e.settings()["etf_code"]]

    def test_original_upper_and_latest_completed_minute(self):
        sig = self.signal()
        self.now += 60
        self.recover()
        self.g.ctx.update(ts=self.g.cur_day + "1030", upper=6342, close=6340)
        self.g.last_quote_ts[e.settings()["index_code"]] = self.g.ctx["ts"]
        with patch.object(e, "_market_online", return_value=True), patch.object(
                e, "_hist_download_needed", return_value=False), patch.object(exposure, "start") as start:
            self.guard.resume(self.now)
            start.assert_not_called()
            self.g.last_quote_ts[e.settings()["etf_code"]] = self.g.ctx["ts"]
            self.guard.resume(self.now)
            self.guard.resume(self.now)
            start.assert_called_once_with(e, sig)
        self.g.ctx["close"] = 6338
        self.assertTrue(exposure.recheck(e, sig["levels"], 1, self.now))

    def test_short_buffer_is_frozen_and_strict(self):
        sig = self.signal(6250)
        self.assertEqual(sig["target"], -1)
        original = 6300 * (1 - e.settings()["short_buffer_rate"])
        self.g.ctx.update(lower=6200, close=original)
        self.assertTrue(exposure.recheck(e, sig["levels"], -1, self.now))
        self.g.ctx.update(close=original - 0.01)
        self.assertFalse(exposure.recheck(e, sig["levels"], -1, self.now))
        self.assertTrue(exposure.recheck(e, None, -1, self.now))

    def test_incident_two_expiries_and_no_afternoon_retry(self):
        self.status("stk", "offline")
        self.status("opt", "offline")
        self.signal()
        self.now += 180
        self.guard.resume(self.now)
        self.assertFalse(self.guard.deferred)
        self.now += 3420
        self.signal(hhmm="1129")
        self.now += 55
        self.guard.resume(self.now)
        self.assertFalse(self.guard.deferred)
        self.now += 613
        self.recover()
        self.now += 4800
        self.guard.resume(self.now)
        self.assertIsNone(self.g.rebalance)
        self.assertFalse(self.g.orders)

    def test_only_verified_necessary_hedge_can_pass(self):
        self.recover()
        self.g.pos.update(etf_qty=5000, locked_qty=5000, etf_day=self.g.cur_day)
        e._ledger_apply("ETF", "BUY", self.ETF, 5000)
        self.guard.positions["stk"] = self.now, [dict(code=e.settings()["etf_code"], volume=5000)]
        self.status("stk", "offline")
        it = dict(leg="HEDGE", side="BUY", trigger="tail", qty=1, contract="10000001.SH")
        self.seed_option_multiplier(it["contract"])
        self.seed_option_delta(it["contract"])
        self.assertTrue(self.guard.authorize(it, self.now))
        for change in (dict(qty=2), dict(leg="OPT"), dict(trigger="optimize"), dict(directional=True)):
            self.assertFalse(self.guard.authorize(dict(it, **change), self.now))
        self.g.orders["pending"] = {"status": "UNKNOWN"}
        self.assertFalse(self.guard.authorize(it, self.now))
        self.g.orders.clear()
        self.now += 11
        self.status("opt")
        self.assertFalse(self.guard.authorize(it, self.now))

    def test_late_fill_after_drop_only_remainder_can_be_sent(self):
        e.CFG.update(strategy_capital=300000, target_notional=0.8)
        self.g.day_start_equity = 300000
        self.recover()
        self.update_quotes(6200)
        self.g.ctx.update(today=self.g.cur_day, features_ready=True, decision_wall=self.now)
        exposure.decide(e, self.g.ctx)
        oid, = self.g.orders
        order = self.g.orders[oid]
        self.assertEqual(order["qty"], 40000)
        self.status("opt", "offline")
        self.assertTrue(self.g.rebalance["recheck"])
        self.fill(oid, 10000, 6.0, "late")
        self.fill(oid, 10000, 6.0, "late")
        self.assertEqual(order["filled"], 10000)
        support.TimedEngineTestCase.status(self, oid, 53, 10000, "query")
        exposure.advance(e, self.now)
        self.assertEqual(len(self.g.orders), 1)
        self.assertEqual(self.g.pos["etf_qty"], 10000)
        self.now += 60
        self.update_quotes(6150)
        self.g.ctx.update(today=self.g.cur_day, features_ready=True, upper=6200)
        rows = [dict(code=self.ETF, volume=10000, can_use=0)]
        rid = self.snapshots(rows)
        reports = [dict(t="ORDER_ST", oid=oid, status=53, filled=10000,
                        broker_qty=40000, code=self.ETF, broker_id=order.get("broker_id")),
                   dict(t="DEAL", oid=oid, deal_id="late", qty=10000, price=6.0,
                        code=self.ETF, broker_id=order.get("broker_id"))]
        self.finish(rid, {("POSITION", "stk"): rows, ("EOD_TRADES", "stk"): reports})
        self.assertTrue(self.guard.ready(self.now))
        exposure.advance(e, self.now)
        self.assertEqual([o["qty"] for o in self.g.orders.values()], [40000, 30000])
        self.assertEqual(self.g.bus.error_count, 0)

    def test_both_generated_adapters_return_all_recovery_parts(self):
        rid = self.snapshots()
        for adapter in (qmt_adapter_stk, qmt_adapter_opt):
            p = adapter.CFG["profile"]
            row = SimpleNamespace(m_strAccountID="test-" + p, m_strStatus="已登录", m_Enable=True)
            with patch.object(adapter, "g", adapter.G()), patch.object(adapter, "log"), patch.object(
                    adapter, "get_trade_detail_data", create=True,
                    side_effect=lambda *a: [row] if a[2] == "account" else []):
                adapter._ensure_state()
                adapter.g.account = row.m_strAccountID
                adapter.g.rpt = Mock()
                for kind in account_guard.SNAPSHOTS:
                    adapter.g.query_q.put(dict(t="QUERY", what=kind, request_id=rid))
                adapter._drain_queries(None)
                for call in adapter.g.rpt.push.call_args_list:
                    msg = call.args[0]
                    self.g.bus.dispatch(p + ".rpt." + msg["t"].lower(), msg)
        self.guard.poll(self.now)
        self.assertTrue(self.guard.ready(self.now))

    def test_pre_submit_revalidates_local_login_and_queued_permit(self):
        for a in (qmt_adapter_stk, qmt_adapter_opt):
            p = a.CFG["profile"]
            row = SimpleNamespace(m_strAccountID="test-" + p, m_strStatus="已登录",
                                  m_Enable=True, m_dBalance=500000)
            with self.subTest(profile=p), patch.object(a, "g", a.G()), patch.object(a, "log"), patch.object(
                    a, "get_trade_detail_data", create=True, return_value=[row]), patch.object(
                    a, "passorder", create=True) as submit:
                a._ensure_state()
                a.g.account = row.m_strAccountID
                a.g.rpt = Mock()
                a.g.rpt.stats.return_value = dict(depth=0, capacity=8)
                a.g.cmd = Mock()
                a.g.cmd.permit.return_value = 7
                self.assertFalse(a._probe_login())
                a.account_callback(None, row)
                self.assertTrue(a._probe_login())
                self.assertEqual(a._account_key(), account_guard.identity(p, a.g.account, a.TAG_SECRET))
                request = dict(oid="J" + a._strategy_tag(a.CFG["strategy_id"]) + "a" * 10,
                               kind="ETF" if p == "stk" else "OPT", side="BUY", action="OPEN_LONG",
                               code=self.ETF if p == "stk" else self.PUT, qty=100, price=0.12,
                               expires_at=self.now + 30, epoch=a.g.login_epoch, permit=7, permit_until=self.now + 2)
                a._submit(None, request)
                submit.assert_called_once()
                for bad in (dict(permit=6), dict(permit_until=self.now), dict(epoch=0)):
                    a._submit(None, dict(request, **bad))
                    self.assertTrue(a.g.rpt.push.call_args.args[0]["not_sent"])
                row.m_strStatus = "准备登录"
                a._submit(None, request)
                self.assertEqual(a.g.login_state, "offline")
                row.m_strStatus = "已登录"
                a.account_callback(None, row)
                a._submit(None, request)
                submit.assert_called_once()
                self.now += 11
                self.assertFalse(a._probe_login())
                self.assertEqual(a.g.login_state, "unknown")

    def test_stock_adapter_stopped_allows_only_confirmed_protection(self):
        self.recover()
        self.update_quotes()
        self.g.pos.update(etf_qty=5000, locked_qty=5000, etf_day=self.g.cur_day, etf_px=6)
        e._ledger_apply("ETF", "BUY", self.ETF, 5000)
        self.guard.positions["stk"] = self.now, [dict(code=self.ETF, volume=5000, can_use=0)]
        self.g.gw.gws["stk"].alive.return_value = False
        self.guard.poll(self.now)
        intent = dict(action="CLOSE", side="BUY", leg="HEDGE", contract=self.PUT, qty=1,
                      px=0.12, equity=1000000, ref_px=6.0, trigger="line", signal_wall=self.now)
        self.assertIsNone(e.on_intent(dict(intent, leg="OPT", action="OPEN_SHORT", trigger="breakout")))
        self.assertIsNone(e.on_intent(dict(intent, qty=2)))
        self.assertTrue(e.on_intent(intent))
        msg = self.g.gw.gws["opt"].send.call_args.args[0]
        self.assertEqual((msg["t"], msg["kind"], msg["qty"]), ("ORDER", "HEDGE", 1))
        self.assertEqual(msg["permit"], self.guard.token)

    def test_mid_persist_disconnect_does_not_enqueue(self):
        self.recover()
        self.update_quotes()
        def interrupt(**kwargs):
            self.status("opt", "offline")
            return True
        with patch.object(e, "save_state", side_effect=interrupt):
            e.on_intent(dict(action="OPEN_LONG", side="BUY", leg="ETF", contract=self.ETF, qty=100,
                             px=6.0, equity=1000000, ref_px=6.0, trigger="breakout", signal_wall=self.now))
        self.assertEqual(len(self.g.orders), 1)
        self.assertTrue(next(iter(self.g.orders.values()))["not_sent"])
        self.assertFalse(any(c.args[0]["t"] == "ORDER" for c in self.g.gw.gws["stk"].send.call_args_list))

    def test_unknown_order_stays_blocked_when_offline(self):
        self.recover()
        self.update_quotes()
        oid = e.on_intent(dict(action="OPEN_LONG", side="BUY", leg="ETF", contract=self.ETF,
                               qty=100, px=6.0, equity=1000000, ref_px=6.0, trigger="breakout"))
        self.assertTrue(oid)
        e.on_order_err({"oid": oid, "msg": "结果未确认"}, "stk")
        self.assertEqual(self.g.orders[oid]["status"], "UNKNOWN")
        self.status("opt", "offline")
        for _ in range(3):
            self.now += 6
            self.status("stk")
            e._poll_orders(self.now)
            e.on_order_lookup(dict(oid=oid, request_id="stale", absent=True), "stk")
        self.assertEqual(self.g.orders[oid]["status"], "UNKNOWN")
        self.assertEqual(self.g.missing_order_passes, 0)
        self.assertFalse(self.guard.ready(self.now))
