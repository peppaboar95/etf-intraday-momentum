"""离线回归。只用模拟时钟、行情、账户和委托回报。"""
import datetime
import unittest
from unittest.mock import patch

import engine as e
from etf_mom import exposure
from tests.test_engine import TimedEngineTestCase


class TargetTests(TimedEngineTestCase):
    def setUp(self):
        super().setUp()
        e.CFG.update(strategy_capital=300000, target_notional=0.8, premium_cap=0.20,
                     opt_contract_override={"P": self.PUT}, exposure_tolerance=0.02)
        self.reset()

    def reset(self):
        e.bootstrap()
        self.connect()
        self.g.cur_day = "20261207"
        self.g.pos_synced = True
        self.g.synced = dict.fromkeys(e.CFG["profiles"], True)
        self.bar("1029", send=False)

    def bar(self, hm, close=6000, send=True, **ctx):
        self.now = datetime.datetime(2026, 12, 7, int(hm[:2]), int(hm[2:]), 5,
                                     tzinfo=e.MARKET_TZ).timestamp()
        self.update_quotes(close)
        self.g.ctx.update(today=self.g.cur_day, features_ready=True)
        self.g.ctx.update(ctx)
        if send:
            e.on_bar_ctx(self.g.ctx)

    def seed(self, goal, yesterday=False):
        p = self.g.pos
        day = "20261204" if yesterday else self.g.cur_day
        p.update(entry_day=day, etf_qty=40000, etf_day=day, etf_px=6.0,
                 dir=(goal > 0) - (goal < 0), tp_done=abs(goal) == 0.5)
        e._ledger_apply("ETF", "BUY", self.ETF, 40000)
        h = int(8 * (1 - max(0, goal)))
        n = int(-8 * min(0, goal))
        if h:
            p.update(hedge_qty=h, hedge_contract=self.PUT, hedge_px=0.12, hedge_volume_multiple=10000)
            self.verified_option("HEDGE", self.PUT, h)
        if n:
            p.update(qty=n, contract=self.PUT, entry_px=0.12, volume_multiple=10000)
            self.verified_option("OPT", self.PUT, n)
        self.g.target_exposure = goal

    def settle(self):
        for _ in range(10):
            orders = [(oid, o) for oid, o in self.g.orders.items() if o["status"] not in e.ORDER_TERMINAL]
            if not orders:
                break
            for oid, o in orders:
                self.fill(oid, o["qty"] - o["filled"], o["ref"], "fill-" + oid)
        self.assertEqual(self.g.bus.error_count, 0)
        self.assertIsNone(self.g.rebalance)
        self.assertFalse(e._has_pending())

    def check(self, goal):
        self.settle()
        v = exposure.view(e, self.now)
        self.assertEqual(v["target"], goal)
        self.assertAlmostEqual(v["actual"], goal)
        self.assertEqual(e._ledger_qty(self.PUT), self.g.pos["qty"] + self.g.pos["hedge_qty"])

    def test_all_25_locked_transitions(self):
        for old in exposure.LEVELS:
            for new in exposure.LEVELS:
                with self.subTest(old=old, new=new):
                    self.reset()
                    self.seed(old)
                    action = {0: "CLOSE", 1: "OPEN_LONG", -1: "OPEN_SHORT"}.get(new, "TP_HALF")
                    exposure.start(e, dict(action=action, target=new, trigger="breakout" if new else "line"))
                    self.check(new)
                    self.assertEqual(self.g.pos["etf_qty"], 40000)
                    self.assertFalse([m for m in self.messages("ORDER") if m["kind"] == "ETF"])
                    if old == new:
                        self.assertFalse(self.messages("ORDER"))

    def test_next_day_merge(self):
        for close, goal in ((6000, 0), (6200, 1), (5800, -1)):
            with self.subTest(goal=goal):
                self.reset()
                self.seed(0, yesterday=True)
                self.bar("0931", close)
                self.bar("1028", close)
                self.assertFalse(self.messages("ORDER"))
                self.bar("1029", close)
                self.check(goal)
                self.assertEqual(self.g.optimized_day, self.g.cur_day)
                self.assertEqual([m["kind"] for m in self.messages("ORDER")],
                                 {0: ["ETF", "HEDGE"], 1: ["HEDGE"], -1: ["ETF"]}[goal])
                self.assertEqual(self.g.day_trades, int(goal != 0))

    def test_late_optimization_does_not_replay_breakout(self):
        self.seed(0, yesterday=True)
        self.bar("1029", 6200, features_ready=False)
        self.assertFalse(self.messages("ORDER"))
        self.bar("1030", 6200)
        self.check(0)

    def test_long_tp_repeat_reopen_and_tail(self):
        self.seed(1)
        self.g.pos["etf_px"] = 5.8
        self.bar("1029", 6200)
        self.check(0.5)
        self.bar("1029", 6200)
        self.bar("1030", 6200)
        self.assertEqual(len(self.messages("ORDER")), 1)
        self.bar("1129", 6200)
        self.check(1)
        self.assertFalse(self.g.pos["tp_done"])
        self.bar("1455")
        self.check(0)
        self.assertEqual(self.g.pos["hedge_qty"], 8)

    def test_short_tp_reopens_only_at_next_decision(self):
        self.seed(-1)
        self.g.pos["entry_px"] = 0.10
        self.bar("1029", 5800)
        self.check(-0.5)
        self.bar("1029", 5800)
        self.assertEqual(len(self.messages("ORDER")), 1)
        self.bar("1129", 5800)
        self.check(-1)
        self.assertFalse(self.g.pos["tp_done"])

    def test_reverse_needs_deal_and_valid_window(self):
        for expired in (False, True):
            with self.subTest(expired=expired):
                self.reset()
                self.seed(1)
                self.bar("1029", 5800)
                m, = self.messages("ORDER")
                self.assertEqual((m["kind"], m["qty"]), ("HEDGE", 8))
                self.status(m["oid"], 56, 8)
                self.fill(m["oid"], 4, 0.12, "first")
                self.assertEqual(len(self.messages("ORDER")), 1)
                if expired:
                    self.bar("1033", 5800, send=False)
                self.fill(m["oid"], 4, 0.12, "last")
                self.check(0 if expired else -1)
                self.assertEqual(self.g.day_trades, int(not expired))

    def test_mixed_inventory_locked_after_top_up(self):
        self.seed(1, yesterday=True)
        self.g.pos["etf_qty"] = 20000
        e._ledger_set("ETF", self.ETF, 20000)
        self.g.target_exposure = 0.5
        self.bar("1029", 6200)
        self.check(1)
        self.assertEqual(exposure.view(e, self.now)["locked"], 20000)
        self.bar("1030", 5800)
        self.assertEqual(self.messages("ORDER")[-1]["qty"], 20000)
        self.check(0)
        self.assertEqual(self.g.pos["etf_qty"], 20000)
        self.assertEqual(self.g.pos["hedge_qty"], 4)

    def test_tail_supersedes_partial_open(self):
        self.bar("1359", 6200)
        m, = self.messages("ORDER")
        self.fill(m["oid"], 10000, 6, "one")
        self.bar("1455")
        self.assertEqual(self.messages("CANCEL")[-1]["oid"], m["oid"])
        self.assertEqual(len(self.messages("ORDER")), 1)
        self.status(m["oid"], 53, 10000)
        e.on_tick(None)
        self.check(0)
        self.assertEqual(self.g.pos["hedge_qty"], 2)

    def test_drift_and_missing_delta(self):
        self.seed(0)
        self.bar("1031")
        self.seed_option_delta(self.PUT, -0.4)
        self.assertAlmostEqual(exposure.view(e, self.now)["actual"], 0.2)
        e.on_tick(None)
        self.assertFalse(self.messages("ORDER"))
        self.g.option_deltas.clear()
        self.assertIsNone(exposure.view(e, self.now)["actual"])
        self.bar("1455", send=False)
        self.g.option_deltas.clear()
        e.on_bar_ctx(self.g.ctx)
        self.assertFalse(self.messages("ORDER"))
        self.seed_option_delta(self.PUT, -0.4)
        e.on_tick(None)
        self.check(0)
        self.assertEqual(self.g.pos["hedge_qty"], 10)

    def test_conflicting_breakouts(self):
        self.seed(1)
        with patch.object(e, "_alert") as alert:
            self.bar("1029", 6000, upper=5900, lower=6100)
            self.check(0)
            self.assertEqual(alert.call_args.args[1], "breakout_conflict")

    def test_cash_clipping_waits_for_new_snapshot_and_counts_once(self):
        self.bar("1029", 6200, send=False)
        e.on_account_stk({"balance": 500000, "available": 61000})
        e.on_bar_ctx(self.g.ctx)
        first, = self.messages("ORDER")
        self.assertLess(first["qty"], 40000)
        self.fill(first["oid"], first["qty"], 6, "cash")
        e.on_tick(None)
        self.assertEqual(len(self.messages("ORDER")), 1)
        self.assertIsNotNone(self.g.rebalance)
        self.now += 6
        self.update_accounts()
        e.on_tick(None)
        _, second = self.messages("ORDER")
        self.assertEqual(first["qty"] + second["qty"], 40000)
        self.check(1)
        self.assertEqual(self.g.day_trades, 1)

    def test_partly_canceled_plan_uses_live_delta_and_remaining_qty(self):
        self.bar("1029", 5800)
        order, = self.messages("ORDER")
        self.assertEqual(order["qty"], 8)
        self.status(order["oid"], 53, 3)
        e.on_tick(None)
        self.assertEqual(len(self.messages("ORDER")), 1)
        self.seed_option_delta(self.PUT, -0.4)
        self.fill(order["oid"], 3, 0.12, "cancel")
        _, residual = self.messages("ORDER")
        self.assertEqual(residual["qty"], 7)
        self.check(-1)
        self.assertEqual(self.g.day_trades, 1)

    def test_expired_directional_order_is_canceled(self):
        self.bar("1029", 6200)
        m, = self.messages("ORDER")
        self.bar("1033", 6200)
        self.assertEqual(self.messages("CANCEL")[-1]["oid"], m["oid"])
        self.status(m["oid"], 54, 0)
        e.on_tick(None)
        self.check(0)

    def test_risk_blocks_reversal_but_not_protection(self):
        self.seed(1)
        self.bar("1029", 5800)
        first, = self.messages("ORDER")
        self.g.day_trades = e.CFG["max_trades_day"]
        self.fill(first["oid"], 8, 0.12, "hedge")
        self.check(0)
        self.assertEqual(len(self.messages("ORDER")), 1)

    def test_legacy_order_cannot_retry_and_protection_cannot_be_short(self):
        self.seed(1)
        self.assertFalse(e._can_retry(dict(trigger="overnight", status="CANCELED",
                         cancel_accepted=True, recovering=True, leg="ETF", side="SELL",
                         contract=self.ETF, filled=0, qty=40000)))
        for leg, code, side, qty in (("ETF", self.ETF, "SELL", 100), ("HEDGE", self.PUT, "BUY", 9)):
            e.on_intent(dict(action="CLOSE", side=side, leg=leg, contract=code,
                             qty=qty, px=self.g.last_px[code], equity=e._equity()))
        self.assertFalse(self.messages("ORDER"))

    def test_short_to_long_via_zero_with_different_contracts(self):
        self.seed(-1)
        alt = "10000002.SH"
        self.g.pos.update(contract=alt, volume_multiple=12500)
        e._ledger_set("OPT", self.PUT, 0)
        e._ledger_set("OPT", alt, 8)
        self.g.last_px[alt] = 0.12
        self.g.quote_multipliers[e.contract_identity(alt)] = 12500
        self.seed_option_delta(alt, -0.4)
        self.bar("1029", 6200)
        first, = self.messages("ORDER")
        self.assertEqual((first["kind"], first["code"]), ("OPT", alt))
        self.fill(first["oid"], 8, 0.12, "first")
        _, second = self.messages("ORDER")
        self.assertEqual(second["kind"], "HEDGE")
        self.check(1)

    def test_existing_protection_cannot_bypass_premium_budget(self):
        self.seed(0, yesterday=True)
        e.CFG.update(strategy_capital=243000, target_notional=240000/243000)  # 期权额度 3000
        self.bar("1029", 5800)
        first, = self.messages("ORDER")
        self.assertEqual(first["kind"], "ETF")
        self.fill(first["oid"], 40000, 6, "etf")
        _, release = self.messages("ORDER")
        self.assertEqual((release["kind"], release["qty"]), ("HEDGE", 8))
        self.fill(release["oid"], 8, 0.12, "close")
        new = self.messages("ORDER")[-1]
        self.assertEqual((new["kind"], new["qty"]), ("OPT", 2))
        self.assertEqual(self.g.pos["qty"], 0)
        self.fill(new["oid"], 2, 0.12, "capped")
        self.assertEqual(self.g.pos["qty"], 2)
        self.assertIsNotNone(self.g.rebalance)
        self.assertEqual(exposure.view(e, self.now)["gap"], -0.75)

    def test_overnight_short_releases_only_surplus_after_real_fills(self):
        self.seed(-1, yesterday=True)
        self.bar("1029", 5800)
        first, = self.messages("ORDER")
        self.fill(first["oid"], 10000, 6, "etf-1")
        _, release = self.messages("ORDER")
        self.assertEqual((release["kind"], release["qty"]), ("HEDGE", 2))
        self.fill(release["oid"], 2, 0.12, "protect-1")
        self.assertAlmostEqual(exposure.view(e, self.now)["actual"], -1)
        self.check(-1)
        self.assertEqual(self.g.pos["qty"], 8)
        self.assertEqual(self.g.pos["hedge_qty"], 0)
        self.assertEqual(self.g.day_trades, 0)

    def test_reversal_must_be_within_tolerance(self):
        self.seed(1)
        self.bar("1029", 5800, send=False)
        self.seed_option_delta(self.PUT, -0.6)
        e.on_bar_ctx(self.g.ctx)
        self.settle()
        self.assertEqual(self.g.target_exposure, 0)
        self.assertEqual(self.g.pos["hedge_qty"], 7)
        self.assertEqual(self.g.pos["qty"], 0)

    def test_reversal_survives_snapshot_and_waits_for_sync(self):
        from etf_mom import recovery
        self.seed(1)
        self.bar("1029", 5800, send=False)
        self.g.option_deltas.clear()
        e.on_bar_ctx(self.g.ctx)
        self.assertFalse(self.messages("ORDER"))
        snapshot = recovery._capture_state(e).args[1]
        self.reset()
        e._commit_snapshot(e._parse_snapshot(snapshot, 2))
        self.g.pos_synced = False
        e.on_tick(None)
        self.assertFalse(self.messages("ORDER"))
        self.assertEqual((self.g.rebalance["stage"], self.g.target_exposure), (0, -1))
        self.g.pos_synced = True
        e.on_tick(None)
        self.check(-1)
        self.assertEqual([m["kind"] for m in self.messages("ORDER")], ["HEDGE", "OPT"])

    def test_legacy_plan_never_releases_automatically(self):
        self.seed(0, yesterday=True)
        p = self.g.pos
        p.update(hedge_done_qty=40000, dir=1)
        e._start_hedge_release()
        snap = dict(day="20261204", pos=p, ledger=self.g.ledger)
        new = e._parse_snapshot(snap, 2)
        e._commit_snapshot(new)
        self.g.cur_day = "20261207"
        self.g.pos_synced = True
        self.bar("0931")
        e.on_tick(None)
        self.assertEqual(exposure.target(self.g), 0)
        self.assertFalse(self.messages("ORDER"))


if __name__ == "__main__":
    unittest.main()

