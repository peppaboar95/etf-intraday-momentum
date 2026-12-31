import datetime
import json
import mmap
import os
import queue
import sqlite3
import struct
import subprocess
import sys
import tempfile
import textwrap
import threading
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call, patch

import engine
import market_adapter
import qmt_adapter_opt
import qmt_adapter_stk
from etf_mom import alerts, market_store, shm_protocol


class EngineTestCase(unittest.TestCase):
    OPTION_MULTIPLE = 10_000

    def setUp(self):
        config = patch.dict(engine.CFG, persist=False, verbose=False,
                            audit_enabled=False)
        state = patch.object(engine, "g", engine.G())
        config.start()
        self.addCleanup(config.stop)
        self.g = state.start()
        self.addCleanup(state.stop)
        engine.bootstrap()
        self.now = datetime.datetime(2026, 12, 7, 10, 29, 5,
                                     tzinfo=engine.MARKET_TZ).timestamp()
        clock = patch.object(engine.time, "time", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.g.cur_day = "20261207"
        self.g.ctx = {"ts": "202612071029"}
        self.connect()
        self.g.pos_synced = True
        self.update_accounts()

    def connect(self):
        self.g.gw = Mock()
        self.g.gw.alive.return_value = True
        self.g.gw.send.return_value = True

    def update_accounts(self):
        engine.on_account_opt({"balance": 500_000, "available": 500_000})
        engine.on_account_stk({"balance": 500_000, "available": 500_000})

    def seed_option_multiplier(self, code):
        self.g.quote_multipliers.setdefault(shm_protocol.contract_identity(code),
                                             self.OPTION_MULTIPLE)

    def seed_option_delta(self, code, delta=-0.5, underlying_at=None):
        engine.on_greeks({"code": code, "delta": delta, "option_at": self.now,
                          "underlying_at": self.now if underlying_at is None else underlying_at})

    def order(self, action, side, leg, code, qty, price, **extra):
        if leg in engine.OPTION_LEGS:
            self.seed_option_multiplier(code)
            if side == "BUY":
                self.seed_option_delta(code, extra.get("delta", -0.5))
        intent = {
            "action": action, "side": side, "leg": leg, "contract": code,
            "qty": qty, "px": price, "equity": 1_000_000.0, "ref_px": 6.0,
        }
        intent.update(extra)
        self.g.bus.dispatch("intent", intent)
        return self.g.gw.send.call_args[0][0]["oid"]

    def fill(self, oid, qty, price, deal_id=None):
        message = {"oid": oid, "qty": qty, "price": price}
        if deal_id is not None:
            message["deal_id"] = deal_id
        profile = "stk" if self.g.orders[oid]["leg"] == "ETF" else "opt"
        self.g.bus.dispatch(profile + ".rpt.deal", message)

    def messages(self, message_type):
        return [args[0] for args, _ in self.g.gw.send.call_args_list
                if args[0]["t"] == message_type]

    def verified_option(self, leg, code, qty):
        self.seed_option_multiplier(code)
        engine._ledger_apply(leg, "BUY", code, qty)


class OpeningFillTests(EngineTestCase):
    def test_etf_partial_fills_and_round_trip(self):
        code = engine.CFG["etf_code"]
        oid = self.order("OPEN_LONG", "BUY", "ETF", code, 100, 6.0)
        self.fill(oid, 40, 6.0, "first")
        self.assertEqual(self.g.orders[oid]["filled"], 40)
        self.assertTrue(engine._has_pending())

        self.g.pos["tp_done"] = True
        self.g.pos["odd_unhedged"] = 5
        self.fill(oid, 60, 7.0, "second")
        self.assertEqual(self.g.pos["etf_qty"], 100)
        self.assertAlmostEqual(self.g.pos["etf_px"], 6.60)
        self.assertEqual(self.g.pos["etf_day"], "20261207")
        self.assertEqual(self.g.pos["entry_ts"], "202612071029")
        self.assertTrue(self.g.pos["tp_done"])
        self.assertEqual(self.g.pos["odd_unhedged"], 5)
        self.assertEqual(self.g.orders[oid]["filled"], 100)
        self.assertEqual(self.g.orders[oid]["status"], "FILLED")
        self.assertEqual(self.g.day_trades, 1)

        self.g.cur_day = "20261208"
        self.now += 86400
        self.update_accounts()
        close_oid = self.order("CLOSE", "SELL", "ETF", code, 100, 7.0)
        self.fill(close_oid, 100, 7.0)
        fee = (100 * 7.0 + 40 * 6.0 + 60 * 7.0) * engine.CFG["etf_commission_rate"]
        self.assertAlmostEqual(self.g.realized, 40.0 - fee)
        self.assertFalse(engine._has_legs())

        next_oid = self.order("OPEN_LONG", "BUY", "ETF", code, 100, 6.5)
        self.fill(next_oid, 100, 6.5, "first")
        self.assertEqual(self.g.pos["etf_qty"], 100)
        self.assertEqual(self.g.pos["etf_px"], 6.5)
        self.assertEqual(self.g.orders[next_oid]["status"], "FILLED")
        self.assertEqual(self.g.day_trades, 2)

    def test_option_full_order_status_can_arrive_before_partial_fills(self):
        code = "10000001.SH"
        multiple = 12_345
        engine.on_quote({"code": code, "volume_multiple": multiple})
        oid = self.order("OPEN_SHORT", "BUY", "OPT", code, 3, 0.10)
        self.g.bus.dispatch("opt.rpt.order_st", {"oid": oid, "status": 56, "filled": 3})
        self.assertEqual(self.g.orders[oid]["status"], "WAIT_DEALS")
        self.assertEqual(self.g.pos["qty"], 0)
        self.assertEqual(self.g.day_trades, 0)

        self.fill(oid, 1, 0.10, "first")
        self.assertEqual(self.g.pos["qty"], 1)
        self.assertTrue(engine._has_pending())
        self.fill(oid, 2, 0.22, "second")
        self.assertEqual(self.g.pos["contract"], code)
        self.assertEqual(self.g.pos["qty"], 3)
        self.assertAlmostEqual(self.g.pos["entry_px"], 0.18)
        self.assertEqual(self.g.orders[oid]["filled"], 3)
        self.assertEqual(self.g.day_trades, 1)
        self.assertFalse(engine._has_pending())

        close_oid = self.order("CLOSE", "SELL", "OPT", code, 3, 0.25)
        engine._clear_market_session()
        self.fill(close_oid, 3, 0.25, "close")
        fee = 3 * engine.CFG["opt_commission"] * 2
        self.assertAlmostEqual(self.g.realized, 0.07 * 3 * multiple - fee)
        self.assertFalse(engine._has_legs())

    def test_duplicate_option_fill_is_ignored_during_and_after_completion(self):
        oid = self.order("OPEN_SHORT", "BUY", "OPT", "10000001.SH", 3, 0.10)
        self.fill(oid, 1, 0.10, "first")
        self.fill(oid, 1, 0.10, "first")
        self.assertEqual(self.g.orders[oid]["filled"], 1)
        self.assertEqual(self.g.pos["qty"], 1)
        self.fill(oid, 2, 0.22, "second")
        self.fill(oid, 2, 0.22, "second")
        self.assertEqual(self.g.orders[oid]["filled"], 3)
        self.assertEqual(self.g.pos["qty"], 3)
        self.assertAlmostEqual(self.g.pos["entry_px"], 0.18)
        self.assertEqual(self.g.day_trades, 1)

class TimedEngineTestCase(EngineTestCase):
    ETF = "510500.SH"
    PUT = "10000001.SH"

    def update_quotes(self, close=5800, prices=None):
        now = datetime.datetime.fromtimestamp(self.now, engine.MARKET_TZ)
        ts = now.strftime("%Y%m%d%H%M")
        self.g.ctx = {"ts": ts, "hhmm": ts[8:], "close": close, "upper": 6100,
                      "lower": 6000, "exit_up": 6050, "exit_dn": 5950,
                      "vwap": 6000, "stop_rate": 0.02}
        prices = prices or {self.ETF: 6.0, self.PUT: 0.12}
        self.g.last_px.update(prices)
        for code in prices:
            if engine._is_option_code(code):
                self.seed_option_multiplier(code)
                self.seed_option_delta(code)
        self.g.last_quote_ts.update({code: ts for code in self.g.last_px})
        self.update_accounts()

    def status(self, oid, state, filled, source="callback"):
        profile = self.g.orders[oid]["profile"]
        self.g.bus.dispatch(profile + ".rpt.order_st", {
            "oid": oid, "status": state, "filled": filled,
            "broker_id": "1234", "source": source,
        })

    def cancel_result(self, oid, accepted=True):
        profile = self.g.orders[oid]["profile"]
        self.g.bus.dispatch(profile + ".rpt.cancel_result",
                            {"oid": oid, "broker_id": "1234", "accepted": accepted})

    def start_cancel(self, oid, filled=0):
        profile = self.g.orders[oid]["profile"]
        self.g.bus.dispatch(profile + ".rpt.order_ack", {"oid": oid})
        self.now += 61
        engine.on_tick(None)
        self.status(oid, 55 if filled else 50, filled, "query")
        self.assertEqual(self.messages("CANCEL")[-1]["oid"], oid)
        self.cancel_result(oid)

    def assert_pending(self, oid, status):
        self.assertEqual(self.g.orders[oid]["status"], status)
        self.assertTrue(engine._has_pending())


class DailyEquityTests(TimedEngineTestCase):
    DAY = "20261207"

    def setUp(self):
        super().setUp()
        self.reset_engine()

    def reset_engine(self, day=DAY):
        engine.bootstrap()
        self.connect()
        self.g.cur_day = day
        self.g.pos_synced = True

    def account(self, profile, balance):
        self.g.bus.dispatch(profile + ".rpt.account",
                            {"balance": balance, "available": balance})

    def first_index_bar(self, day):
        engine.on_bar({"code": engine.CFG["index_code"], "ts": day + "1029",
                                           "o": 6000, "h": 6000, "l": 6000, "c": 6000, "v": 1})

    def test_both_account_report_orders_lock_full_equity_and_enforce_drawdown(self):
        for first, second in (("stk", "opt"), ("opt", "stk")):
            with self.subTest(first=first):
                self.reset_engine()
                self.g.last_px[self.ETF] = 6.0
                self.g.ctx = {"ts": self.DAY + "1029"}
                self.g.last_quote_ts[self.ETF] = self.g.ctx["ts"]
                self.account(first, 500_000)
                self.account(first, 500_000)
                self.assertEqual(self.g.day_start_equity, 0)
                self.g.bus.dispatch("signal", {"action": "OPEN_LONG"})
                self.assertFalse(self.messages("ORDER"))
                self.account(second, 500_000)
                self.assertEqual(self.g.day_start_equity, 1_000_000)
                self.assertEqual(self.g.day_start_equity_day, self.DAY)
                self.account(first, 480_100)
                self.assertFalse(engine._daily_loss_breached())
                for balance in (470_000, 460_000):
                    self.account(first, balance)
                    self.assertTrue(engine._daily_loss_breached())
                    self.g.bus.dispatch("signal", {"action": "OPEN_LONG"})
                    self.assertFalse(self.messages("ORDER"))
                self.assertEqual(self.g.day_start_equity, 1_000_000)
                self.account(first, 480_100)
                self.g.bus.dispatch("signal", {"action": "OPEN_LONG"})
                order, = self.messages("ORDER")
                self.assertEqual(order["kind"], "ETF")

    def test_rollover_requires_both_accounts_and_keeps_new_day_pre_bar_report(self):
        self.update_accounts()
        self.now += 24 * 60 * 60
        day = "20261208"
        self.account("opt", 450_000)
        self.first_index_bar(day)
        self.assertIsNone(engine._account_equity(day))
        self.assertEqual(self.g.day_start_equity, 0)
        self.assertTrue(engine._directional_open_block())
        self.account("stk", 460_000)
        self.assertEqual(self.g.day_start_equity_day, day)
        self.assertEqual(self.g.day_start_equity, 910_000)
        self.assertFalse(engine._directional_open_block())

    def test_snapshot_reuses_verified_baseline_only_on_same_day(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "state.json"
            with patch.dict(engine.CFG, persist=True, state_file=str(path)):
                self.update_accounts()
                self.assertTrue(engine.save_state())
                state = json.loads(path.read_text(encoding="utf-8"))
                self.assertEqual(state["day_start_equity_day"], self.DAY)
                engine.bootstrap()
                self.assertEqual(self.g.day_start_equity, 1_000_000)
                self.account("opt", 500_000)
                self.assertTrue(engine._directional_open_block())
                self.account("stk", 470_000)
                self.assertEqual(self.g.day_start_equity, 1_000_000)
                self.assertTrue(engine._daily_loss_breached())

                self.now += 24 * 60 * 60
                engine.bootstrap()
                self.assertEqual(self.g.day_start_equity, 0)
                self.assertTrue(engine._directional_open_block())

    def test_intent_risk_blocks_directional_buys_but_allows_close_and_hedge(self):
        for condition in ("missing_funds", "drawdown"):
            with self.subTest(condition=condition):
                self.reset_engine()
                self.account("opt", 500_000)
                if condition == "drawdown":
                    self.account("stk", 500_000)
                    self.account("opt", 470_000)
                self.seed_option_multiplier(self.PUT)
                self.seed_option_delta(self.PUT)
                for action, leg, code, qty, px in (("OPEN_LONG", "ETF", self.ETF, 100, 6.0),
                                                   ("OPEN_SHORT", "OPT", self.PUT, 1, 0.12)):
                    engine.on_intent({"action": action, "side": "BUY", "leg": leg,
                                      "contract": code, "qty": qty, "px": px, "equity": 1_000_000})
                self.assertFalse(self.messages("ORDER"))
                self.g.pos.update(dir=1, etf_qty=10_000, etf_px=6.0, etf_day="20261204")
                self.order("CLOSE", "SELL", "ETF", self.ETF, 100, 6.0)
                self.order("CLOSE", "BUY", "HEDGE", self.PUT, 1, 0.12)
                self.assertEqual([(order["leg"], order["side"]) for order in self.g.orders.values()],
                                 [("ETF", "SELL"), ("HEDGE", "BUY")])

    def test_canceled_opening_cannot_replace_after_drawdown(self):
        self.update_quotes(close=6200)
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0, trigger="breakout")
        self.start_cancel(oid)
        self.status(oid, 54, 0)
        self.update_quotes(close=6200)
        self.account("opt", 470_000)
        with patch.object(engine, "on_intent", wraps=engine.on_intent) as submit:
            engine.on_tick(None)
        self.assertEqual(submit.call_args.args[0]["parent_oid"], oid)
        order, = self.messages("ORDER")
        self.assertEqual(order["oid"], oid)


class OrderRecoveryTests(TimedEngineTestCase):
    def request_resync(self, oid):
        self.g.bus.dispatch("stk.rpt.deal", {"oid": oid, "qty": 1, "price": 6.0})

    def position_reply(self, profile, request_id, items):
        self.g.bus.dispatch(profile + ".rpt.position",
                            {"items": items, "request_id": request_id})

    def test_legacy_option_fill_waits_across_restart_for_quote_multiplier(self):
        with tempfile.TemporaryDirectory() as scratch:
            engine.CFG.update(persist=True, state_file=str(Path(scratch) / "state.json"))
            open_oid = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 2, 0.10)
            self.fill(open_oid, 2, 0.10, "open")
            close_oid = self.order("CLOSE", "SELL", "OPT", self.PUT, 1, 0.20)
            del self.g.orders[close_oid]["volume_multiple"]
            del self.g.pos["volume_multiple"]
            engine.save_state(force=True)

            engine.bootstrap()
            self.connect()
            self.status(close_oid, 56, 1)
            self.fill(close_oid, 1, 0.20, "close")
            self.fill(close_oid, 1, 0.20, "close")
            self.assertEqual(list(self.g.orders[close_oid]["deferred_deals"]), ["close"])
            self.assertEqual(self.messages("SUB")[-1]["codes"], [self.PUT])
            self.assertEqual(self.g.pos["qty"], 2)
            self.assertEqual(self.g.realized, -2 * engine.CFG["opt_commission"])

            self.assertTrue(engine.save_state(force=True))
            engine.bootstrap()
            self.connect()
            self.assertEqual(list(self.g.orders[close_oid]["deferred_deals"]), ["close"])
            engine.on_quote({"code": self.PUT + "O", "volume_multiple": 12_345})
            self.fill(close_oid, 1, 0.20, "close")
            self.assertEqual(self.g.orders[close_oid]["status"], "FILLED")
            self.assertEqual(self.g.orders[close_oid]["volume_multiple"], 12_345)
            self.assertNotIn("deferred_deals", self.g.orders[close_oid])
            self.assertEqual(self.g.pos["qty"], 1)
            self.assertEqual(self.g.pos["volume_multiple"], 12_345)
            # 平仓按乘数 12345 计价，释放的原始单张成本仍是 1000 元。
            self.assertAlmostEqual(self.g.realized, 2469 - 1000 - 3 * engine.CFG["opt_commission"])
            self.assertAlmostEqual(self.g.pos["premium_cost"]["OPT"], 1000)

    def test_active_resync_reconciles_both_previously_synced_profiles(self):
        self.g.synced = dict.fromkeys(engine.CFG["profiles"], True)
        self.g.pos.update(dir=1, etf_qty=100, etf_px=6.0, etf_day="20261204", hedge_qty=2, hedge_contract=self.PUT)
        self.verified_option("HEDGE", self.PUT, 2)
        self.request_resync("unknown-a")
        request_id = self.messages("QUERY")[-1]["request_id"]
        self.assertFalse(self.g.pos_synced)
        self.assertEqual(self.g.synced, {"stk": False, "opt": False})

        self.position_reply("opt", request_id, [{"code": self.PUT, "volume": 1, "side_flag": 0}])
        self.assertFalse(self.g.pos_synced)
        self.assertEqual(self.g.pos["hedge_qty"], 2)
        self.position_reply("stk", request_id, [{"code": self.ETF, "volume": 50}])
        self.assertTrue(self.g.pos_synced)
        self.assertIsNone(self.g.position_request)
        self.assertEqual(self.g.synced, {"stk": True, "opt": True})
        self.assertEqual((self.g.pos["etf_qty"], self.g.pos["hedge_qty"]), (50, 1))
        order = self.order("CLOSE", "SELL", "ETF", self.ETF, 50, 6.0)
        self.assertIn(order, self.g.orders)

    def test_resync_discards_earlier_account_snapshot_and_stale_parts(self):
        self.request_resync("unknown-a")
        first = self.messages("QUERY")[-1]["request_id"]
        self.position_reply("opt", first, [])
        self.now += 0.5
        self.request_resync("unknown-b")
        self.position_reply("stk", first, [])
        self.assertFalse(self.g.pos_synced)

        self.now += 1.5
        engine.on_tick(None)
        second = self.messages("QUERY")[-1]["request_id"]
        base = {"request_id": second, "snapshot": "new-batch", "total": 2}
        stock = {"code": self.ETF, "volume": 50}
        engine.on_position_stk(dict(base, part=0, items=[stock]))
        engine.on_position_stk({"request_id": first, "snapshot": "stale", "part": 0,
                                "total": 1, "items": []})
        engine.on_position_stk(dict(base, part=1, items=[]))
        self.assertFalse(self.g.pos_synced)
        self.position_reply("opt", second, [])
        self.assertTrue(self.g.pos_synced)
        self.assertEqual(self.g.broker_pos, [stock])

    def test_incomplete_position_payload_cannot_be_used_as_empty_position(self):
        self.g.pos.update(dir=1, etf_qty=100, etf_px=6.0)
        self.request_resync("unknown-a")
        request_id = self.messages("QUERY")[-1]["request_id"]
        self.position_reply("opt", request_id, [])
        incomplete = (
            {"request_id": request_id},
            {"request_id": request_id, "items": None},
            {"request_id": request_id, "items": [{"code": self.ETF}]},
            {"request_id": request_id, "snapshot": "bad", "part": 0, "total": 1},
            {"request_id": request_id, "snapshot": "bad", "part": 0, "items": []},
        )
        for message in incomplete:
            engine.on_position_stk(message)
            self.assertFalse(self.g.pos_synced)
            self.assertEqual(self.g.pos["etf_qty"], 100)
        self.position_reply("stk", request_id, [])
        self.assertTrue(self.g.pos_synced)
        self.assertEqual(self.g.pos["etf_qty"], 0)

    def test_timeout_missing_and_pending_cancel_do_not_unblock(self):
        self.update_quotes(close=6200)
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0, trigger="breakout")
        engine.on_order_ack({"oid": oid})
        self.now += 61
        engine.on_tick(None)
        self.assert_pending(oid, "UNKNOWN")
        self.assertEqual(self.messages("QUERY")[-1]["profile"], "stk")
        engine.on_order_query_err({"oid": oid, "missing": True}, "stk")
        engine.on_signal({"action": "OPEN_LONG"})
        self.assertEqual(len(self.messages("ORDER")), 1)
        self.status(oid, 50, 0, "query")
        self.cancel_result(oid)
        self.status(oid, 51, 0)
        self.now += 10
        self.update_quotes(close=6200)
        engine.on_tick(None)
        engine.on_signal({"action": "OPEN_LONG"})
        self.assert_pending(oid, "CANCEL_PENDING")
        self.assertEqual(len(self.messages("ORDER")), 1)
        self.assertEqual(len(self.messages("CANCEL")), 1)

    def restart_with_missing_order(self, acknowledged=False):
        class Interrupted(BaseException):
            pass

        if acknowledged:
            oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
            engine.on_order_ack({"oid": oid}, "stk")
            self.assertTrue(engine.save_state(force=True))
        else:
            with patch.object(self.g.gw, "send", side_effect=Interrupted):
                with self.assertRaises(Interrupted):
                    engine.on_intent({"action": "OPEN_LONG", "side": "BUY", "leg": "ETF",
                                      "contract": self.ETF, "qty": 100, "px": 6.0,
                                      "equity": 1_000_000})
            oid, = self.g.orders
        engine.bootstrap()
        self.connect()
        engine._start_open_order_scan()
        for profile in ("stk", "opt"):
            self.scan(profile, [])
        self.assertTrue(self.g.restarting_orders)
        self.now += engine.CFG["order_timeout"]
        engine.on_tick(None)
        return oid

    def complete_missing_round(self, oid, *, stock=(), absent=True, open_error=False):
        request = self.g.missing_order_round["id"]
        engine.on_open_orders({"request_id": request, "items": []}, "stk")
        engine.on_open_orders({"request_id": request, "items": [],
                               "error": "cache unavailable" if open_error else ""}, "opt")
        self.position_reply("opt", request, [])
        self.position_reply("stk", request, list(stock))
        engine.on_order_lookup({"oid": oid, "request_id": request, "absent": absent}, "stk")
        return request

    def live_missing_order(self):
        self.update_quotes()
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.)
        engine.on_order_ack({"oid": oid}, "stk")
        self.now += 61
        engine._poll_orders(self.now)
        self.assertIsNone(self.g.missing_order_round)
        engine.on_order_query_err({"oid": oid, "missing": True}, "stk")
        engine._poll_orders(self.now)
        return oid

    def test_intraday_requires_three_rounds_refreshes_cash_and_reopens_on_late_fill(self):
        oid = self.live_missing_order()
        ids = set()
        for n in range(3):
            self.update_accounts()
            engine._poll_orders(self.now)
            ids.add(self.complete_missing_round(oid))
            if n < 2:
                self.assert_pending(oid, "UNKNOWN")
                self.assertEqual(self.g.missing_order_passes, n + 1)
                self.now += 5
        self.assertEqual(len(ids), 3)
        self.assertEqual(self.g.orders[oid]["status"], "REJECTED")
        self.assertFalse(self.g.restarting_orders)
        self.assertTrue(self.g.pos_synced)
        self.assertEqual(len(self.messages("ORDER")), 1)
        self.assertFalse(self.messages("CANCEL"))
        self.update_accounts()
        self.assertEqual(engine.portfolio.cash(engine, "stk", self.now), 0)
        self.now += 1
        self.update_accounts()
        self.assertEqual(engine.portfolio.cash(engine, "stk", self.now), 500000)
        self.fill(oid, 100, 6., "late")
        self.assertTrue(self.g.orders[oid]["auto_resolution_reopened"])
        self.assertTrue(self.g.restarting_orders)
        self.assertFalse(self.g.pos_synced)
        self.assertEqual(self.g.pos["etf_qty"], 100)

    def test_intraday_query_failure_wrong_profile_or_contradiction_never_release(self):
        oid = self.live_missing_order()
        self.complete_missing_round(oid)
        engine.on_order_query_err({"oid": oid, "missing": False}, "stk")
        self.assertEqual(self.g.missing_order_passes, 0)
        engine.on_order_query_err({"oid": oid, "missing": True}, "opt")
        self.now += 5
        engine._poll_orders(self.now)
        self.assertIsNone(self.g.missing_order_round)
        engine.on_order_query_err({"oid": oid, "missing": True}, "stk")
        engine._poll_orders(self.now)
        self.complete_missing_round(oid, stock=[dict(code=self.ETF, volume=100)])
        self.assertEqual(self.g.missing_order_passes, 0)
        self.now += 5
        engine._poll_orders(self.now)
        request = self.g.missing_order_round["id"]
        engine.on_order_lookup(dict(oid=oid, request_id=request, found=True, absent=True), "stk")
        self.now += 5
        engine.on_order_query_err({"oid": oid, "missing": True}, "stk")
        engine._poll_orders(self.now)
        self.assertIsNone(self.g.missing_order_round)
        self.assertTrue(self.g.orders[oid]["broker_seen"])
        self.assert_pending(oid, "UNKNOWN")

    def test_open_order_evidence_survives_empty_rescan(self):
        oid = self.live_missing_order()
        self.scan("stk", [dict(oid=oid, code=self.ETF)], self.g.missing_order_round["id"])
        self.scan("stk", [])
        self.scan("opt", [])
        self.now += 6
        engine._poll_orders(self.now)
        self.assertTrue(self.g.orders[oid]["broker_seen"])
        self.assertIsNone(self.g.missing_order_round)
        self.assert_pending(oid, "UNKNOWN")

    def test_funds_hint_needs_confirmed_rejection_and_redacts_raw_error(self):
        self.update_quotes()
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.)
        with patch.object(engine, "log") as log:
            engine.on_order_err(dict(oid=oid, source="order_error_callback", code=self.ETF,
                                     reason_code="funds", msg="sensitive"), "stk")
            self.assert_pending(oid, "UNKNOWN")
            self.status(oid, 57, 0)
            self.assertEqual(self.g.orders[oid]["status"], "REJECTED")
            self.assertIn("可用资金不足", log.call_args.args[0])
            self.assertIn("券商确认废单", log.call_args.args[0])
            self.assertNotIn("sensitive", str(log.call_args_list))

    def test_intraday_failed_save_does_not_release(self):
        oid = self.live_missing_order()
        with patch.object(engine, "save_state", return_value=False) as save:
            for n in range(3):
                engine._poll_orders(self.now)
                self.complete_missing_round(oid)
                self.now += 5
            save.assert_called_once_with(force=True)
        self.assert_pending(oid, "UNKNOWN")
        self.assertNotIn("auto_resolved_at", self.g.orders[oid])

    def test_query_log_throttled_per_reason_without_slowing_queries(self):
        oid = self.live_missing_order()
        self.g.query_notices.clear()
        with patch.object(engine, "log") as log, patch.object(engine.time, "monotonic", return_value=1) as clock:
            for _ in range(3):
                for missing in (True, False):
                    engine.on_order_query_err(dict(oid=oid, missing=missing, msg="sensitive"), "stk")
            self.assertEqual(log.call_count, 2)
            clock.return_value = 61
            engine.on_order_query_err(dict(oid=oid, missing=True), "stk")
            self.assertEqual(log.call_count, 3)
            self.assertNotIn("sensitive", str(log.call_args_list))

    def test_restarted_missing_order_requires_three_rounds_and_handles_late_broker_report(self):
        for acknowledged in (False, True):
            with self.subTest(acknowledged=acknowledged), tempfile.TemporaryDirectory() as scratch:
                self.now = datetime.datetime(2026, 12, 7, 10, 29, 5,
                                             tzinfo=engine.MARKET_TZ).timestamp()
                engine.CFG.update(persist=True, state_file=str(Path(scratch) / "state.json"))
                engine.bootstrap()
                self.connect()
                self.g.cur_day = "20261207"
                self.g.pos_synced = True
                self.update_quotes()
                oid = self.restart_with_missing_order(acknowledged)
                for passed in range(3):
                    self.assertFalse(self.g.pos_synced)
                    last_request = self.complete_missing_round(oid)
                    if passed < 2:
                        self.assertNotIn("auto_resolved_at", self.g.orders[oid])
                        self.now += 5
                        engine.on_tick(None)
                self.assertEqual(self.g.orders[oid]["status"], "REJECTED")
                saved = json.loads(Path(engine.CFG["state_file"]).read_text(encoding="utf-8"))
                self.assertEqual(saved["orders"][oid]["auto_resolved_at"], self.now)
                engine.on_tick(None)
                request = self.g.position_request["id"]
                self.assertNotEqual(request, last_request)
                for profile in ("opt", "stk"):
                    self.position_reply(profile, request, [])
                self.assertTrue(self.g.pos_synced)
                self.assertFalse(self.messages("ORDER"))

                self.status(oid, 56, 100)
                self.assertTrue(self.g.restarting_orders)
                self.assertFalse(self.g.pos_synced)
                self.assertEqual(self.g.orders[oid]["status"], "WAIT_DEALS")
                self.fill(oid, 100, 6.0, "late-fill")
                self.assertEqual(self.g.pos["etf_qty"], 100)
                self.assertTrue(self.g.orders[oid]["auto_resolution_reopened"])

    def test_missing_order_reconciliation_resets_on_mismatch_query_error_or_incomplete_round(self):
        with tempfile.TemporaryDirectory() as scratch:
            engine.CFG.update(persist=True, state_file=str(Path(scratch) / "state.json"))
            oid = self.restart_with_missing_order()
            for failure in ("mismatch", "query_error", "scan_error", "timeout"):
                with self.subTest(failure=failure):
                    old = self.complete_missing_round(oid)
                    self.assertEqual(self.g.missing_order_passes, 1)
                    self.now += 5
                    engine.on_tick(None)
                    engine.on_order_lookup({"oid": oid, "request_id": old, "absent": True}, "stk")
                    if failure == "timeout":
                        self.assertFalse(self.g.missing_order_round["lookups"])
                    else:
                        self.complete_missing_round(
                            oid, stock=[{"code": self.ETF, "volume": 100}] if failure == "mismatch" else [],
                            absent=failure != "query_error", open_error=failure == "scan_error")
                    self.now += 5
                    engine.on_tick(None)
                    self.assertEqual(self.g.missing_order_passes, 0)
                    self.assertFalse(self.g.pos_synced)
                    self.assertNotIn("auto_resolved_at", self.g.orders[oid])

    def test_broker_evidence_excludes_missing_order_even_after_restart(self):
        for proof in ("status", "lookup"):
            with self.subTest(proof=proof), tempfile.TemporaryDirectory() as scratch:
                engine.CFG.update(persist=True, state_file=str(Path(scratch) / "state.json"))
                engine.bootstrap()
                self.connect()
                self.g.cur_day = "20261207"
                self.g.pos_synced = True
                self.update_quotes()
                oid = self.restart_with_missing_order()
                if proof == "status":
                    self.status(oid, 50, 0)
                else:
                    request = self.g.missing_order_round["id"]
                    engine.on_order_lookup({"oid": oid, "request_id": request,
                                            "absent": False, "found": True}, "stk")
                for _ in range(4):
                    self.now += 5
                    engine.on_tick(None)
                    engine.on_order_query_err({"oid": oid, "missing": True}, "stk")
                    self.assertIsNone(self.g.missing_order_round)
                self.assertTrue(self.g.restarting_orders)
                self.assertFalse(self.g.pos_synced)

    def test_partial_fill_orders_wait_for_deals_then_retry_remaining_sell(self):
        for fill_first in (False, True):
            with self.subTest(fill_first=fill_first):
                engine.bootstrap()
                self.connect()
                self.g.cur_day = "20261207"
                self.g.pos_synced = True
                self.g.synced = dict.fromkeys(engine.CFG["profiles"], True)
                self.g.pos.update(dir=1, etf_qty=100, etf_px=5.0, etf_day="20261204", entry_day="20261204")
                self.update_quotes()
                engine.on_position_stk({"items": [{"code": self.ETF, "volume": 100,
                                                   "can_use": 100}]})
                oid = self.order("CLOSE", "SELL", "ETF", self.ETF, 100, 6.0, trigger="line")
                self.start_cancel(oid, filled=40)
                if fill_first:
                    self.fill(oid, 40, 6.0, "sell-1")
                    self.assert_pending(oid, "CANCEL_PENDING")
                self.status(oid, 53, 40)
                if not fill_first:
                    self.assert_pending(oid, "WAIT_DEALS")
                    engine.on_tick(None)
                    self.assertEqual(len(self.messages("ORDER")), 1)
                    self.fill(oid, 40, 6.0, "sell-1")
                self.fill(oid, 40, 6.0, "sell-1")
                self.update_quotes()
                engine.on_position_stk({"items": [{"code": self.ETF, "volume": 60,
                                                   "can_use": 60}]})
                engine.on_tick(None)
                original, replacement = self.messages("ORDER")
                self.assertEqual(original["oid"], oid)
                self.assertNotEqual(replacement["oid"], oid)
                self.assertEqual(replacement["qty"], 60)
                self.assertEqual(self.g.pos["etf_qty"], 60)
                self.status(oid, 53, 40)
                engine.on_tick(None)
                self.assertEqual(len(self.messages("ORDER")), 2)

    def test_exhausted_window_stale_quotes_full_or_rejected_do_not_retry(self):
        for condition in ("expired", "stale", "reversed", "full", "rejected"):
            with self.subTest(condition=condition):
                engine.bootstrap()
                self.connect()
                self.g.cur_day = "20261207"
                self.g.pos_synced = True
                self.update_quotes()
                oid = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 3, 0.10,
                                 trigger="breakout", expiry="20261223", strike=6.0, delta=-0.5)
                self.start_cancel(oid)
                if condition == "expired":
                    self.now += 120
                if condition == "full":
                    self.fill(oid, 3, 0.10, "full")
                    self.status(oid, 56, 3)
                elif condition == "rejected":
                    self.status(oid, 57, 0)
                else:
                    self.status(oid, 54, 0)
                self.update_quotes(close=6200 if condition == "reversed" else 5800)
                if condition == "stale":
                    self.g.last_quote_ts[self.PUT] = "202612070930"
                engine.on_tick(None)
                self.assertEqual(len(self.messages("ORDER")), 1)
                if condition == "stale":
                    self.assertFalse(self.g.orders[oid].get("retry_used"))
                    self.assertTrue(engine._has_pending())
                    self.now += engine.CFG["open_retry_sec"]
                    self.update_quotes()
                    engine.on_tick(None)
                    self.assertEqual(len(self.messages("ORDER")), 1)
                self.assertFalse(engine._has_pending())

    def test_option_retry_waits_for_fresh_underlying_and_uses_latest_delta(self):
        with patch.dict(engine.CFG, allow_short=True, retry_quote_sec=30,
                        strategy_capital=300_000.0, target_notional=0.8, max_notional_x=1.2):
            self.g.day_start_equity_day = ""
            self.update_quotes()
            original = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 10, 0.12,
                                  trigger="breakout", expiry="20261223", strike=6.0)
            self.start_cancel(original)
            self.status(original, 54, 0)
            self.update_quotes(prices={self.ETF: 6.0})
            self.seed_option_delta(self.PUT, -0.8, underlying_at=self.now - 31)
            engine._retry_canceled_order(self.now)
            self.assertFalse(self.g.orders[original].get("retry_used"))
            self.assertEqual(len(self.messages("ORDER")), 1)

            self.seed_option_delta(self.PUT, -0.8)
            engine._retry_canceled_order(self.now)
            _, replacement = self.messages("ORDER")
            self.assertEqual(replacement["qty"], 5)
            self.assertEqual(self.g.orders[replacement["oid"]]["delta"], -0.8)

    def test_status_reordering_and_ambiguous_order_error_keep_booking_safe(self):
        self.update_quotes()
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0, trigger="breakout")
        engine.on_order_err({"oid": oid, "msg": "passorder error"})
        self.assert_pending(oid, "UNKNOWN")
        self.status(oid, 55, 40)
        self.assert_pending(oid, "PARTIAL")
        self.status(oid, 53, 40)
        self.status(oid, 50, 0)
        self.assert_pending(oid, "WAIT_DEALS")
        self.fill(oid, 40, 6.0, "deal")
        self.assertEqual(self.g.orders[oid]["status"], "CANCELED")
        self.assertFalse(engine._has_pending())

    def test_order_error_callback_queries_early_without_early_cancel(self):
        for adapter, code, ack_first in ((qmt_adapter_stk, self.ETF, False),
                                         (qmt_adapter_opt, self.PUT, True)):
            profile = adapter.CFG["profile"]
            with self.subTest(profile=profile), patch.object(adapter, "g", SimpleNamespace(account="mock")), \
                    patch.dict(adapter.CFG, strategy_id=engine.CFG["strategy_id"]), \
                    patch.object(adapter, "_push_rpt") as push:
                if profile == "stk":
                    oid = self.order("OPEN_LONG", "BUY", "ETF", code, 100, 6.0)
                else:
                    oid = self.order("OPEN_SHORT", "BUY", "OPT", code, 2, 0.10)
                args = SimpleNamespace(accountID="mock", orderCode=code if profile == "stk" else code + "O",
                                       strategyName=adapter.QMT_STRATEGY_NAME + "_&&&_" + oid)
                if ack_first:
                    engine.on_order_ack({"oid": oid}, profile)
                adapter.orderError_callback(None, args, "sensitive details")
                push.assert_called_once()
                report, = push.call_args.args
                self.assertNotIn("sensitive details", str(report))
                self.assertNotIn("not_sent", report)
                self.assertEqual(report["t"], "ORDER_ERR")
                self.assertEqual(report["source"], "order_error_callback")
                self.g.bus.dispatch(profile + ".rpt.order_err", report)
                if not ack_first:
                    engine.on_order_ack({"oid": oid}, profile)
                self.assert_pending(oid, "UNKNOWN")
                engine._poll_orders(self.now)
                engine.on_order_query_err({"oid": oid, "missing": True}, profile)
                engine.on_order_err(report, profile)
                engine._poll_orders(self.now)
                self.assertEqual(len([m for m in self.messages("QUERY") if m.get("oid") == oid]), 1)
                self.assert_pending(oid, "UNKNOWN")
                for state in (48, 49, 50, 55):
                    self.status(oid, state, 0, "query")
                self.assertFalse([m for m in self.messages("CANCEL") if m["oid"] == oid])
                self.now += engine.CFG["order_timeout"]
                for state in (51, 52, 86, 255):
                    self.status(oid, state, 0, "query")
                self.assertFalse([m for m in self.messages("CANCEL") if m["oid"] == oid])
                state = 48 if profile == "stk" else 49
                self.status(oid, state, 0, "query")
                self.status(oid, state, 0, "query")
                self.assertEqual(len([m for m in self.messages("CANCEL") if m["oid"] == oid]), 1)
                self.cancel_result(oid)
                engine.on_order_err(report, profile)
                self.assert_pending(oid, "CANCEL_PENDING")
                self.status(oid, 57, 0)
                engine.on_order_err(report, profile)
                self.assertEqual(self.g.orders[oid]["status"], "REJECTED")
                self.assertEqual(len([m for m in self.messages("ORDER") if m["oid"] == oid]), 1)
                self.update_quotes()

    def test_order_error_callback_ignores_mismatch_and_preserves_fills(self):
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        report = {"source": "order_error_callback", "oid": oid, "code": self.ETF}
        before = dict(self.g.orders[oid])
        engine.on_order_err(dict(report, code="510300.SH"), "stk")
        engine.on_order_err(report, "opt")
        self.assertEqual(self.g.orders[oid], before)
        self.fill(oid, 40, 6, "d1")
        engine.on_order_err(report, "stk")
        self.assert_pending(oid, "PARTIAL")
        self.fill(oid, 60, 6, "d2")
        engine.on_order_err(report, "stk")
        self.assertEqual(self.g.orders[oid]["status"], "FILLED")
        self.assertEqual(self.g.pos["etf_qty"], 100)

    def test_passorder_exception_dispatches_error_and_starts_recovery_without_waiting(self):
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        command, = self.messages("ORDER")
        reports = []
        adapter = qmt_adapter_stk

        def forward(report, **kwargs):
            reports.append(report["t"])
            self.g.bus.dispatch("stk.rpt." + report["t"].lower(), report)
            return True

        with patch.object(adapter, "g", adapter.G()), \
                patch.dict(adapter.CFG, strategy_id=engine.CFG["strategy_id"], log=False), \
                patch.object(adapter, "passorder", create=True, side_effect=RuntimeError("宿主异常")):
            adapter._ensure_state()
            adapter.g.account = "mock"
            adapter.g.rpt = Mock()
            adapter.g.rpt.stats.return_value = {"depth": 0, "capacity": 1}
            adapter.g.rpt.push.side_effect = forward
            with patch.object(adapter, "_authorized", return_value=True):
                adapter._submit(None, command)

        self.assertEqual(reports, ["ORDER_ERR"])
        self.assert_pending(oid, "UNKNOWN")
        engine.on_tick(None)
        self.assertTrue(any(m.get("oid") == oid and m["what"] == "ORDER" for m in self.messages("QUERY")))

    def test_write_failure_blocks_submission(self):
        with patch.object(engine, "save_state", return_value=False):
            self.update_quotes()
            engine.on_signal({"action": "OPEN_LONG"})
        self.assertFalse(self.messages("ORDER"))
        self.assertFalse(self.g.orders)

    def scan(self, profile, rows, request=None, **extra):
        self.g.bus.dispatch(profile + ".rpt.open_orders", dict(
            {"items": rows, "request_id": request or self.g.open_order_request["id"]}, **extra))

    def test_startup_requires_both_broker_inventories_before_position_sync(self):
        self.update_quotes(close=6200)
        engine._start_open_order_scan()
        first = self.messages("QUERY")[-1]["request_id"]
        engine.on_position_stk({"items": []})
        engine.on_position_opt({"items": []})
        self.scan("stk", [])
        self.scan("opt", [], error="cache unavailable")
        self.now += 6
        engine.on_tick(None)
        self.assertNotEqual(self.messages("QUERY")[-1]["request_id"], first)
        self.scan("opt", [], request=first)
        self.scan("stk", [])
        self.assertFalse(self.g.pos_synced)
        engine.on_signal({"action": "OPEN_LONG"})
        self.assertFalse(self.messages("ORDER"))
        self.assertEqual(self.messages("QUERY")[-1]["what"], "OPEN_ORDERS")

        self.scan("opt", [])
        query = self.messages("QUERY")[-1]
        self.assertEqual(query["what"], "POSITION")
        for callback in (engine.on_position_stk, engine.on_position_opt):
            callback({"items": [], "request_id": query["request_id"]})
        self.assertTrue(self.g.pos_synced)
        self.assertFalse(self.g.startup_reconciling)

    def test_broker_only_unsettled_order_blocks_even_with_empty_local_snapshot(self):
        engine._start_open_order_scan()
        old_oid = "OPEN_LONG_20261207_1"
        report = {"oid": old_oid, "status": 50, "filled": 0, "code": self.ETF,
                  "broker_id": "older", "broker_qty": 100, "day": "20261207"}
        self.scan("stk", [report])
        self.scan("opt", [])
        engine.on_tick(None)
        self.assertEqual({m["profile"] for m in self.messages("QUERY") if m.get("oid") == old_oid},
                         {"stk", "opt"})
        self.assertFalse(self.g.pos_synced)
        self.assertIn(old_oid, self.g.legacy_orders)
        self.assertFalse(self.g.orders)

        engine.on_order_query_err({"oid": old_oid, "missing": True}, "opt")
        engine.on_order_st(dict(report, status=54, broker_id="different", source="query"), "stk")
        self.assertIn(old_oid, self.g.legacy_orders)
        engine.on_order_st(dict(report, status=54, source="query"), "stk")
        engine.on_tick(None)
        self.assertNotIn(old_oid, self.g.legacy_orders)
        self.assertEqual(self.messages("QUERY")[-1]["what"], "POSITION")

    def test_restart_replays_deals_and_confirms_fresh_position_before_new_signal(self):
        with tempfile.TemporaryDirectory() as scratch:
            engine.CFG.update(persist=True, state_file=str(Path(scratch) / "state.json"))
            for stage in ("sent", "partial", "terminal", "replacement"):
                with self.subTest(stage=stage):
                    Path(engine.CFG["state_file"]).unlink(missing_ok=True)
                    engine.bootstrap()
                    self.connect()
                    self.g.cur_day = "20261207"
                    self.g.pos_synced = True
                    self.update_quotes()
                    first = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 5, 0.10,
                                       trigger="breakout", expiry="20261223", strike=6.0, delta=-0.5)
                    oid = first
                    if stage != "sent":
                        self.fill(first, 2, 0.10, "first")
                    if stage in ("terminal", "replacement"):
                        self.start_cancel(first, filled=2 if stage == "replacement" else 3)
                        self.status(first, 53, 2 if stage == "replacement" else 3)
                    if stage == "replacement":
                        self.update_quotes()
                        engine.on_tick(None)
                        oid = self.messages("ORDER")[-1]["oid"]
                        self.assertNotEqual(oid, first)

                    engine.bootstrap()
                    self.connect()
                    self.assertTrue(self.g.restarting_orders)
                    engine.on_signal({"action": "OPEN_LONG"})
                    self.assertFalse(self.messages("ORDER"))
                    engine.on_position_opt({"items": []})
                    engine.on_tick(None)
                    self.assertEqual(self.messages("QUERY")[-1]["oid"], oid)
                    if stage == "sent":
                        self.status(oid, 54, 0)
                        remaining_qty = 0
                    else:
                        if stage == "replacement":
                            self.fill(first, 2, 0.10, "first")
                        self.status(oid, 53, 1 if stage == "replacement" else 3)
                        if stage != "replacement":
                            self.fill(oid, 2, 0.10, "first")
                        self.fill(oid, 1, 0.13, "new")
                        self.fill(oid, 1, 0.13, "new")
                        remaining_qty = 3
                    engine.on_tick(None)
                    request = self.messages("QUERY")[-1]["request_id"]
                    engine.on_position_stk({"items": [], "request_id": "stale"})
                    engine.on_position_opt({"request_id": request, "items": [
                        {"code": self.PUT, "volume": remaining_qty, "side_flag": 0},
                        {"code": "10000003.SH", "volume": 5, "side_flag": 0},
                    ]})
                    self.assertFalse(self.g.pos_synced)
                    engine.on_position_stk({"items": [], "request_id": request})
                    self.assertTrue(self.g.pos_synced)
                    self.assertNotIn("10000003.SH", self.g.ledger["positions"])
                    self.assertEqual(self.g.pos["qty"], remaining_qty)
                    self.assertFalse(self.messages("ORDER"))
                    self.assertFalse(engine._has_pending())
                    if remaining_qty:
                        self.assertIn("估值不全", engine._directional_open_block())
                    self.update_quotes()
                    new = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
                    self.assertNotIn(new, (first, oid))
                    self.assertLess(len(new), 24)

    def test_crash_before_background_replace_replays_fill_once(self):
        with tempfile.TemporaryDirectory() as scratch:
            state = Path(scratch) / "state.json"
            engine.CFG.update(persist=True, state_file=str(state))
            oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
            previous = state.read_bytes()
            child = textwrap.dedent("""
                import os
                import sys
                import engine

                path, oid, strategy = sys.argv[1:]
                engine.CFG.update(persist=True, state_file=path, save_interval=0,
                                  audit_enabled=False, alerts_enabled=False, verbose=False,
                                  strategy_id=strategy)
                engine.bootstrap()
                engine.on_deal({"oid": oid, "qty": 40, "price": 6.0, "deal_id": "crash-fill"}, "stk")
                assert engine.g.pos["etf_qty"] == 40
                os.replace = lambda src, dst: os._exit(37)
                engine.recovery.start_writers(engine)
                engine.save_state()
                engine.g._state_writer.thread.join(timeout=4)
                raise AssertionError("background writer did not reach replace")
            """)
            proc = subprocess.run([sys.executable, "-B", "-c", child, str(state), oid,
                                   engine.CFG["strategy_id"]], cwd=Path(__file__).resolve().parents[1],
                                  capture_output=True, timeout=10)
            self.assertEqual(proc.returncode, 37, proc.stderr)
            self.assertEqual(state.read_bytes(), previous)

            engine.bootstrap()
            self.connect()
            self.status(oid, 53, 40, source="query")
            self.fill(oid, 40, 6.0, "crash-fill")
            self.fill(oid, 40, 6.0, "crash-fill")
            engine.on_tick(None)
            request = self.g.position_request["id"]
            self.position_reply("stk", request, [{"code": self.ETF, "volume": 40}])
            self.assertFalse(self.g.pos_synced)
            self.position_reply("opt", request, [])
            self.assertTrue(self.g.pos_synced)
            saved = json.loads(state.read_text(encoding="utf-8"))
            self.assertEqual(saved["orders"][oid]["deal_ids"], ["crash-fill"])
            self.assertEqual(saved["orders"][oid]["filled"], 40)
            self.assertEqual(saved["ledger"]["positions"][self.ETF]["qty"], 40)
            self.assertIn("估值不全", engine._directional_open_block())
            self.update_quotes()
            self.assertNotEqual(self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0), oid)

    def test_legacy_inflight_requires_unambiguous_zero_fill_terminal(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "state.json"
            old_oid = "OPEN_LONG_20261207_1"
            path.write_text(json.dumps({"v": 1, "day": "20261207", "orders": {
                old_oid: {"action": "OPEN_LONG", "qty": 100, "status": "ACK"},
            }}), encoding="utf-8")
            engine.CFG.update(persist=True, state_file=str(path))
            engine.bootstrap()
            self.connect()
            engine.on_tick(None)
            self.assertEqual({m["profile"] for m in self.messages("QUERY")}, {"stk", "opt"})
            engine.on_order_query_err({"oid": old_oid, "missing": True}, "opt")
            engine.on_order_st({"oid": old_oid, "status": 53, "filled": 40, "source": "query"}, "stk")
            self.assertIn(old_oid, self.g.legacy_orders)
            engine.on_order_st({"oid": old_oid, "status": 54, "filled": 0, "source": "query"}, "stk")
            # Conflicting rows cannot erase earlier confirmed evidence of a fill.
            self.assertIn(old_oid, self.g.legacy_orders)

    def test_colliding_legacy_tag_needs_full_local_oid_and_rescans_until_clear(self):
        short_tag = qmt_adapter_stk._legacy_strategy_tag("strategy_19")
        self.assertEqual(short_tag, qmt_adapter_stk._legacy_strategy_tag("strategy_21"))
        own = "I" + short_tag + "a" * 20
        foreign = "I" + short_tag + "b" * 20
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        self.g.orders[own] = self.g.orders.pop(oid)

        report = {"status": 50, "filled": 0, "code": self.ETF,
                  "broker_qty": 100, "day": self.g.cur_day, "legacy_tag": True}
        engine._start_open_order_scan()
        self.scan("stk", [dict(report, oid=own, broker_id="own"),
                          dict(report, oid=foreign, broker_id="foreign")])
        self.scan("opt", [])
        self.assertTrue(self.g.restarting_orders)
        self.assertFalse(self.g.pos_synced)
        self.assertNotIn(foreign, self.g.legacy_orders)
        self.g.bus.dispatch("stk.rpt.deal", {"oid": foreign, "qty": 100, "price": 6.0,
                                             "deal_id": "foreign-fill", "legacy_tag": True})
        self.assertEqual(self.g.pos["etf_qty"], 0)
        engine.on_tick(None)
        self.assertTrue(any(msg.get("oid") == own for msg in self.messages("QUERY")))
        self.assertFalse(any(msg.get("oid") == foreign for msg in self.messages("QUERY")))

        engine.on_order_st(dict(report, oid=own, status=56, filled=100,
                                broker_id="own", source="query"), "stk")
        self.g.bus.dispatch("stk.rpt.deal", {"oid": own, "qty": 100, "price": 6.0,
                                             "deal_id": "own-fill", "legacy_tag": True})
        self.assertEqual(self.g.pos["etf_qty"], 100)
        self.assertEqual(self.g.orders[own]["status"], "FILLED")
        self.now += engine.CFG["order_query_sec"]
        engine.on_tick(None)
        self.scan("stk", [])
        self.scan("opt", [])
        engine.on_tick(None)
        self.assertIsNone(self.g.open_order_request)
        self.assertEqual(self.messages("QUERY")[-1]["what"], "POSITION")


class IpcRecoveryTests(TimedEngineTestCase):
    def attach_trade_gateways(self):
        self.counters = {profile: {"dropped": 0, "bad_slots": 0} for profile in ("stk", "opt")}
        gateways = {}
        for profile in self.counters:
            gateway = engine.Gateway(self.g.bus, profile)
            gateway.cmd = Mock(capacity=512)
            gateway.cmd.push.return_value = True
            gateway.rpt = Mock()
            gateway.rpt.peer_alive.return_value = True
            gateway.rpt.stats.side_effect = lambda p=profile: self.counters[p]
            gateways[profile] = gateway
        router = engine.Router(gateways)
        router.send = Mock(wraps=router.send)
        self.g.gw = router

    def finish_scan(self, items=()):
        request = self.g.open_order_request["id"]
        engine.on_open_orders({"request_id": request, "items": list(items)}, "stk")
        engine.on_open_orders({"request_id": request, "items": []}, "opt")

    def replay_id(self, oid):
        engine._poll_orders(self.now)
        return [m["replay_id"] for m in self.messages("QUERY")
                if m.get("oid") == oid and "replay_id" in m][-1]

    def replay_status(self, oid, replay_id):
        self.g.bus.dispatch("stk.rpt.order_st", {
            "oid": oid, "replay_id": replay_id, "status": 56, "filled": 100,
            "broker_qty": 100, "code": self.ETF, "broker_id": "broker-1", "source": "query",
        })

    def replay_done(self, oid, replay_id):
        self.g.bus.dispatch("stk.rpt.order_replay_done", {"oid": oid, "replay_id": replay_id})

    def position_snapshot(self, profile, request):
        items = [{"code": self.ETF, "volume": 100}] if profile == "stk" else []
        self.g.bus.dispatch(profile + ".rpt.position", {"request_id": request, "items": items})

    def test_gap_pauses_orders_until_complete_replay_and_both_position_snapshots(self):
        self.attach_trade_gateways()
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        self.fill(oid, 40, 6.0, "partial")
        self.counters["stk"]["dropped"] = 1
        engine.on_intent({"action": "OPEN_LONG", "side": "BUY", "leg": "ETF",
                          "contract": self.ETF, "qty": 100, "px": 6.0, "equity": 1_000_000})
        self.assertEqual(len(self.messages("ORDER")), 1)
        self.assertFalse(self.g.pos_synced)
        self.finish_scan([{"oid": oid, "broker_id": "broker-1", "code": self.ETF,
                           "filled": 40, "broker_qty": 100}])
        first = self.replay_id(oid)
        self.replay_status(oid, first)
        self.replay_done(oid, first)
        self.assertFalse(self.g.ipc_recovery["verified"])
        self.assertEqual(self.g.orders[oid]["status"], "WAIT_DEALS")

        self.fill(oid, 60, 6.0, "replayed")
        self.fill(oid, 60, 6.0, "replayed")
        self.now += engine.CFG["order_query_sec"]
        second = self.replay_id(oid)
        self.assertNotEqual(second, first)
        self.replay_status(oid, second)
        self.replay_done(oid, first)
        self.assertFalse(self.g.ipc_recovery["verified"])
        self.replay_done(oid, second)
        engine._poll_orders(self.now)
        first_snapshot = self.g.position_request["id"]

        self.counters["stk"]["dropped"] += 1
        self.position_snapshot("stk", first_snapshot)
        self.position_snapshot("opt", first_snapshot)
        self.assertFalse(self.g.pos_synced)
        self.assertEqual(self.g.ipc_recovery["stage"], "orders")
        self.finish_scan()
        third = self.replay_id(oid)
        self.assertNotEqual(third, second)
        self.replay_status(oid, third)
        self.fill(oid, 60, 6.0, "replayed")
        self.replay_done(oid, third)
        self.now += engine.CFG["order_query_sec"]
        engine._poll_orders(self.now)
        engine._poll_position_sync(self.now)
        request = self.g.position_request["id"]
        self.assertTrue(request)
        self.position_snapshot("stk", request)
        self.assertFalse(self.g.pos_synced)
        self.position_snapshot("opt", request)
        self.assertTrue(self.g.pos_synced)
        self.assertIsNone(self.g.ipc_recovery)
        self.assertEqual(self.g.pos["etf_qty"], 100)
        self.assertEqual(self.g.orders[oid]["deal_ids"], {"partial", "replayed"})

    def test_active_replay_uses_original_cancel_timeout(self):
        self.attach_trade_gateways()
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        self.counters["stk"]["bad_slots"] = 1
        engine._check_rpt_gaps()
        self.finish_scan()
        reply = {"oid": oid, "status": 50, "filled": 0,
                 "broker_id": "broker-1", "source": "query"}
        engine.on_order_st(dict(reply, replay_id=self.replay_id(oid)), "stk")
        self.assertFalse(self.messages("CANCEL"))
        self.now += engine.CFG["order_timeout"]
        engine.on_order_st(dict(reply, replay_id=self.replay_id(oid)), "stk")
        cancel, = self.messages("CANCEL")
        self.assertEqual(cancel["oid"], oid)
        self.assertFalse(self.g.pos_synced)

    def test_recovery_pause_survives_restart_when_ring_counters_reset(self):
        self.attach_trade_gateways()
        with tempfile.TemporaryDirectory() as scratch, patch.dict(
                engine.CFG, persist=True, state_file=str(Path(scratch) / "state.json")):
            oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
            self.counters["stk"]["dropped"] = 1
            engine._check_rpt_gaps()
            engine.bootstrap()
            self.attach_trade_gateways()
            self.assertFalse(engine._check_rpt_gaps())
            self.assertEqual(self.g.ipc_recovery["orders"], {oid})
            self.assertFalse(self.g.pos_synced)
            engine._poll_orders(self.now)
            self.assertIsNotNone(self.g.open_order_request)

    def test_restore_keeps_ledger_and_pause_when_affected_gateway_is_disabled(self):
        self.attach_trade_gateways()
        with tempfile.TemporaryDirectory() as scratch, patch.dict(
                engine.CFG, persist=True, state_file=str(Path(scratch) / "state.json")):
            oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
            self.fill(oid, 100, 6.0, "first-fill")
            self.counters["stk"]["dropped"] = 1
            engine._check_rpt_gaps()
            with patch.dict(engine.CFG, profiles=("opt",)):
                engine.bootstrap()
                self.assertEqual(self.g.pos["etf_qty"], 100)
                self.assertEqual(self.g.ipc_recovery["profiles"], {"stk"})
                self.g.ipc_recovery["scanned"] = True
                engine._poll_ipc_recovery(self.now)
                self.assertIsNone(self.g.position_request)
                self.assertFalse(self.g.pos_synced)


class PersistenceTests(TimedEngineTestCase):
    def setUp(self):
        super().setUp()
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.state = scratch / "state.json"
        self.history = scratch / "history.json"
        self.enterContext(patch.dict(engine.CFG, persist=True, state_file=str(self.state),
                                     history_file=str(self.history), save_interval=0, hist_save_sec=0))
        engine.recovery.start_writers(engine)
        self.addCleanup(engine.recovery.stop_writers, engine)

    def wait_for_write(self, writer, submit):
        with patch.object(writer, "submit", wraps=writer.submit) as submitted:
            submit()
        job = submitted.call_args.args[0]
        self.assertTrue(job.done.wait(3))
        engine.poll_persistence()
        return job.success

    def test_idle_quotes_and_duplicate_reports_do_not_capture_state(self):
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        self.fill(oid, 100, 6.0, "fill-1")
        self.status(oid, 56, 100)
        self.assertTrue(self.wait_for_write(self.g._state_writer, engine.save_state))
        with patch.object(engine.recovery, "_capture_state") as capture:
            self.fill(oid, 100, 6.0, "fill-1")
            self.status(oid, 56, 100)
            engine.on_quote({"code": self.PUT, "source_at": self.now, "price": 0.12,
                             "volume_multiple": self.OPTION_MULTIPLE})
            for _ in range(5):
                engine.on_tick(None)
            capture.assert_not_called()

    def test_pending_state_coalesces_and_keeps_an_independent_snapshot(self):
        started, release = threading.Event(), threading.Event()
        writes = []
        writer = self.g._state_writer
        atomic_write = engine.recovery._atomic_write

        def blocked_write(path, data):
            if not writes:
                started.set()
                if not release.wait(3):
                    raise TimeoutError("test writer release")
            writes.append((data["pos"]["overnight_exit"]["attempts"],
                           data["ledger"]["positions"][self.ETF]["legs"]["ETF"]))
            atomic_write(path, data)

        with patch.object(engine.recovery, "_atomic_write", side_effect=blocked_write), patch.object(
                writer, "submit", wraps=writer.submit) as submitted:
            try:
                self.g.pos["overnight_exit"] = {"attempts": 1}
                self.g.ledger["positions"][self.ETF] = {"legs": {"ETF": 10}}
                engine.mark_state_dirty()
                engine.save_state()
                self.assertTrue(started.wait(3))
                for revision in (2, 3):
                    self.g.pos["overnight_exit"]["attempts"] = revision
                    self.g.ledger["positions"][self.ETF]["legs"]["ETF"] = revision * 10
                    engine.mark_state_dirty()
                    engine.save_state()
                    self.assertEqual(writer.stats()[-2:], (1, 1))
                first, _, latest = [call.args[0] for call in submitted.call_args_list]
            finally:
                release.set()
            self.assertTrue(first.done.wait(3))
            self.assertTrue(latest.done.wait(3))
            self.assertEqual(writes, [(1, 10), (3, 30)])
            self.assertEqual(writer.stats()[0], latest.revision)

    def test_regular_state_capture_is_throttled_until_save_interval(self):
        writer = self.g._state_writer
        self.assertTrue(engine.save_state(force=True))
        self.g.flat_tries += 1
        engine.mark_state_dirty()
        with patch.dict(engine.CFG, save_interval=2), patch.object(
                writer, "submit", wraps=writer.submit) as submitted:
            engine.on_tick(None)
            submitted.assert_not_called()
            writer.last_submit -= 2
            engine.on_tick(None)
            submitted.assert_called_once()
            self.assertTrue(submitted.call_args.args[0].done.wait(3))

    def test_slow_history_fsync_allows_quotes_reports_and_durable_order(self):
        started, release = threading.Event(), threading.Event()
        fsync = os.fsync
        committed_at_send = []

        def delayed_fsync(fd):
            if threading.current_thread().name == "snapshot-history":
                started.set()
                if not release.wait(3):
                    raise TimeoutError("test history release")
            fsync(fd)

        def gateway_send(message, **kwargs):
            if message["t"] == "ORDER":
                disk = json.loads(self.state.read_text(encoding="utf-8"))
                committed_at_send.append(message["oid"] in disk["orders"])
            return True

        self.g.gw.send.side_effect = gateway_send
        with patch.object(os, "fsync", side_effect=delayed_fsync), patch.object(
                engine, "_heartbeat", wraps=engine._heartbeat) as heartbeat, patch.object(
                self.g._history_writer, "submit", wraps=self.g._history_writer.submit) as submit:
            try:
                engine.on_hist({"code": self.ETF, "bars": [("202612071028", 6, 6, 6, 6, 100)]})
                engine.on_tick(None)
                self.assertTrue(started.wait(3))
                history_job = submit.call_args.args[0]
                engine.on_bar({"code": self.ETF, "ts": "202612071029", "o": 6, "h": 6,
                               "l": 6, "c": 6, "v": 100})
                oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
                self.fill(oid, 40, 6.0, "partial")
                engine.on_tick(None)
                self.assertEqual(self.g.last_px[self.ETF], 6.0)
                self.assertEqual(self.g.pos["etf_qty"], 40)
                self.assertEqual(committed_at_send, [True])
                self.assertGreaterEqual(heartbeat.call_count, 2)
                self.assertFalse(history_job.done.wait(0.3))
            finally:
                release.set()
            self.assertTrue(history_job.done.wait(3))
            self.assertTrue(history_job.success)

    def test_order_expires_while_state_fsync_is_pending(self):
        self.update_quotes()
        original_fsync = os.fsync

        def slow_fsync(fd):
            self.now += 600
            original_fsync(fd)

        with patch.object(os, "fsync", side_effect=slow_fsync):
            result = engine.on_intent({"action": "OPEN_LONG", "side": "BUY", "leg": "ETF",
                                       "contract": self.ETF, "qty": 100, "px": 6, "equity": 1_000_000})
        self.assertIsNone(result)
        self.assertFalse(self.messages("ORDER"))
        self.assertTrue(self.wait_for_write(self.g._state_writer, engine.save_state))
        order, = json.loads(self.state.read_text(encoding="utf-8"))["orders"].values()
        self.assertTrue(order["not_sent"])
        self.assertEqual(order["status"], "REJECTED")

    def test_state_io_failure_preserves_disk_until_latest_revision_is_committed(self):
        writer = self.g._state_writer
        self.assertTrue(engine.save_state(force=True))
        previous = self.state.read_bytes()
        for operation in ("fsync", "replace"):
            with self.subTest(operation=operation), patch.object(os, operation, side_effect=OSError(operation)):
                self.g.day_trades += 1
                engine.mark_state_dirty()
                self.assertFalse(self.wait_for_write(writer, engine.save_state))
                self.assertTrue(self.g.state_failed)
                self.assertEqual(self.state.read_bytes(), previous)
        self.assertEqual(writer.stats()[1], 2)
        self.assertFalse(list(self.state.parent.glob("*.tmp")))
        self.assertIsNone(engine.on_intent({"action": "OPEN_LONG", "side": "BUY", "leg": "ETF",
                                           "contract": self.ETF, "qty": 100, "px": 6, "equity": 1_000_000}))
        self.assertFalse(self.messages("ORDER"))
        started, release = threading.Event(), threading.Event()
        atomic_write = engine.recovery._atomic_write

        def blocked_write(path, data):
            started.set()
            if not release.wait(3):
                raise TimeoutError("test state release")
            atomic_write(path, data)

        with patch.object(engine.recovery, "_atomic_write", side_effect=blocked_write), patch.object(
                writer, "submit", wraps=writer.submit) as submitted:
            try:
                engine.save_state()
                self.assertTrue(started.wait(3))
                self.g.day_trades += 1
                engine.mark_state_dirty()
            finally:
                release.set()
            self.assertTrue(submitted.call_args.args[0].done.wait(3))
        engine.poll_persistence()
        self.assertTrue(self.g.state_failed)
        self.assertTrue(self.wait_for_write(writer, engine.save_state))
        self.assertFalse(self.g.state_failed)
        self.assertEqual(json.loads(self.state.read_text(encoding="utf-8"))["day_trades"], 3)

    def test_history_write_failure_is_independent_and_retries(self):
        self.assertTrue(engine.save_history(force=True))
        previous = self.history.read_bytes()
        engine.on_hist_d({"code": self.ETF, "bars": [("20261204", 6, 6)]})
        writer = self.g._history_writer
        with patch.object(os, "replace", side_effect=OSError("history busy")):
            self.assertFalse(self.wait_for_write(writer, engine.save_history))
        self.assertFalse(self.g.state_failed)
        self.assertEqual(self.history.read_bytes(), previous)
        self.assertTrue(self.wait_for_write(writer, engine.save_history))
        self.assertEqual(json.loads(self.history.read_text(encoding="utf-8"))["daily"],
                         {self.ETF: {"20261204": [6.0, 6.0]}})

    def test_shutdown_flushes_state_with_a_shared_deadline_for_slow_history(self):
        started, release = threading.Event(), threading.Event()
        atomic_write = engine.recovery._atomic_write

        def delayed_write(path, data):
            if path == str(self.history):
                started.set()
                if not release.wait(3):
                    raise TimeoutError("test history release")
            atomic_write(path, data)

        engine.on_hist_d({"code": self.ETF, "bars": [("20261204", 6, 6)]})
        self.g.day_trades = 1
        engine.mark_state_dirty()
        with patch.object(engine.recovery, "_atomic_write", side_effect=delayed_write), patch.object(
                engine, "log") as log:
            try:
                engine.save_history()
                self.assertTrue(started.wait(3))
                self.assertTrue(engine.recovery.stop_writers(engine, timeout=0.5))
                self.assertEqual(json.loads(self.state.read_text(encoding="utf-8"))["day_trades"], 1)
                self.assertFalse(self.history.exists())
                self.assertTrue(any("history" in call.args[0] and "尚未提交" in call.args[0]
                                    for call in log.call_args_list))
            finally:
                release.set()
            self.g._history_writer.thread.join(3)
            self.assertFalse(self.g._history_writer.thread.is_alive())


class IndexWarmupTests(TimedEngineTestCase):
    DAY = "20261207"

    def reset_engine(self):
        engine.bootstrap()
        self.connect()
        self.g.pos_synced = True
        self.g.cur_day = self.DAY

    def set_time(self, hhmm, seconds=5):
        self.now = datetime.datetime(2026, 12, 7, int(hhmm[:2]), int(hhmm[2:]),
                                     seconds, tzinfo=engine.MARKET_TZ).timestamp()

    def market_bar(self, code, ts, price):
        engine.on_bar({"code": code, "ts": ts,
                                                 "o": price, "h": price, "l": price,
                                                 "c": price, "v": 100})

    def index_bar(self, hhmm, price):
        self.market_bar(engine.CFG["index_code"], self.DAY + hhmm, price)

    def index_history(self, kind, rows):
        (engine.on_hist if kind == "hist" else engine.on_hist_d)({"code": engine.CFG["index_code"], "bars": rows})

    def history_rows(self):
        before = datetime.date(2026, 12, 7)
        return [[(before - datetime.timedelta(days=offset)).strftime("%Y%m%d")
                 + "10%02d" % minute, 6_000, 6_000, 6_000, 6_000, 100]
                for offset in range(engine.CFG["min_hist_days"], 0, -1)
                for minute in range(20, 30)]

    def test_late_index_or_etf_quote_cannot_open(self):
        for index_minute, etf_minute, wall in (
                ("1029", "1034", "1035"), ("1029", "1025", "1029")):
            with self.subTest(index=index_minute, etf=etf_minute):
                self.reset_engine()
                self.set_time(wall)
                self.update_accounts()
                self.index_history("hist", self.history_rows())
                self.market_bar(self.ETF, self.DAY + etf_minute, 6.0)
                self.index_bar("1028", 6000)
                self.index_bar(index_minute, 6200)
                self.assertTrue(self.g.ctx["features_ready"])
                self.assertFalse(self.messages("ORDER"))

    def test_only_tail_triggers_scheduled_exit_without_history(self):
        for hhmm, leg, code in (("0931", "ETF", self.ETF), ("1455", "OPT", self.PUT)):
            with self.subTest(hhmm=hhmm):
                self.reset_engine()
                self.set_time(hhmm)
                if leg == "ETF":
                    self.g.pos.update(dir=1, etf_qty=100, etf_px=6.0,
                                      etf_day="20261204", entry_day="20261204")
                else:
                    self.g.pos.update(dir=-1, qty=2, entry_px=0.10,
                                      contract=code, entry_day=self.DAY)
                    self.verified_option("OPT", code, 2)
                self.market_bar(code, self.DAY + hhmm, 6.0 if leg == "ETF" else 0.12)
                self.index_bar(hhmm, 6000)
                if hhmm == "0931":
                    self.assertFalse(self.messages("ORDER"))
                    continue
                order, = self.messages("ORDER")
                self.assertEqual((order["action"], order["kind"], order["code"]),
                                 ("CLOSE", leg, code))
                self.assertFalse(self.g.ctx["features_ready"])

    def test_scheduled_exit_rejects_stale_minute_and_obeys_existing_risk_gates(self):
        for gate in ("unsynced", "missing_price", "inflight", "stale", "previous_day"):
            with self.subTest(gate=gate):
                self.reset_engine()
                self.set_time("1458")
                if gate == "inflight":
                    self.set_time("1454")
                    self.update_accounts()
                    self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 2, 0.10)
                    self.set_time("1458")
                self.g.pos.update(dir=-1, qty=2, entry_px=0.10, contract=self.PUT,
                                  entry_day=self.DAY)
                self.verified_option("OPT", self.PUT, 2)
                self.g.pos_synced = gate != "unsynced"
                if gate != "missing_price":
                    self.market_bar(self.PUT, self.DAY + "1458", 0.12)
                existing = self.messages("ORDER")
                if gate == "previous_day":
                    self.market_bar(engine.CFG["index_code"], "202612041459", 6000)
                    self.assertEqual(self.g.cur_day, self.DAY)
                else:
                    self.index_bar("1455" if gate == "stale" else "1458", 6000)
                self.assertEqual(self.messages("ORDER"), existing)

    def test_live_minute_overlapping_history_never_triggers_morning_exit(self):
        self.set_time("0932")
        self.g.pos.update(dir=1, etf_qty=100, etf_px=6.0,
                          etf_day="20261204", entry_day="20261204")
        self.market_bar(self.ETF, self.DAY + "0931", 6.0)
        ts = self.DAY + "0931"
        self.index_history("hist", [[ts, 6000, 6000, 6000, 6000, 100]])
        self.assertFalse(self.messages("ORDER"))
        self.index_bar("0931", 6020)
        self.assertEqual(self.g.ctx["close"], 6020)
        self.index_bar("0931", 6020)
        self.assertFalse(self.messages("ORDER"))

    def test_late_history_resumes_on_new_live_bar_without_replaying_old_signal(self):
        history = self.history_rows()
        self.index_history("hist", history[:-1])
        self.set_time("1029")
        self.market_bar(self.ETF, self.DAY + "1029", 6.0)
        self.index_bar("1028", 6000)
        self.index_bar("1029", 6200)
        self.assertFalse(self.g.ctx["features_ready"])
        self.assertFalse(self.messages("ORDER"))

        future = [self.DAY + "1035", 9000, 9000, 9000, 9000, 100]
        self.index_history("hist", [future, history[-1]])
        self.assertFalse(self.g.ctx["features_ready"])
        self.index_bar("1029", 6200)
        self.assertFalse(self.messages("ORDER"))

        self.set_time("1030")
        self.index_bar("1030", 6100)
        self.assertTrue(self.g.ctx["features_ready"])
        self.assertEqual((self.g.ctx["close"], self.g.ctx["vwap"]), (6100, 6100))
        self.assertFalse(self.messages("ORDER"))
        self.set_time("1129")
        self.update_accounts()
        self.market_bar(self.ETF, self.DAY + "1129", 6.0)
        self.index_bar("1129", 6200)
        order, = self.messages("ORDER")
        self.assertEqual(order["action"], "OPEN_LONG")

class PendingOptionOpenTests(TimedEngineTestCase):
    def market(self, *, close=5800):
        self.update_quotes(close=close)
        self.g.ctx["today"] = self.g.cur_day
        self.g.last_quote_ts[engine.CFG["index_code"]] = self.g.ctx["ts"]

    def wait_for_chain(self):
        self.market()
        self.g.bus.dispatch("bar.ctx", self.g.ctx)
        self.assertIsNotNone(self.g.pending_open)
        self.assertEqual(self.messages("OPTLIST")[-1]["month"], "2612")

    def reply(self, month="2612", kind="P", request_id=None, rows=None, err="", cache=True):
        if request_id is None:
            request_id = next((m["request_id"] for m in reversed(self.messages("OPTLIST"))
                               if m["month"] == month and m["kind"] == kind), None)
        if rows is None:
            rows = [{"code": self.PUT, "strike": 6.0, "expiry": "20261223", "last": 0.12}]
        engine.on_optlist({"kind": kind, "month": month, "rows": rows,
                                               "request_id": request_id, "err": err})
        if cache:
            self.assertEqual(self.g.opt_chains[engine._chain_key(kind, month)], rows)

    def reset_engine(self):
        engine.bootstrap()
        self.connect()
        self.g.cur_day = "20261207"
        self.g.pos_synced = True
        self.now = datetime.datetime(2026, 12, 7, 10, 29, 5, tzinfo=engine.MARKET_TZ).timestamp()

    def test_matching_chain_opens_once_inside_window(self):
        self.wait_for_chain()
        self.now += 60
        self.market()
        self.reply(month="2701")
        self.reply(kind="C")
        self.assertTrue(self.g.pending_open)
        self.assertFalse(self.messages("ORDER"))
        self.reply()
        order, = self.messages("ORDER")
        self.assertEqual((order["action"], order["code"]), ("OPEN_SHORT", self.PUT))
        self.assertIsNone(self.g.pending_open)
        self.reply()
        self.assertEqual(self.messages("ORDER"), [order])

    def test_first_buys_use_available_cash_and_the_final_limit_for_premium(self):
        self.market(close=6200)
        self.g.bus.dispatch("bar.ctx", self.g.ctx)
        etf, = self.messages("ORDER")
        cost = etf["price"] * (1 + engine.CFG["etf_commission_rate"])
        self.assertLessEqual(etf["qty"] * cost, 500_000)
        self.assertGreater((etf["qty"] + 100) * cost, 500_000)
        self.assertEqual(etf["expires_at"], self.now + 30)
        engine.on_order_err({"oid": etf["oid"], "not_sent": True}, "stk")

        self.now += 3600  # 下一独立决策点
        self.market()
        engine.CFG.update(target_notional=0.95, premium_cap=0.01)  # 旧字段不再生效
        self.g.last_px[self.PUT] = 0.50
        multiple = 12_000
        engine.on_quote({"code": self.PUT, "volume_multiple": multiple})
        self.g.opt_chains[engine._chain_key("P", "2612")] = [
            {"code": self.PUT, "strike": 6.0, "expiry": "20261223", "last": 0.10},
        ]
        self.g.bus.dispatch("bar.ctx", self.g.ctx)
        option = self.messages("ORDER")[-1]
        self.assertEqual((option["kind"], option["price"], option["qty"]), ("OPT", 0.51, 8))
        unit_premium = option["price"] * multiple
        self.assertLessEqual(option["qty"] * unit_premium, 50_000)
        self.assertGreater((option["qty"] + 1) * unit_premium, 50_000)

    def test_nearest_lots_minimize_exposure_and_break_ties_down(self):
        for shares, expected in ((0, 0), (2000, 0), (2001, 1), (5999, 1), (6000, 1), (6001, 2)):
            self.assertEqual(engine._put_lots(shares, -0.4, 10000), expected)

    def test_old_hedge_snapshot_does_not_trigger_upgrade_trade(self):
        snap = {"day": self.g.cur_day, "pos": {
            "dir": 1, "etf_qty": 36100, "hedge_qty": 9, "hedge_contract": self.PUT,
            "hedge_volume_multiple": 10000, "delta": -0.37189904955301606, "odd_unhedged": 2630},
            "realized": 80, "trades": [{"leg": "ETF", "pnl": 100}, {"leg": "HEDGE", "pnl": -20}]}
        restored = engine._parse_snapshot(snap, 2)
        engine._commit_snapshot(restored)
        self.assertIsNone(engine._hedge_covered_shares())
        self.seed_option_delta(self.PUT, -0.3)
        self.assertAlmostEqual(engine._hedge_covered_shares(), 27000)
        self.assertEqual(engine._planned_coverage(), 36100)
        self.assertIn("ETF+100.00 认沽-20.00", engine._performance_text(self.now))

    def test_completed_hedge_uses_live_delta_without_rebalancing(self):
        self.now = datetime.datetime(2026, 12, 7, 14, 55, 5, tzinfo=engine.MARKET_TZ).timestamp()
        self.market()
        self.seed_option_delta(self.PUT, -0.37189904955301606)
        self.g.pos.update(dir=1, etf_qty=36100, etf_px=6.0, entry_day=self.g.cur_day,
                          etf_day=self.g.cur_day)
        with patch.dict(engine.CFG, opt_contract_override={"P": self.PUT}):
            self.g.bus.dispatch("bar.ctx", self.g.ctx)
            order, = self.messages("ORDER")
            self.assertEqual(order["qty"], 10)
            self.fill(order["oid"], 9, 0.12, "first")
            self.assertFalse(self.g.pos["hedge_done_qty"])
            self.fill(order["oid"], 1, 0.12, "last")
            self.assertEqual(self.g.orders[order["oid"]]["filled"], 10)
            self.assertEqual(self.g.pos["hedge_done_qty"], 36100)
            self.now += 60
            self.market()
            self.seed_option_delta(self.PUT, -0.25)
            self.assertEqual(engine._hedge_covered_shares(), 25000)
            self.assertIn("+11100.0份", engine._performance_text(self.now))
            self.g.bus.dispatch("bar.ctx", self.g.ctx)
            engine.on_tick(None)
            self.assertEqual(len(self.messages("ORDER")), 1)
            self.now += 121
            self.assertIsNone(engine._hedge_covered_shares())
            self.assertIn("待更新", engine._performance_text(self.now))

    def test_hedge_waits_for_realtime_price_and_sizes_remaining_exposure(self):
        self.now = datetime.datetime(2026, 12, 7, 14, 55, 5,
                                     tzinfo=engine.MARKET_TZ).timestamp()
        self.market()
        self.g.last_quote_ts.pop(self.PUT)
        self.g.pos.update(dir=1, etf_qty=15_000, etf_px=6.0,
                          entry_day=self.g.cur_day, etf_day=self.g.cur_day)
        with patch.dict(engine.CFG, opt_contract_override={"P": self.PUT}):
            self.g.bus.dispatch("bar.ctx", self.g.ctx)
            self.assertTrue(self.g.pending_hedge)
            self.assertEqual(self.g.flat_tries, 0)
            self.assertEqual(self.g.pos["odd_unhedged"], 0)
            self.assertFalse(self.messages("ORDER"))
            self.g.pos["etf_qty"] = 9_000
            self.market()
            self.g.last_px[self.PUT] = 0.20
            self.seed_option_delta(self.PUT, 0.0)
            engine.on_tick(None)
            self.assertFalse(self.messages("ORDER"))
            self.assertTrue(self.g.pending_hedge)
            self.seed_option_delta(self.PUT, -0.4)
            engine.on_tick(None)
        order, = self.messages("ORDER")
        self.assertEqual((order["kind"], order["price"], order["qty"]), ("HEDGE", 0.204, 2))
        self.assertEqual(self.g.flat_tries, 1)
        self.fill(order["oid"], 2, 0.204, "hedge")
        self.assertEqual(self.g.pos["delta"], -0.4)
        self.assertEqual(engine._hedge_covered_shares(), 8_000)

    def test_today_buy_flat_never_sells_bottom_position_even_with_broker_can_use(self):
        self.now = datetime.datetime(2026, 12, 7, 14, 55, 5,
                                     tzinfo=engine.MARKET_TZ).timestamp()
        self.market()
        self.g.last_quote_ts.pop(self.PUT)
        self.g.pos.update(dir=1, etf_qty=15_000, etf_px=6.0,
                          entry_day=self.g.cur_day, etf_day=self.g.cur_day)
        # 两账户都视为已对账，避免 on_position_stk 触发首次对账把 pos_synced
        # 降回 False 从而跳过清仓。
        self.g.synced = dict.fromkeys(engine.CFG["profiles"], True)
        # 券商快照里有大量可卖 ETF（模拟用户自有底仓）。当日买入的份额受 T+1
        # 限制本就不可卖，绝不能因为账户级 can_use>0 就发出 ETF 卖出单——那样
        # 成交会落到底仓上。正确做法是全部转认沽对冲。
        engine.on_position_stk({"items": [{"code": self.ETF, "volume": 100_000,
                                           "can_use": 100_000}]})
        with patch.dict(engine.CFG, opt_contract_override={"P": self.PUT}):
            self.g.bus.dispatch("bar.ctx", self.g.ctx)
            self.assertTrue(self.g.pending_hedge)
            self.assertFalse([m for m in self.messages("ORDER") if m["kind"] == "ETF"])
            self.g.pos["etf_qty"] = 6_000
            self.market()
            self.g.last_px[self.PUT] = 0.20
            engine.on_tick(None)
        order, = self.messages("ORDER")
        self.assertEqual(order["kind"], "HEDGE")
        self.assertEqual(self.g.flat_tries, 1)

    def test_timeout_market_cutoff_lunch_and_day_rollover(self):
        for starts, ends, next_day, flat_time in (
            ((10, 29, 5), (10, 32, 6), False, "1455"),
            ((13, 59, 5), (14, 56, 0), False, "1455"),
            ((13, 59, 5), (14, 0, 0), False, "1400"),
            ((11, 29, 5), (11, 30, 0), False, "1455"),
            ((10, 29, 5), (10, 30, 0), True, "1455"),
        ):
            with self.subTest(starts=starts, ends=ends, next_day=next_day, flat_time=flat_time):
                self.reset_engine()
                self.now = datetime.datetime(2026, 12, 7, *starts,
                                             tzinfo=engine.MARKET_TZ).timestamp()
                self.wait_for_chain()
                day = 8 if next_day else 7
                self.g.cur_day = "202612%02d" % day
                self.now = datetime.datetime(2026, 12, day, *ends,
                                             tzinfo=engine.MARKET_TZ).timestamp()
                self.market()
                with patch.dict(engine.CFG, flat_time=flat_time):
                    self.reply()
                self.assertFalse(self.messages("ORDER"))
                self.assertIsNone(self.g.pending_open)

    def test_write_failure_then_matching_retry_opens_once(self):
        def send(message, **kwargs):
            return message["t"] != "OPTLIST" or len(self.messages("OPTLIST")) > 1

        self.g.gw.send.side_effect = send
        self.wait_for_chain()
        first, = self.messages("OPTLIST")
        self.reply(request_id=first["request_id"], cache=False)
        self.assertFalse(self.g.opt_chains)
        self.assertFalse(self.messages("ORDER"))
        self.now += engine.CFG["chain_retry_sec"]
        engine.on_tick(None)
        self.assertEqual(self.g.pending_open["attempts"], 2)
        self.reply()
        order, = self.messages("ORDER")
        self.assertEqual(order["action"], "OPEN_SHORT")
        self.reply()
        self.assertEqual(self.messages("ORDER"), [order])
        self.assertIsNone(self.g.pending_open)

    def test_timeout_retry_rejects_old_replies_and_expires_after_second_round(self):
        self.wait_for_chain()
        first, = self.messages("OPTLIST")
        self.now += engine.CFG["chain_timeout"] - 1
        engine.on_tick(None)
        self.assertEqual(len(self.messages("OPTLIST")), 1)
        self.now += 1
        engine.on_tick(None)
        _, second = self.messages("OPTLIST")
        self.assertNotEqual(first["request_id"], second["request_id"])
        for stale_id in (first["request_id"], ""):
            self.reply(request_id=stale_id, rows=[], err="旧回报", cache=False)
            self.reply(request_id=stale_id, cache=False)
        key = engine._chain_key("P", "2612")
        self.assertEqual(self.g.opt_req[key]["id"], second["request_id"])
        self.assertEqual(self.g.pending_open["attempts"], 2)
        self.assertNotIn(key, self.g.opt_chains)
        self.assertFalse(self.messages("ORDER"))

        self.now += engine.CFG["chain_timeout"]
        engine.on_tick(None)
        self.assertFalse(self.g.opt_req)
        self.assertIsNone(self.g.pending_open)
        self.reply(request_id=second["request_id"])
        self.assertEqual(len(self.messages("OPTLIST")), 2)
        self.assertFalse(self.messages("ORDER"))

class ScheduledOptimizationTests(TimedEngineTestCase):
    def start_exit(self, etf_qty=10_000, hedge_qty=2, delta=-0.5):
        self.update_quotes(close=6000)
        self.g.pos.update(etf_qty=etf_qty, etf_px=6.0, etf_day="20261204",
                          entry_day="20261204", hedge_qty=hedge_qty, hedge_px=0.10,
                          hedge_contract=self.PUT, delta=delta)
        self.verified_option("HEDGE", self.PUT, hedge_qty)
        self.g.synced = dict.fromkeys(engine.CFG["profiles"], True)
        self.broker_etf(etf_qty)
        self.close_signal()
        return self.messages("ORDER")[0]["oid"] if etf_qty else None

    def broker_etf(self, volume):
        engine.on_position_stk({"items": [{"code": self.ETF, "volume": volume,
                                          "can_use": volume}] if volume else []})

    def close_signal(self):
        self.g.ctx["today"] = self.g.cur_day
        self.g.bus.dispatch("bar.ctx", self.g.ctx)

    def hedge_orders(self):
        return [m for m in self.messages("ORDER") if m["kind"] == "HEDGE"]

    def test_etf_order_status_and_position_snapshot_do_not_authorize_release(self):
        oid = self.start_exit()
        self.status(oid, 55, 5_000)
        engine.on_tick(None)
        self.assertFalse(self.hedge_orders())
        self.status(oid, 56, 10_000)
        engine.on_tick(None)
        self.assertFalse(self.hedge_orders())

        # Even a reconciled ETF position of zero carries no credit for missing DEALs.
        engine._reconcile_stk([])
        engine.on_tick(None)
        self.assertEqual(self.g.pos["overnight_exit"]["etf_sold"], 0)
        self.assertFalse(self.hedge_orders())

    def test_fractional_threshold_and_serial_hedge_release(self):
        oid = self.start_exit()
        self.fill(oid, 4_999, 6.0, "stock-1")
        self.assertFalse(self.hedge_orders())
        self.fill(oid, 1, 6.0, "stock-2")
        first, = self.hedge_orders()
        self.assertEqual(first["qty"], 1)
        self.assertEqual(self.g.orders[oid]["status"], "PARTIAL")
        self.fill(oid, 1, 6.0, "stock-2")
        self.fill(oid, 5_000, 6.0, "stock-3")
        self.assertEqual(len(self.hedge_orders()), 1)

        self.fill(first["oid"], 1, 0.12, "hedge-1")
        first, second = self.hedge_orders()
        self.assertEqual(second["qty"], 1)
        self.fill(first["oid"], 1, 0.12, "hedge-1")
        self.assertEqual(self.g.pos["overnight_exit"]["hedge_sold"], 1)
        self.fill(second["oid"], 1, 0.11, "hedge-2")
        self.assertFalse(engine._has_legs())
        self.assertIsNone(self.g.pos["overnight_exit"])

    def test_underhedged_and_invalid_coverage_keep_put_until_etf_flat(self):
        for delta in (-0.5, 0.0, float("nan")):
            with self.subTest(delta=delta):
                engine.bootstrap()
                self.connect()
                self.g.cur_day = "20261207"
                self.g.pos_synced = True
                oid = self.start_exit(hedge_qty=1, delta=delta)
                self.fill(oid, 5_000, 6.0, "stock-1")
                self.assertFalse(self.hedge_orders())
                self.fill(oid, 5_000, 6.0, "stock-2")
                hedge, = self.hedge_orders()
                self.assertEqual(hedge["qty"], 1)

    def test_failed_fill_snapshot_blocks_hedge_order_until_state_saves(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "state.json"
            engine.CFG.update(persist=True, state_file=str(path))
            oid = self.start_exit()
            with patch.object(engine.os, "replace", side_effect=OSError("disk busy")):
                self.fill(oid, 5_000, 6.0, "stock")
                engine.on_tick(None)
            self.assertTrue(self.g.state_failed)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))
                             ["pos"]["overnight_exit"]["etf_sold"], 0)
            self.assertEqual(self.g.pos["overnight_exit"]["etf_sold"], 5_000)
            self.assertFalse(self.hedge_orders())
            self.now += engine.CFG["save_interval"] + 1
            self.g._state_writer.last_submit -= engine.CFG["save_interval"] + 1
            engine.on_tick(None)
            hedge, = self.hedge_orders()
            self.assertEqual(hedge["qty"], 1)
            self.assertEqual(json.loads(path.read_text(encoding="utf-8"))
                             ["pos"]["overnight_exit"]["etf_sold"], 5_000)

    def test_hedge_remainder_waits_for_deal_and_retries_once_at_same_limit(self):
        oid = self.start_exit(etf_qty=20_000, hedge_qty=4)
        self.fill(oid, 10_000, 6.0, "stock-1")
        first, = self.hedge_orders()
        self.assertEqual(first["qty"], 2)
        self.now += 6
        self.status(first["oid"], 53, 1)
        engine.on_tick(None)
        self.assertEqual(len(self.hedge_orders()), 1)
        self.fill(first["oid"], 1, 0.12, "hedge-1")
        _, second = self.hedge_orders()
        self.assertEqual(second["qty"], 1)
        self.assertEqual(self.g.orders[oid]["status"], "PARTIAL")
        self.status(second["oid"], 57, 0)
        self.now += 6
        engine.on_tick(None)
        self.assertEqual(len(self.hedge_orders()), 2)
        self.seed_option_delta(self.PUT)
        self.fill(oid, 5_000, 6.0, "stock-2")
        self.assertEqual([m["qty"] for m in self.hedge_orders()], [2, 1, 2])

    def test_restart_after_etf_fill_or_during_hedge_sell_preserves_authorization(self):
        with tempfile.TemporaryDirectory() as scratch:
            for hedge_inflight in (False, True):
                with self.subTest(hedge_inflight=hedge_inflight):
                    filename = "state-%s.json" % hedge_inflight
                    engine.CFG.update(persist=True, state_file=str(Path(scratch) / filename))
                    engine.bootstrap()
                    self.connect()
                    self.g.cur_day = "20261207"
                    self.g.pos_synced = True
                    etf_oid = self.start_exit()
                    plan_id = self.g.pos["overnight_exit"]["id"]
                    if not hedge_inflight:
                        self.g.last_quote_ts.clear()
                    self.fill(etf_oid, 5_000, 6.0, "stock-1")
                    hedge_oid = self.hedge_orders()[0]["oid"] if hedge_inflight else None

                    engine.bootstrap()
                    self.connect()
                    self.update_quotes(close=6000)
                    engine.on_tick(None)
                    self.assertFalse(self.hedge_orders())
                    self.status(etf_oid, 53, 5_000, source="query")
                    self.fill(etf_oid, 5_000, 6.0, "stock-1")
                    if hedge_oid:
                        self.status(hedge_oid, 56, 1, source="query")
                        self.fill(hedge_oid, 1, 0.12, "hedge-1")
                        self.fill(hedge_oid, 1, 0.12, "hedge-1")
                    engine.on_tick(None)
                    self.assertFalse(self.hedge_orders())
                    request = self.g.position_request["id"]
                    engine.on_position_stk({"request_id": request, "items": [
                        {"code": self.ETF, "volume": 5_000, "can_use": 5_000},
                    ]})
                    engine.on_position_opt({"request_id": request, "items": [
                        {"code": self.PUT, "volume": 1 if hedge_inflight else 2, "side_flag": 0},
                    ]})
                    engine.on_tick(None)
                    plan = self.g.pos["overnight_exit"]
                    self.assertEqual(plan["id"], plan_id)
                    self.assertEqual(plan["etf_sold"], 5_000)
                    self.assertEqual(plan["hedge_sold"], int(hedge_inflight))
                    self.assertEqual(len(self.hedge_orders()), int(not hedge_inflight))
                    if not hedge_inflight:
                        self.fill(self.hedge_orders()[0]["oid"], 1, 0.12, "hedge-1")
                    self.close_signal()
                    residual = self.messages("ORDER")[-1]
                    self.assertEqual((residual["kind"], residual["qty"]), ("ETF", 5_000))
                    self.fill(residual["oid"], 5_000, 6.0, "stock-2")
                    self.assertEqual(self.hedge_orders()[-1]["qty"], 1)
                    self.assertEqual(plan["etf_sold"], 10_000)


class OptionReconcileTests(TimedEngineTestCase):
    FOREIGN = "10000002.SH"

    def position(self, code, volume, side_flag=0):
        return {"code": code, "volume": volume, "side_flag": side_flag}

    def sync_positions(self, opt_items, etf_qty=0):
        self.now += 3
        engine._start_position_sync()
        request = self.g.position_request["id"]
        self.assertIsNotNone(request)
        engine.on_position_opt({"items": opt_items, "request_id": request})
        stk_items = [{"code": self.ETF, "volume": etf_qty}] if etf_qty else []
        engine.on_position_stk({"items": stk_items, "request_id": request})
        self.assertTrue(self.g.pos_synced)

    def test_broker_option_not_claimed_unless_strategy_owns_it(self):
        self.update_quotes()
        self.sync_positions([self.position(self.FOREIGN, 5)])
        self.assertNotIn(self.FOREIGN, self.g.ledger["positions"])
        self.assertFalse(engine._has_legs())

        buy = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 2, 0.12)
        self.fill(buy, 2, 0.12, "buy")
        self.sync_positions([self.position(self.FOREIGN, 5), self.position(self.PUT, 2)])
        self.assertEqual(self.g.pos["qty"], 2)
        self.assertIn(self.PUT, self.g.ledger["positions"])
        self.assertNotIn(self.FOREIGN, self.g.ledger["positions"])

    def test_broker_excess_not_claimed_and_shortage_downsizes(self):
        self.update_quotes()
        buy = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 2, 0.12)
        self.fill(buy, 2, 0.12, "buy")
        self.sync_positions([self.position(self.PUT, 3)])
        self.assertEqual(self.g.pos["qty"], 2)
        self.assertEqual(self.g.ledger["positions"][self.PUT]["qty"], 2)
        self.sync_positions([self.position(self.PUT, 1)])
        self.assertEqual(self.g.pos["qty"], 1)
        self.assertEqual(self.g.ledger["positions"][self.PUT]["qty"], 1)

    def test_mixed_option_sides_only_count_rights_for_the_same_contract(self):
        buy = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 2, 0.12)
        self.fill(buy, 2, 0.12, "buy")
        obligation = dict(self.position(self.PUT, 4, 1), direction=48)
        covered = dict(self.position(self.PUT, 3, 2), direction=48)
        right = dict(self.position(self.PUT + "O", 1), direction=49)
        self.sync_positions([obligation, covered, right])
        self.assertEqual(self.g.pos["qty"], 1)
        self.assertEqual(self.g.ledger["positions"][self.PUT]["qty"], 1)
        self.assertFalse(self.g.opt_unconfirmed)
        self.sync_positions([obligation, covered])
        self.assertEqual(self.g.pos["qty"], 0)

    def test_unknown_side_preserves_position_until_a_confirmed_snapshot(self):
        buy = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 2, 0.12)
        self.fill(buy, 2, 0.12, "buy")
        engine._start_position_sync()
        request = self.g.position_request["id"]
        engine.on_position_stk({"items": [], "request_id": request})
        for row in ({"code": self.PUT, "volume": 2, "direction": 48},
                    self.position(self.PUT + "O", 2, None), self.position(self.PUT, 2, True),
                    self.position(self.PUT, 2, 7)):
            engine.on_position_opt({"items": [row], "request_id": request})
            self.assertFalse(self.g.pos_synced)
            self.assertEqual(self.g.pos["qty"], 2)
            self.assertEqual(self.g.ledger["positions"][self.PUT]["qty"], 2)
        engine.on_position_opt({"items": [self.position(self.PUT, 2)], "request_id": request})
        self.assertTrue(self.g.pos_synced)

    def test_recovery_checks_do_not_treat_an_unknown_side_as_zero_rights(self):
        oid = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 2, 0.12)
        self.g.recovery_order_ids.add(oid)
        for side, expected in ((0, False), (1, True), (2, True), (None, False)):
            with self.subTest(side=side):
                option = [dict(self.position(self.PUT, 2, side), direction=48)]
                balances = engine._collect_option_balances(option)
                self.assertEqual(engine._positions_match_recovery([], balances), expected)
                self.assertEqual(engine._missing_positions_match({"stk": [], "opt": option}, {oid}), expected)

    def test_shared_contract_shortage_downsizes_hedge_first(self):
        self.update_quotes()
        self.g.pos.update(dir=0, etf_qty=10_000, etf_px=6.0, etf_day="20261204",
                          entry_day="20261204", hedge_qty=2, hedge_contract=self.PUT,
                          qty=1, contract=self.PUT, delta=-0.5)
        self.verified_option("HEDGE", self.PUT, 2)
        self.verified_option("OPT", self.PUT, 1)
        self.sync_positions([self.position(self.PUT, 2)], etf_qty=10_000)
        self.assertEqual((self.g.pos["hedge_qty"], self.g.pos["qty"]), (1, 1))
        self.assertEqual(self.g.ledger["positions"][self.PUT]["qty"], 2)
        self.assertEqual(self.g.ledger["positions"][self.PUT]["legs"],
                         {"OPT": 1, "HEDGE": 1})

    def test_legacy_snapshot_requires_matching_open_and_net_strategy_deals(self):
        self.update_quotes()
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            with patch.dict(engine.CFG, persist=True, state_file=str(path)):
                buy = self.order("OPEN_SHORT", "BUY", "OPT", self.PUT, 3, 0.12)
                self.fill(buy, 3, 0.12, "buy")
                sell = self.order("TP_HALF", "SELL", "OPT", self.PUT, 1, 0.12)
                self.fill(sell, 1, 0.12, "sell")
                self.assertTrue(engine.save_state(force=True))
                old = json.loads(path.read_text(encoding="utf-8"))
                del old["ledger"]
                for evidence in ("valid", "no_journal", "wrong_entry"):
                    with self.subTest(evidence=evidence):
                        snapshot = dict(old)
                        if evidence == "no_journal":
                            snapshot["orders"] = {}
                        elif evidence == "wrong_entry":
                            snapshot["pos"] = dict(old["pos"], entry_ts="202612071040")
                        path.write_text(json.dumps(snapshot), encoding="utf-8")
                        engine.bootstrap()
                        self.connect()
                        engine.load_state()
                        self.sync_positions([self.position(self.PUT, 2)])
                        if evidence == "valid":
                            self.assertEqual(self.g.pos["qty"], 2)
                            self.assertEqual(engine._owned_option_qty("OPT", self.PUT), 2)
                            self.fill(buy, 3, 0.12, "buy")
                            self.assertEqual(engine._owned_option_qty("OPT", self.PUT), 2)
                            saved = json.loads(path.read_text(encoding="utf-8"))
                            self.assertEqual(saved["ledger"]["positions"][self.PUT]["qty"], 2)
                            self.assertEqual(saved["ledger"]["positions"][self.PUT]["leg"], "OPT")
                        else:
                            self.assertFalse(engine._has_legs())
                            self.assertEqual(engine._owned_option_qty("OPT", self.PUT), 0)
                            self.assertNotIn(self.PUT, self.g.ledger["positions"])
                            self.update_accounts()
                            oid = self.order("OPEN_SHORT", "BUY", "OPT", self.FOREIGN, 1, 0.13)
                            self.assertEqual(self.g.orders[oid]["contract"], self.FOREIGN)


class LedgerTests(TimedEngineTestCase):
    def test_sell_beyond_ledger_qty_is_rejected(self):
        etf_buy = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        self.fill(etf_buy, 100, 6.0, "etf-buy")
        before = len(self.messages("ORDER"))
        self.g.bus.dispatch("intent", {"action": "CLOSE", "side": "SELL", "leg": "ETF",
                                       "contract": self.ETF, "qty": 200, "px": 6.0,
                                       "equity": 1_000_000.0, "ref_px": 6.0})
        self.assertEqual(len(self.messages("ORDER")), before)

    def test_ledger_persists_across_restart(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "state.json"
            engine.CFG.update(persist=True, state_file=str(path))
            etf_buy = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
            self.fill(etf_buy, 100, 6.0, "etf-buy")
            self.assertTrue(engine.save_state(force=True))
            saved = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(saved["ledger"]["strategy_id"], engine.CFG["strategy_id"])
            self.assertEqual(saved["ledger"]["positions"][self.ETF]["qty"], 100)

            engine.bootstrap()
            self.connect()
            self.assertEqual(self.g.ledger["strategy_id"], engine.CFG["strategy_id"])
            self.assertEqual(self.g.ledger["positions"][self.ETF]["qty"], 100)
            self.assertEqual(self.g.ledger["journal"][-1]["delta"], 100)

class RestoredOptionQuoteTests(TimedEngineTestCase):
    HEDGE = "10000002.SH"

    def reconcile(self, opt_items):
        engine._start_position_sync()
        request_id = self.g.position_request["id"]
        engine.on_position_opt({"items": opt_items, "request_id": request_id})
        self.assertFalse(self.messages("SUB"))
        engine.on_position_stk({"items": [], "request_id": request_id})
        self.assertTrue(self.g.pos_synced)

    def close_signal(self):
        self.g.ctx["today"] = self.g.cur_day
        self.g.bus.dispatch("bar.ctx", self.g.ctx)

    def live_option_bar(self, code):
        self.seed_option_multiplier(code)
        engine.on_bar({
            "code": code, "ts": self.g.ctx["ts"], "o": 0.12, "h": 0.12,
            "l": 0.12, "c": 0.12, "v": 1,
        })

    def test_restored_put_waits_without_consuming_flat_attempts_and_uses_live_duplicate(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "state.json"
            path.write_text(json.dumps({"v": 2, "day": "20261207",
                                        "ledger": {"strategy_id": engine.CFG["strategy_id"],
                                                   "positions": {self.PUT: {"qty": 3, "leg": "OPT",
                                                                             "updated_at": 0.0}},
                                                   "journal": []},
                                        "pos": {
                "dir": -1, "qty": 3, "entry_px": 0.10, "contract": self.PUT,
                "entry_day": "20261204",
            }}), encoding="utf-8")
            engine.CFG.update(persist=True, state_file=str(path))
            engine.bootstrap()
            self.connect()
            self.reconcile([{"code": self.PUT, "volume": 3, "side_flag": 0}])
            self.assertEqual([m["codes"] for m in self.messages("SUB")], [[self.PUT]])
            self.update_quotes(close=6200, prices={self.ETF: 6.0})
            with patch.object(engine, "log") as log:
                for _ in range(engine.CFG["flat_max_tries"] + 1):
                    self.close_signal()
                warnings = [args[0] for args, _ in log.call_args_list if "平仓受阻" in args[0]]
            self.assertEqual(len(warnings), 1)
            self.assertIn(self.PUT, warnings[0])
            self.assertFalse(self.messages("ORDER"))
            self.assertEqual(self.g.flat_tries, 0)
            ts = self.g.ctx["ts"]
            engine.on_hist({"code": self.PUT, "bars": [[ts, 0.11, 0.11, 0.11, 0.11, 1]]})
            self.live_option_bar(self.PUT)
            self.assertEqual(self.g.last_px[self.PUT], 0.12)
            self.assertEqual(len(self.g.bars[self.PUT]), 1)
            self.close_signal()
            order, = self.messages("ORDER")
            self.assertEqual((order["side"], order["code"], order["qty"]), ("SELL", self.PUT, 3))
            self.assertEqual(self.g.flat_tries, 0)  # 不占用尾盘归零次数

    def test_hedge_release_waits_for_valid_quote_without_spending_attempt(self):
        self.g.pos.update(hedge_qty=2, hedge_contract=self.HEDGE, hedge_px=0.10,
                          entry_day="20261204")
        self.verified_option("HEDGE", self.HEDGE, 2)
        self.reconcile([{"code": self.HEDGE, "volume": 2, "side_flag": 0}])
        self.update_quotes(close=6000, prices={self.ETF: 6.0})
        self.g.last_px[self.HEDGE] = 0.12
        self.g.last_quote_ts[self.HEDGE] = "202612041459"
        with patch.object(engine, "log") as log:
            self.close_signal()
            engine.on_tick(None)
            warnings = [args[0] for args, _ in log.call_args_list if "平仓受阻" in args[0]]
        self.assertEqual(len(warnings), 1)
        self.assertIn(self.HEDGE, warnings[0])
        self.assertEqual(self.g.pos["overnight_exit"]["attempts"], 0)
        self.assertFalse(self.messages("ORDER"))
        self.live_option_bar(self.HEDGE)
        engine.on_tick(None)
        order, = self.messages("ORDER")
        self.assertEqual((order["kind"], order["code"], order["qty"]), ("HEDGE", self.HEDGE, 2))


class AdapterOrderTests(unittest.TestCase):
    OID = ("J" + qmt_adapter_stk._strategy_tag(qmt_adapter_stk.CFG["strategy_id"])
           + "a" * 10)

    def test_passorder_uses_qmt_limit_and_correct_stock_and_option_operation(self):
        for adapter, kind, code, operation in (
            (qmt_adapter_stk, "ETF", "510500.SH", (23, 24)),
            (qmt_adapter_opt, "OPT", "10000001.SH", (50, 51)),
            (qmt_adapter_opt, "HEDGE", "10000001.SH", (50, 51)),
        ):
            with self.subTest(kind=kind), patch.object(
                    adapter, "g", adapter.G()), patch.object(
                    adapter, "_push_rpt") as rpt, patch.object(
                    adapter, "passorder", create=True) as submit, patch.object(
                    adapter.time, "time", return_value=100), patch.object(adapter, "log") as log:
                adapter._ensure_state()
                adapter.g.account = "mock"
                adapter.g.rpt = Mock()
                adapter.g.rpt.stats.return_value = {"depth": 0, "capacity": 2}
                qty, unit = (79_900, "份") if kind == "ETF" else (100, "张")
                base = {"oid": self.OID, "kind": kind, "code": code, "qty": qty,
                        "price": 0.1234, "expires_at": 130, "action": "CLOSE"}
                for side in ("BUY", "SELL"):
                    with patch.object(adapter, "_authorized", return_value=True):
                        adapter._submit(None, dict(base, side=side))
                self.assertEqual([call.args[0] for call in submit.call_args_list], list(operation))
                self.assertTrue(all(call.args[1] == 1101 and call.args[4:9] == (11, 0.1234, qty, "IDX_MOM_SHM", 2)
                                    for call in submit.call_args_list))
                self.assertEqual(log.call_count, 2)
                for entry, side in zip(log.call_args_list, ("买入", "卖出")):
                    text = entry.args[0]
                    self.assertIn(f"{qty:,} {unit}", text)
                    self.assertIn(side, text)
                    self.assertIn("限价 0.123\n" if kind == "ETF" else "限价 0.1234\n", text)
                    self.assertIn(self.OID, text)
                wrong = "J" + adapter._strategy_tag(adapter.CFG["strategy_id"] + "-other") + "a" * 10
                old = "I" + adapter._legacy_strategy_tag(adapter.CFG["strategy_id"]) + "a" * 20
                for invalid in ({"expires_at": 100}, {"price": float("nan")}, {"pr_type": 14},
                                {"oid": wrong}, {"oid": old}):
                    adapter._submit(None, dict(base, side="BUY", **invalid))
                    self.assertTrue(rpt.call_args.args[0]["not_sent"])
                self.assertEqual(submit.call_count, 2)

    def test_option_init_uses_stock_option_for_account_queries(self):
        adapter = qmt_adapter_opt
        context = Mock(do_back_test=False)
        state = adapter.G()
        with patch.object(adapter, "g", state), patch.object(adapter, "ShmRing"), patch.object(
                adapter.threading, "Thread"), patch.object(adapter, "_push_rpt"), patch.object(
                adapter, "get_trade_detail_data", return_value=[], create=True) as query, patch.dict(
                adapter.CFG, account="mock"), patch.object(
                adapter, "can_cancel_order", None, create=True), patch.object(adapter, "log") as log:
            adapter.init(context)
            adapter._push_account(context)
        self.assertEqual(state.account_type, "STOCK_OPTION")
        query.assert_called_once_with("mock", "STOCK_OPTION", "account")
        self.assertEqual(sum("宿主未提供 can_cancel_order" in entry.args[0] for entry in log.call_args_list), 1)

    def test_missing_order_lookup_requires_working_current_and_historical_caches(self):
        for adapter in (qmt_adapter_stk, qmt_adapter_opt):
            with self.subTest(profile=adapter.CFG["profile"]):
                reports = []
                trade = SimpleNamespace(m_strAccountID="a", m_strRemark=self.OID)
                current = {"account": [Mock()], "order": [], "deal": []}
                history = {"order": [], "deal": []}
                account_type = adapter.CFG["account_type"]
                with patch.object(adapter, "g", SimpleNamespace(account="a", account_type=account_type)), \
                        patch.object(adapter, "_push_rpt", reports.append), \
                        patch.object(adapter, "log"), \
                        patch.object(adapter, "get_trade_detail_data", create=True,
                                     side_effect=lambda account, kind, item, *strategy: current[item]) as live_query, \
                        patch.object(adapter, "get_history_trade_detail_data", create=True,
                                     side_effect=lambda account, kind, item, start, end: history[item]) as hist_query:
                    message = {"t": "QUERY", "oid": self.OID, "day": "20200102",
                               "verify_missing": True, "request_id": "round"}
                    adapter._handle_order_query(None, message)
                    self.assertTrue(reports[-1]["absent"])
                    self.assertFalse(reports[-1]["found"])
                    self.assertEqual(live_query.call_args_list, [
                        call("a", account_type, "account"),
                        call("a", account_type, "order", "IDX_MOM_SHM"),
                        call("a", account_type, "deal", "IDX_MOM_SHM"),
                    ])
                    self.assertEqual(hist_query.call_args_list, [
                        call("a", account_type, "order", "20200102", "20200102"),
                        call("a", account_type, "deal", "20200102", "20200102"),
                    ])
                    history["deal"] = [("20200102", [trade])]
                    adapter._handle_order_query(None, message)
                    self.assertFalse(reports[-1]["absent"])
                    self.assertTrue(reports[-1]["found"])
                    history["deal"] = []
                    current["deal"] = [SimpleNamespace(m_strAccountID="a", m_strRemark="")]
                    adapter._handle_order_query(None, message)
                    self.assertFalse(reports[-1]["absent"])
                    current["deal"] = None
                    adapter._handle_order_query(None, message)
                    self.assertFalse(reports[-1]["absent"])
                    self.assertFalse(reports[-1]["found"])
                self.assertTrue(all(m["t"] == "ORDER_LOOKUP" and m["request_id"] == "round"
                                    for m in reports))

    def test_full_reply_ring_prevents_passorder(self):
        for adapter, kind, code in ((qmt_adapter_stk, "ETF", "510500.SH"),
                                    (qmt_adapter_opt, "OPT", "10000001.SH")):
            with self.subTest(profile=adapter.CFG["profile"]), \
                    patch.object(adapter, "g", adapter.G()), \
                    patch.object(adapter, "_push_rpt", return_value=False) as send, \
                    patch.object(adapter, "passorder", create=True) as passorder, \
                    patch.object(adapter.time, "time", return_value=100), patch.dict(adapter.CFG, log=False):
                adapter._ensure_state()
                adapter.g.account = "test-account"
                adapter.g.rpt = Mock()
                adapter.g.rpt.stats.return_value = {"depth": 2, "capacity": 2}
                adapter._submit(None, {"oid": self.OID, "action": "OPEN_LONG", "kind": kind, "side": "BUY",
                                       "code": code, "qty": 100, "price": 6.0, "expires_at": 125})
                send.assert_called_once_with({"t": "ORDER_ERR", "oid": self.OID, "not_sent": True,
                                              "msg": "回报通道无法预留报单结果"})
                passorder.assert_not_called()

    def test_qmt_tick_budgets_priority_commands_orders_and_regular_queries(self):
        for adapter in (qmt_adapter_stk, qmt_adapter_opt):
            calls = []
            with self.subTest(profile=adapter.CFG["profile"]), patch.object(adapter, "g", adapter.G()), \
                    patch.object(adapter, "_push_rpt", return_value=True), patch.dict(adapter.CFG, log=False), \
                    patch.object(adapter, "_push_account"), patch.object(adapter, "_push_position"), \
                    patch.object(adapter, "_handle_order_query",
                                 side_effect=lambda c, m: calls.append(m["t"])), \
                    patch.object(adapter, "_submit", side_effect=lambda c, m: calls.append("ORDER")):
                adapter._ensure_state()
                state = adapter.g
                state.cmd, state.rpt = Mock(_bad_slots=0), Mock()
                self.assertEqual([q.maxsize for q in (state.urgent_q, state.order_q, state.query_q)],
                                 [32, 128, 128])
                for _ in range(40):
                    state.order_q.put_nowait({})
                    state.query_q.put_nowait({"t": "QUERY", "what": "ORDER", "profile": adapter.CFG["profile"]})
                for _ in range(20):
                    state.urgent_q.put_nowait({"t": "CANCEL", "profile": adapter.CFG["profile"]})
                adapter.trade_tick(None)
                self.assertEqual(calls, ["CANCEL"] * 16 + ["ORDER"] * 32 + ["QUERY"] * 16)
                self.assertEqual([q.qsize() for q in (state.urgent_q, state.order_q, state.query_q)], [4, 8, 24])

    def test_order_replay_marks_completion_only_after_all_deals_are_enqueued(self):
        adapter = qmt_adapter_stk
        today = datetime.date.today().strftime("%Y%m%d")
        fields = dict(m_strAccountID="test", m_strInstrumentID="510500", m_strExchangeID="SH",
                      m_strOrderSysID="987", m_strRemark=self.OID)
        order = SimpleNamespace(**fields, m_strInsertDate=today, m_nOrderStatus=56,
                                m_nVolumeTraded=100, m_nVolumeTotalOriginal=100)
        fills = [SimpleNamespace(**fields, m_strTradeID=i, m_nVolume=50, m_dPrice=6.0,
                                 m_strTradeDate=today) for i in ("first", "second")]
        reports = []

        def send(report):
            if report.get("deal_id") == "second" and report["replay_id"] == "first-round":
                return False
            reports.append(report)
            return True

        with patch.object(adapter, "g", SimpleNamespace(account="test", account_type="STOCK")), \
                patch.object(adapter, "_push_rpt", side_effect=send), \
                patch.object(adapter, "_order_rows", side_effect=lambda kind, day, historical:
                             [order] if kind == "order" else fills):
            request = {"t": "QUERY", "what": "ORDER", "oid": self.OID,
                       "code": "510500.SH", "day": today, "ipc_recovery": True}
            adapter._handle_order_query(None, dict(request, replay_id="first-round"))
            self.assertEqual([r["t"] for r in reports], ["ORDER_ST", "DEAL"])
            reports.clear()
            adapter._handle_order_query(None, dict(request, replay_id="retry"))
            self.assertEqual([r["t"] for r in reports], ["ORDER_ST", "DEAL", "DEAL", "ORDER_REPLAY_DONE"])
            self.assertTrue(all(r["replay_id"] == "retry" for r in reports))

    def test_order_error_accepts_only_own_adapter_suffix_and_sanitizes_funds(self):
        for adapter, code in ((qmt_adapter_stk, "510500.SH"), (qmt_adapter_opt, "90008321.SZO")):
            name = adapter.QMT_STRATEGY_NAME + "_&&&_" + self.OID + "_&&&_QMT_ADAPTER_"
            profile = adapter.CFG["profile"].upper()
            args = SimpleNamespace(accountID="mock", orderCode=code, strategyName=name + profile)
            with patch.object(adapter, "g", SimpleNamespace(account="mock")), \
                    patch.object(adapter, "_push_rpt") as push, patch.object(adapter, "log") as log:
                adapter.orderError_callback(None, args, "checkOrder 下单可用资金不足 sensitive")
                adapter.orderError_callback(None, args, "checkOrder 下单可用资金不足 sensitive")
                self.assertEqual(log.call_count, 1)
                self.assertEqual(push.call_count, 2)
                args.strategyName = name + ("OPT" if profile == "STK" else "STK")
                adapter.orderError_callback(None, args, "sensitive")
                self.assertEqual(push.call_count, 2)
                report, = push.call_args.args
                self.assertEqual(report["reason_code"], "funds")
                self.assertEqual(report["oid"], self.OID)
                self.assertNotIn("not_sent", report)
                self.assertNotIn("sensitive", str((report, log.call_args_list)))

    def test_order_error_requires_full_strategy_remark_account_and_code(self):
        adapter = qmt_adapter_stk
        name = adapter.QMT_STRATEGY_NAME + "_&&&_" + self.OID
        valid = dict(accountID="mock", orderCode="510500.SH", strategyName=name)
        with patch.object(adapter, "g", SimpleNamespace(account="mock")), \
                patch.object(adapter, "_push_rpt") as push, patch.object(adapter, "log") as log:
            for invalid in (dict(accountID="other"), dict(accountID=None), dict(orderCode=""),
                            dict(orderCode="10000001.SH"), dict(strategyName=self.OID),
                            dict(strategyName=name[:-1]), dict(strategyName="other_&&&_" + self.OID),
                            dict(strategyName=name + "_&&&_extra"), dict(strategyName=None)):
                adapter.orderError_callback(None, SimpleNamespace(**{**valid, **invalid}), "sensitive")
            push.assert_not_called()
            self.assertNotIn("sensitive", str(log.call_args_list))
            self.assertNotIn(self.OID, str(log.call_args_list))

    def test_cancel_rechecks_current_status_and_requires_host_for_early_orders(self):
        for adapter, code in ((qmt_adapter_stk, "510500.SH"), (qmt_adapter_opt, "10000001.SH")):
            instrument, exchange = code.split(".")
            state = SimpleNamespace(account="mock", account_type=adapter.CFG["account_type"], cancel_sent=set())
            row = SimpleNamespace(m_strAccountID="mock", m_strInstrumentID=instrument,
                                  m_strExchangeID=exchange, m_strOrderSysID="987", m_strRemark=self.OID,
                                  m_nVolumeTraded=0, m_nVolumeTotalOriginal=100)
            msg = dict(t="CANCEL", oid=self.OID, broker_id="987", code=code)
            with patch.object(adapter, "g", state), patch.object(adapter, "_push_rpt") as push, \
                    patch.object(adapter, "get_trade_detail_data", return_value=[row], create=True), \
                    patch.object(adapter, "cancel", return_value=True, create=True) as cancel:
                for status in (48, 49, 50, 51, 52, 55, 86, 255):
                    for result in (None, False, True, RuntimeError("unavailable")):
                        check = None if result is None else Mock(return_value=result)
                        if isinstance(result, Exception):
                            check.side_effect = result
                        with self.subTest(profile=adapter.CFG["profile"], status=status, result=result), \
                                patch.object(adapter, "can_cancel_order", check, create=True):
                            row.m_nOrderStatus = status
                            state.cancel_sent.clear()
                            cancel.reset_mock()
                            push.reset_mock()
                            adapter._handle_order_query(None, msg)
                            expected = ((status in (48, 49) and result is True)
                                        or (status in (50, 55) and result in (None, True)))
                            push.assert_called_once()
                            self.assertIs(push.call_args.args[0]["accepted"], expected)
                            if expected:
                                adapter._handle_order_query(None, msg)
                            self.assertEqual(cancel.call_count, int(expected))
                state.cancel_sent.clear()
                row.m_nOrderStatus = 49
                cancel.reset_mock()
                with patch.object(adapter, "can_cancel_order", return_value=True, create=True):
                    adapter._handle_order_query(None, dict(msg, broker_id="wrong"))
                    row.m_nOrderStatus = 52
                    adapter._handle_order_query(None, msg)
                    cancel.assert_not_called()

    def test_adapter_query_replays_same_deal_as_callback_and_cancels_exact_order(self):
        profiles = ((qmt_adapter_stk, "510500.SH"), (qmt_adapter_opt, "10000001.SH"))
        cases = [(adapter, code, legacy) for adapter, code in profiles for legacy in (False, True)]
        for adapter, code, legacy in cases:
            with self.subTest(profile=adapter.CFG["profile"], legacy=legacy):
                self.assertEqual(adapter.PROTO_VERSION, shm_protocol.PROTO_VERSION)
                self.assertEqual(adapter.channels(adapter.CFG["profile"],
                                                 adapter.CFG["strategy_id"]),
                                 shm_protocol.channels(adapter.CFG["profile"],
                                                       adapter.CFG["strategy_id"]))
                instrument, exchange = code.split(".")
                today = datetime.date.today().strftime("%Y%m%d")
                oid = self.OID
                if legacy:
                    oid = "I" + adapter._legacy_strategy_tag(adapter.CFG["strategy_id"]) + "a" * 20
                common = {
                    "m_strAccountID": "test-account", "m_strInstrumentID": instrument,
                    "m_strExchangeID": exchange, "m_strOrderSysID": "987",
                    "m_strRemark": oid,
                }
                order = SimpleNamespace(**common, m_strInsertDate=today, m_nOrderStatus=55,
                                        m_nVolumeTraded=40, m_nVolumeTotalOriginal=100)
                unrelated = SimpleNamespace(**{**common, "m_strAccountID": "other"},
                                            m_strInsertDate=today, m_nOrderStatus=50,
                                            m_nVolumeTraded=0, m_nVolumeTotalOriginal=100)
                fill = SimpleNamespace(**common, m_strTradeID="d1", m_nVolume=40,
                                       m_dPrice=6.0, m_strTradeDate=today, m_strTradeTime="102930")
                data = {"order": [order, unrelated], "deal": [fill]}
                reports = []
                account_type = adapter.CFG["account_type"]
                state = SimpleNamespace(account="test-account", account_type=account_type,
                                        cancel_sent=set())
                info = Mock(side_effect=lambda account, kind, item, strategy: data[item])
                with patch.object(adapter, "g", state), patch.object(adapter, "_push_rpt", reports.append), \
                        patch.object(adapter, "get_trade_detail_data", info, create=True), \
                        patch.object(adapter, "cancel", return_value=True, create=True) as cancel:
                    context = object()
                    base = {"oid": oid, "code": code, "day": today,
                            "profile": adapter.CFG["profile"]}
                    adapter._handle_order_query(context, dict(base, t="QUERY"))
                    self.assertEqual(info.call_args_list, [
                        call("test-account", account_type, "order", "IDX_MOM_SHM"),
                        call("test-account", account_type, "deal", "IDX_MOM_SHM"),
                    ])
                    self.assertEqual(reports[0]["broker_qty"], 100)
                    self.assertEqual(reports[0]["filled"], 40)
                    self.assertEqual(reports[0]["source"], "query")
                    self.assertEqual(reports[0]["legacy_tag"], legacy)
                    adapter.deal_callback(context, fill)
                    self.assertEqual(reports[1], reports[2])
                    self.assertEqual(reports[2]["legacy_tag"], legacy)

                    adapter._handle_order_query(context, dict(base, t="CANCEL", broker_id="wrong"))
                    cancel.assert_not_called()
                    self.assertFalse(reports[-1]["accepted"])
                    with patch.object(adapter, "can_cancel_order", return_value=False, create=True) as check:
                        adapter._handle_order_query(context, dict(base, t="CANCEL", broker_id="987"))
                        check.assert_called_once_with("987", "test-account", account_type)
                        self.assertFalse(reports[-1]["accepted"])
                        cancel.assert_not_called()
                    adapter._handle_order_query(context, dict(base, t="CANCEL", broker_id="987"))
                    adapter._handle_order_query(context, dict(base, t="CANCEL", broker_id="987"))
                    cancel.assert_called_once_with("987", "test-account", account_type, context)
                    self.assertEqual(info.call_args, call("test-account", account_type, "order", "IDX_MOM_SHM"))
                    self.assertTrue(reports[-1]["accepted"])
                    order.m_nOrderStatus = 53
                    adapter._handle_order_query(context, dict(base, t="QUERY", broker_id="987"))
                    self.assertEqual(reports[-2]["status"], 53)
                    self.assertEqual(reports[-1]["deal_id"], "d1")

    def test_large_position_snapshot_stays_within_report_slots(self):
        adapter = qmt_adapter_stk
        profile = adapter.CFG["profile"]
        slot = adapter.channels(profile)["rpt"][1] - 4
        positions = [SimpleNamespace(m_strInstrumentID=str(600000 + i),
                                     m_strExchangeID="SH", m_strInstrumentName="标的" * 20,
                                     m_nVolume=100, m_nCanUseVolume=100, m_dOpenPrice=5.0,
                                     m_dMarketValue=500.0) for i in range(20)]
        reports = []
        state = SimpleNamespace(account="a", account_type="STOCK", snapshot_seq=0)
        with patch.object(adapter, "g", state), \
                patch.object(adapter, "_push_rpt", side_effect=lambda msg: not reports.append(msg)), \
                patch.object(adapter, "get_trade_detail_data", return_value=positions, create=True):
            adapter._push_position(None, "position-request")
        self.assertEqual(len(reports), 20)
        self.assertEqual(len({m["snapshot"] for m in reports}), 1)
        self.assertEqual({m["request_id"] for m in reports}, {"position-request"})
        self.assertEqual([m["part"] for m in reports], list(range(20)))
        for message in reports:
            self.assertLessEqual(len(json.dumps(message, ensure_ascii=False).encode("utf-8")), slot)

    def test_open_order_scan_reports_only_unsettled_strategy_orders(self):
        for adapter in (qmt_adapter_stk, qmt_adapter_opt):
            with self.subTest(profile=adapter.CFG["profile"]):
                common = {"m_strAccountID": "a", "m_strRemark": self.OID,
                          "m_strOrderSysID": "99", "m_strInsertDate": "20261207",
                          "m_nVolumeTraded": 0, "m_nVolumeTotalOriginal": 100}
                rows = [SimpleNamespace(**common, m_nOrderStatus=state)
                        for state in (49, 50, 51, 52, 53, 54, 55, 56, 57, 255)]
                rows.append(SimpleNamespace(m_strAccountID="b", m_strRemark=self.OID, m_nOrderStatus=50))
                rows.append(SimpleNamespace(m_strAccountID="a", m_strRemark="manual", m_nOrderStatus=50))
                data = {"account": [], "order": rows}
                reports = []
                account_type = adapter.CFG["account_type"]
                state = SimpleNamespace(account="a", account_type=account_type, snapshot_seq=0)
                with patch.object(adapter, "g", state), \
                        patch.object(adapter, "_push_rpt", side_effect=lambda m: not reports.append(m)), \
                        patch.object(adapter, "get_trade_detail_data", create=True,
                                     side_effect=lambda a, typ, kind, *strategy: data[kind]) as query:
                    adapter._push_open_orders("not-ready")
                    self.assertIn("error", reports.pop())
                    data["account"] = [object()]
                    adapter._push_open_orders("ready")
                    self.assertEqual([m["items"][0]["status"] for m in reports],
                                     [49, 50, 51, 52, 55, 255])
                    self.assertEqual({m["request_id"] for m in reports}, {"ready"})
                    self.assertEqual({m["total"] for m in reports}, {6})
                    self.assertEqual(query.call_args_list, [
                        call("a", account_type, "account"),
                        call("a", account_type, "account"),
                        call("a", account_type, "order", "IDX_MOM_SHM"),
                    ])


class AdapterOptionPositionTests(unittest.TestCase):
    def test_option_snapshot_maps_qmt_sides_and_ignores_order_direction(self):
        adapter = qmt_adapter_opt
        raw = (0, "1", b"2", 48, 49, 50, None, "", True, 7)
        positions = [SimpleNamespace(m_strInstrumentID="10000001", m_strExchangeID="SH",
                                     m_nVolume=1, m_nDirection="unused", m_eSideFlag=value)
                     for value in raw]
        del positions[6].m_eSideFlag
        state = SimpleNamespace(account="test-account", account_type="STOCK_OPTION", snapshot_seq=0)
        with patch.object(adapter, "g", state), patch.object(adapter, "_push_rpt", return_value=True) as push, \
                patch.object(adapter, "get_trade_detail_data", return_value=positions, create=True) as query:
            adapter._push_position(None, "position-request")
        query.assert_called_once_with("test-account", "STOCK_OPTION", "position")
        reports = [call.args[0] for call in push.call_args_list]
        self.assertEqual(len(reports), len(raw))
        self.assertTrue(all(row["request_id"] == "position-request" for row in reports))
        self.assertEqual([row["items"][0]["side_flag"] for row in reports],
                         [0, 1, 2, 0, 1, 2, None, None, None, None])


class RouterTests(unittest.TestCase):
    """命令路由：行情命令只发 mkt，交易命令按 profile 定向，QUERY/PING 广播两账户。"""

    OID = ("J" + qmt_adapter_stk._strategy_tag(qmt_adapter_stk.CFG["strategy_id"])
           + "a" * 10)

    def test_routes_market_orders_and_queries_and_rejects_unknown_profile(self):
        stk, opt, market = Mock(), Mock(), Mock()
        router = engine.Router({"stk": stk, "opt": opt}, market)

        # 行情命令只走 mkt，绝不落到交易账户
        for cmd in ("SUB", "UNSUB", "HIST_REQ", "OPTLIST"):
            with self.subTest(cmd=cmd):
                for gateway in (stk, opt, market):
                    gateway.reset_mock()
                message = {"t": cmd, "session": "mkt-id"}
                self.assertTrue(router.send(message))
                market.send.assert_called_once_with(message, timeout=0.05)
                stk.send.assert_not_called()
                opt.send.assert_not_called()

        # 交易命令按 profile 定向；未知 profile 直接拒绝
        for profile, wire, other in (("stk", stk, opt), ("opt", opt, stk)):
            for message in ({"t": "QUERY", "what": "ORDER"}, {"t": "CANCEL"}):
                with self.subTest(profile=profile, kind=message["t"]):
                    wire.reset_mock()
                    other.reset_mock()
                    message.update(oid=self.OID, profile=profile)
                    router.send(message)
                    wire.send.assert_called_once_with(message, timeout=0.05)
                    other.send.assert_not_called()
        self.assertFalse(router.send({"t": "CANCEL", "oid": self.OID, "profile": "unknown"}))

        # QUERY/PING 广播到两个账户，任一失败即整体失败
        stk.reset_mock()
        opt.reset_mock()
        stk.send.return_value = False
        broadcast = {"t": "QUERY", "what": "POSITION", "ipc_recovery": True}
        self.assertFalse(router.send(broadcast, timeout=0.05))
        stk.send.assert_called_once_with(broadcast, timeout=0)
        opt.send.assert_called_once_with(broadcast, timeout=0)


class MultiInstanceIsolationTests(unittest.TestCase):
    """P1 多实例隔离：strategy_id 派生独立通道名 + oid 委托标签认领。"""

    def test_channels_partition_by_strategy_id(self):
        base = shm_protocol.channels("stk", "")
        a = shm_protocol.channels("stk", "alpha")
        b = shm_protocol.channels("stk", "beta")
        # 同一 strategy_id 稳定、可重复
        self.assertEqual(shm_protocol.channels("stk", "alpha"), a)
        self.assertNotEqual(a, b)
        self.assertNotIn("md", a)
        self.assertNotEqual(shm_protocol.channels("mkt", "alpha")["md"],
                            shm_protocol.channels("mkt", "beta")["md"])
        self.assertNotEqual(a["cmd"][0], b["cmd"][0])
        self.assertNotEqual(a["rpt"][0], b["rpt"][0])
        # 未指定 strategy_id 退回旧通道名（无 suffix）
        self.assertEqual(base["cmd"][0], "idxmom_stk_cmd" + shm_protocol._TAG_SUFFIX)

    def test_open_order_scan_skips_other_strategy_orders(self):
        adapter = qmt_adapter_stk
        mine, theirs = "strategy_19", "strategy_21"
        short_tag = adapter._legacy_strategy_tag(mine)
        self.assertEqual(short_tag, adapter._legacy_strategy_tag(theirs))
        own = "J" + adapter._strategy_tag(mine) + "x" * 10
        other = "J" + adapter._strategy_tag(theirs) + "x" * 10
        old = "I" + short_tag + "y" * 20
        common = {"m_strAccountID": "a", "m_strOrderSysID": "99",
                  "m_strInsertDate": "20261207", "m_nVolumeTraded": 0,
                  "m_nVolumeTotalOriginal": 100}
        rows = [
            SimpleNamespace(**common, m_strRemark=own, m_nOrderStatus=50),
            SimpleNamespace(**common, m_strRemark=other, m_nOrderStatus=50),
            SimpleNamespace(**common, m_strRemark=old, m_nOrderStatus=50),
            SimpleNamespace(**common, m_strRemark="manual", m_nOrderStatus=50),
        ]
        data = {"account": [object()], "order": rows}
        reports = []
        state = SimpleNamespace(account="a", account_type="STOCK", snapshot_seq=0)
        with patch.dict(adapter.CFG, strategy_id=mine), \
                patch.object(adapter, "g", state), \
                patch.object(adapter, "_push_rpt", side_effect=lambda m: not reports.append(m)), \
                patch.object(adapter, "get_trade_detail_data", create=True,
                             side_effect=lambda a, typ, kind, *strategy: data[kind]):
            adapter._push_open_orders("ready")
        items = [m["items"][0] for m in reports]
        self.assertEqual([(row["oid"], row["legacy_tag"]) for row in items],
                         [(own, False), (old, True)])

    def test_engine_oid_carries_strategy_tag(self):
        with patch.dict(engine.CFG, strategy_id="solo"):
            for _ in range(5):
                oid = engine._new_oid()
                self.assertEqual(len(oid.encode("ascii")), 23)
                self.assertEqual(oid[0], "J")
                self.assertEqual(oid[1:13], engine._strategy_tag("solo"))
                for adapter in (qmt_adapter_stk, qmt_adapter_opt):
                    with patch.dict(adapter.CFG, strategy_id="solo"):
                        self.assertTrue(adapter._is_own_oid(oid))


class SnapshotRecoveryTests(unittest.TestCase):
    """P0 状态恢复：先解析校验再原子提交，损坏或策略冲突禁止写回。"""

    def test_script_entry_restores_and_saves_its_own_state(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "state.json"
            path.write_text(json.dumps({"v": 2, "realized": 37}), encoding="utf-8")
            env = {key: value for key, value in os.environ.items()
                   if not key.upper().startswith("IM_")}
            env.update(IM_STATE_FILE=str(path),
                       IM_HISTORY_FILE=str(Path(scratch) / "history.json"),
                       IM_AUDIT_OFF="1")
            script = textwrap.dedent("""
                import runpy
                import sys
                from unittest.mock import patch

                class GatewayReached(Exception):
                    pass

                def check_state_at_attach(*args, **kwargs):
                    running_engine = sys.modules["__main__"]
                    assert "engine" not in sys.modules
                    assert running_engine.g.realized == 37
                    running_engine.g.realized = 41
                    assert running_engine.save_state(force=True)
                    raise GatewayReached

                with patch("etf_mom.shm_protocol.ShmRing", side_effect=check_state_at_attach):
                    try:
                        runpy.run_path("engine.py", run_name="__main__")
                    except GatewayReached:
                        pass
                    else:
                        raise AssertionError("script did not reach gateway attach")
            """)
            result = subprocess.run([sys.executable, "-B", "-c", script],
                                    cwd=Path(__file__).resolve().parents[1], env=env,
                                    capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 0, result.stderr.decode(errors="replace"))
            saved = json.loads(path.read_text(encoding="utf-8"))
            book = saved["books"]["510500.SH"] if saved["v"] == 3 else saved
            self.assertEqual(book["realized"], 41)

    def _fresh_g(self):
        state = engine.G()
        for key, value in engine._fresh_state().items():
            setattr(state, key, value)
        return state

    def test_bad_order_stops_before_save(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "state.json"
            snap = {"v": 2, "day": "20261207",
                    "pos": {"dir": 1, "etf_qty": 100, "etf_px": 6.0,
                            "etf_day": "20261207"},
                    "orders": {
                        "I" + "g" * 22: {"status": "FILLED", "day": "20261207", "qty": 100,
                                         "side": "BUY", "leg": "ETF", "profile": "stk", "contract": "510500.SH",
                                         "filled": 100, "deal_ids": []},
                        "I" + "b" * 22: {"day": "20261207"},
                    },
                    "legacy_orders": {},
                    "ledger": {"strategy_id": engine.CFG["strategy_id"],
                               "positions": {}, "journal": []}}
            path.write_text(json.dumps(snap), encoding="utf-8")
            state = self._fresh_g()
            with patch.object(engine, "g", state), \
                    patch.dict(engine.CFG, persist=True, state_file=str(path)):
                with self.assertRaisesRegex(RuntimeError, "委托归属"):
                    engine.load_state()
                self.assertFalse(state.orders)
                self.assertFalse(engine.save_state(force=True))
                self.assertEqual(json.loads(path.read_text(encoding="utf-8")), snap)

    def test_strategy_mismatch_blocks_save_back_to_original_path(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "state.json"
            original = json.dumps({"v": 2, "day": "20261207",
                                   "ledger": {"strategy_id": "other-strategy",
                                              "positions": {}}})
            path.write_text(original, encoding="utf-8")
            state = self._fresh_g()
            with patch.object(engine, "g", state), \
                    patch.dict(engine.CFG, persist=True, state_file=str(path)):
                with self.assertRaisesRegex(RuntimeError, "策略标识"):
                    engine.load_state()
                self.assertTrue(state.state_foreign)
                # 禁止写回原路径：save_state 返回 False，原文件内容不变
                self.assertFalse(engine.save_state(force=True))
                self.assertEqual(path.read_text(encoding="utf-8"), original)

class OvernightEtfQuoteTests(unittest.TestCase):
    """P0 隔夜 ETF 首次卖出：报价有效期检查，禁止用前一日缓存价。"""

    def _now(self):
        return datetime.datetime(2026, 12, 8, 9, 35, 0,
                                 tzinfo=engine.MARKET_TZ).timestamp()

    def test_etf_close_px_rejects_stale_previous_day_price(self):
        state = engine.G()
        state.last_px = {engine.CFG["etf_code"]: 6.05}
        state.quote_source_at = {}
        state.last_quote_ts = {engine.CFG["etf_code"]: "202612071455"}
        state.last_option_close_warning = {}
        with patch.object(engine, "g", state), \
                patch.object(engine, "_sub") as sub:
            self.assertEqual(engine._etf_close_px(self._now()), 0.0)
            sub.assert_called_once_with(engine.CFG["etf_code"])

class ShmRingBadSlotTests(unittest.TestCase):
    """P1 共享内存：坏槽跳过后推进读游标并计数，避免死循环。"""

    def _ring(self, slot_size=64, capacity=4, protocol=shm_protocol):
        ring = protocol.ShmRing.__new__(protocol.ShmRing)
        ring.name = "test-ring"
        ring.slot_size = slot_size
        ring.capacity = capacity
        ring._size = protocol.HDR_SIZE + slot_size * capacity
        ring._mm = mmap.mmap(-1, ring._size)
        ring._bad_slots = 0
        protocol._init_header(ring._mm, slot_size, capacity)
        self.addCleanup(ring.close)
        return ring

    def test_permit_visible_across_protocols_and_revoked_at_restart(self):
        for module in (qmt_adapter_stk, qmt_adapter_opt):
            ring = self._ring(protocol=module)
            engine_side = shm_protocol.ShmRing.__new__(shm_protocol.ShmRing)
            engine_side._mm = ring._mm
            self.assertEqual(ring.permit(), 0)
            engine_side.set_permit(9876543210)
            self.assertEqual(ring.permit(), 9876543210)
            module._init_header(ring._mm, ring.slot_size, ring.capacity)
            self.assertEqual(engine_side.permit(), 0)

    def test_publish_and_consume_never_pack_into_live_header(self):
        for module in (shm_protocol, qmt_adapter_stk, qmt_adapter_opt):
            ring = self._ring(capacity=1, protocol=module)
            with self.subTest(module=module.__name__), patch.object(
                    module.struct, "pack_into", wraps=struct.pack_into) as pack:
                self.assertTrue(ring.push({"t": "TEST"}))
                self.assertFalse(ring.push({"t": "FULL"}, timeout=0))
                ring.heartbeat()
                self.assertEqual(ring.pop_all(), [{"t": "TEST"}])
                self.assertTrue(all(c.args[2] >= module.HDR_SIZE for c in pack.call_args_list))

    def test_invalid_report_cursor_prevents_submit_reservation(self):
        for adapter in (qmt_adapter_stk, qmt_adapter_opt):
            with self.subTest(module=adapter.__name__), patch.object(adapter, "g", adapter.G()):
                adapter._ensure_state()
                ring = adapter.g.rpt = self._ring(protocol=adapter)
                adapter._publish_cursor(ring._mm, adapter.OFF_R, adapter.OFF_R_GEN, 1,
                                        ring.stats()["generation"])
                self.assertFalse(adapter._reserve_submit_reply())
                self.assertFalse(adapter.g.submit_reply_reserved)

    def test_invalid_cursors_never_rewind_replay_or_overwrite(self):
        for module in (shm_protocol, qmt_adapter_stk, qmt_adapter_opt):
            with self.subTest(module=module.__name__):
                ring = self._ring(protocol=module)
                for i in range(8):
                    self.assertTrue(ring.push({"t": "OLD"}))
                    ring.pop_all()
                ring.push({"t": "NEXT"})
                slots = ring._mm[module.HDR_SIZE:]
                for w in (0, 7, 13):
                    module._store64(ring._mm, module.OFF_W, w)
                    self.assertFalse(ring.stats()["cursor_valid"])
                    self.assertEqual(ring.pop_all(), [])
                    self.assertFalse(ring.push({"t": "REJECT"}, timeout=0))
                    self.assertEqual(ring.stats()["read"], 8)
                    self.assertEqual(ring.stats()["write"], w)
                    self.assertEqual(ring._mm[module.HDR_SIZE:], slots)
                module._store64(ring._mm, module.OFF_W, 9)
                self.assertEqual(ring.pop_all(), [{"t": "NEXT"}])
                self.assertEqual(ring.pop_all(), [])
                self.assertEqual(ring.stats()["dropped"], 3)

    def test_restart_reusing_cursor_pair_discards_old_and_delivers_new_once(self):
        for module in (shm_protocol, qmt_adapter_stk, qmt_adapter_opt):
            for at_store in (False, True):
                with self.subTest(module=module.__name__, at_store=at_store):
                    with patch.object(module, "_now_ms", return_value=123):
                        ring = self._ring(protocol=module)
                    generation = ring.stats()["generation"]
                    self.assertTrue(ring.push({"t": "OLD"}))
                    loads, store = module.json.loads, module._store64

                    def restart():
                        module._init_header(ring._mm, ring.slot_size, ring.capacity)
                        self.assertTrue(ring.push({"t": "NEW"}))
                        self.assertEqual((ring.stats()["read"], ring.stats()["write"]), (0, 1))

                    def decode(raw):
                        msg = loads(raw)
                        restart()
                        return msg

                    def commit(mm, offset, value):
                        if offset == module.OFF_R and value == 1:
                            restart()
                        store(mm, offset, value)

                    hook = (patch.object(module, "_store64", side_effect=commit) if at_store
                            else patch.object(module.json, "loads", side_effect=decode))
                    with hook, patch.object(module, "_now_ms", return_value=123):
                        self.assertEqual(ring.pop_all(), [])
                    self.assertGreater(ring.stats()["generation"], generation)
                    self.assertEqual(ring.stats()["read"], 0)
                    self.assertEqual(ring.pop_all(), [{"t": "NEW"}])
                    self.assertEqual(ring.pop_all(), [])

    def test_consumer_restart_during_write_does_not_publish_old_command(self):
        for module in (shm_protocol, qmt_adapter_stk, qmt_adapter_opt):
            with self.subTest(module=module.__name__):
                ring = self._ring(protocol=module)
                store = module._store64

                def commit(mm, offset, value):
                    if offset == module.OFF_W and value == 1:
                        module._init_header(mm, ring.slot_size, ring.capacity)
                    store(mm, offset, value)

                with patch.object(module, "_store64", side_effect=commit):
                    self.assertFalse(ring.push({"t": "OLD"}, timeout=0))
                self.assertEqual(ring.pop_all(), [])
                self.assertEqual(ring.stats()["dropped"], 0)
                self.assertTrue(ring.push({"t": "NEW"}))
                self.assertEqual(ring.pop_all(), [{"t": "NEW"}])

    def test_writer_waiting_for_space_does_not_retry_across_restart(self):
        for module in (shm_protocol, qmt_adapter_stk, qmt_adapter_opt):
            with self.subTest(module=module.__name__):
                ring = self._ring(capacity=1, protocol=module)
                self.assertTrue(ring.push({"t": "FULL"}))
                with patch.object(module.time, "sleep", side_effect=lambda _:
                                  module._init_header(ring._mm, ring.slot_size, ring.capacity)):
                    self.assertFalse(ring.push({"t": "OLD"}))
                self.assertEqual(ring.stats()["dropped"], 0)
                self.assertEqual(ring.pop_all(), [])

    @unittest.skipUnless(os.name == "nt", "Windows 命名共享内存")
    def test_restarted_writer_in_another_process_reuses_cursors(self):
        tag = "idxmom-ipc-test-" + engine.uuid.uuid4().hex
        writer = textwrap.dedent("""
            import sys
            from qmt_adapter_stk import ShmRing
            ring = ShmRing(sys.argv[1], 64, 4, create=True, wait=1)
            if not ring.push({"t": sys.argv[2]}, timeout=0):
                raise RuntimeError("push failed")
            ring.close()
        """)

        def publish(kind):
            subprocess.run([sys.executable, "-B", "-c", writer, tag, kind], check=True,
                           timeout=15, cwd=Path(__file__).resolve().parents[1])

        with mmap.mmap(-1, shm_protocol.HDR_SIZE + 64 * 4, tagname=tag):
            publish("OLD")
            reader = shm_protocol.ShmRing(tag, 64, 4, create=False, wait=1)
            self.addCleanup(reader.close)
            loads = json.loads

            def restart(raw):
                msg = loads(raw)
                publish("NEW")
                return msg

            with patch.object(json, "loads", side_effect=restart):
                self.assertEqual(reader.pop_all(), [])
            self.assertEqual(reader.pop_all(), [{"t": "NEW"}])
            self.assertEqual(reader.pop_all(), [])

    def test_transient_zero_and_reset_while_decoding(self):
        for module in (shm_protocol, qmt_adapter_stk, qmt_adapter_opt):
            with self.subTest(module=module.__name__):
                ring = self._ring(protocol=module)
                ring.push({"t": "A"})
                ring.push({"t": "B"})
                ring.pop_all(limit=1)
                load = module._load64
                zeros = [0]

                def transient_zero(mm, offset):
                    if zeros and offset == module.OFF_W:
                        return zeros.pop()
                    return load(mm, offset)

                with patch.object(module, "_load64", side_effect=transient_zero):
                    self.assertEqual(ring.pop_all(), [{"t": "B"}])
                ring.push({"t": "OLD"})

                def reset(_):
                    module._init_header(ring._mm, ring.slot_size, ring.capacity)
                    return {"t": "OLD"}

                with patch.object(module.json, "loads", side_effect=reset):
                    self.assertEqual(ring.pop_all(), [])
                self.assertEqual(ring.stats()["read"], 0)
                self.assertTrue(ring.push({"t": "NEW"}))
                self.assertEqual(ring.pop_all(), [{"t": "NEW"}])

    def test_submit_result_keeps_last_slot_even_when_report_arrives_during_passorder(self):
        for adapter, kind, code in ((qmt_adapter_stk, "ETF", "510500.SH"),
                                    (qmt_adapter_opt, "OPT", "10000001.SH")):
            oid = "J" + adapter._strategy_tag(adapter.CFG["strategy_id"]) + "a" * 10
            request = {"oid": oid, "kind": kind, "code": code, "qty": 100, "price": 6.0,
                       "expires_at": 125, "side": "BUY", "action": "OPEN_LONG"}
            for failure in (False, True):
                with self.subTest(adapter=adapter.__name__, failure=failure), \
                        patch.object(adapter, "g", adapter.G()), patch.dict(adapter.CFG, log=False), \
                        patch.object(adapter.time, "time", return_value=100):
                    adapter._ensure_state()
                    adapter.g.account = "mock"
                    ring = adapter.g.rpt = self._ring(slot_size=1024, capacity=2, protocol=adapter)
                    self.assertTrue(ring.push({"t": "PONG"}))

                    def passorder(*args):
                        self.assertEqual(ring.stats()["depth"], 1)
                        self.assertFalse(adapter._push_rpt({"t": "ORDER_ST", "oid": oid}))
                        if failure:
                            raise RuntimeError("订单调用结果未确认")

                    with patch.object(adapter, "passorder", create=True, side_effect=passorder):
                        with patch.object(adapter, "_authorized", return_value=True):
                            adapter._submit(None, request)
                    pong, result = ring.pop_all()
                    self.assertEqual(pong["t"], "PONG")
                    self.assertEqual(result["oid"], oid)
                    self.assertEqual(result["t"], "ORDER_ERR" if failure else "ORDER_ACK")
                    self.assertNotIn("not_sent", result)
                    if failure:
                        self.assertIn("订单调用结果未确认", result["msg"])
                    self.assertEqual(ring.stats()["dropped"], 1)
                    self.assertFalse(adapter.g.submit_reply_reserved)

    def test_reserved_slots_and_batched_reads_preserve_unread_commands(self):
        gateway = engine.Gateway(engine.Bus(), "stk")
        gateway.cmd = ring = self._ring(slot_size=256, capacity=20)
        backlog = [{"t": "ORDER", "oid": str(i)} for i in range(4)]
        for order in backlog:
            self.assertTrue(gateway.send(order, timeout=0))
        self.assertFalse(gateway.send({"t": "ORDER", "oid": "overflow"}, timeout=0))
        urgent = [{"t": "CANCEL", "oid": "a"},
                  {"t": "QUERY", "what": "ORDER", "ipc_recovery": True, "oid": "b"}]
        for command in urgent:
            self.assertTrue(gateway.send(command, timeout=0))
        self.assertEqual(ring.stats()["high_water"], 6)
        self.assertEqual(ring.stats()["dropped"], 1)
        self.assertEqual(ring.pop_all(limit=2), backlog[:2])
        self.assertEqual(ring.stats()["depth"], 4)
        self.assertEqual(ring.pop_all(), backlog[2:] + urgent)
        self.assertEqual(ring.stats()["high_water"], 6)

    def test_write_scheduled_after_its_deadline_is_not_published(self):
        for protocol in (shm_protocol, qmt_adapter_stk, qmt_adapter_opt):
            with self.subTest(protocol=protocol.__name__):
                ring = self._ring(capacity=1, protocol=protocol)
                self.assertTrue(ring.push({"t": "ORDER"}, timeout=0))
                with patch.object(protocol.time, "monotonic", side_effect=(10.0, 10.0, 10.052)), patch.object(
                        protocol.time, "sleep", side_effect=lambda delay: ring.pop_all()):
                    self.assertFalse(ring.push({"t": "CANCEL"}, timeout=0.05))
                self.assertEqual(ring.pop_all(), [])
                self.assertEqual(ring.stats()["dropped"], 1)

    def test_gateway_keeps_blocked_batch_and_leaves_later_slots_in_ring(self):
        bus = engine.Bus()
        bus.q = queue.Queue(maxsize=1)
        self.assertTrue(bus.emit("stk.rpt.deal", "already queued"))
        gateway = engine.Gateway(bus, "stk")
        gateway.rpt = self._ring(slot_size=128, capacity=40)
        reports = [{"t": "DEAL", "n": i} for i in range(36)]
        for report in reports:
            self.assertTrue(gateway.rpt.push(report, timeout=0))
        with patch.object(gateway.rpt, "pop_all", wraps=gateway.rpt.pop_all) as pop:
            gateway.start()
            try:
                deadline = engine.time.monotonic() + 2
                while gateway.rpt.stats()["read"] < 32 and engine.time.monotonic() < deadline:
                    threading.Event().wait(0.005)
                self.assertEqual(bus.q.qsize(), 1)
                self.assertEqual(gateway.rpt.stats()["read"], 32)
                self.assertEqual(bus.q.get(timeout=2)[1], "already queued")
                actual = [bus.q.get(timeout=2)[1] for _ in reports]
                self.assertEqual(actual, reports)
                self.assertEqual([call.kwargs["limit"] for call in pop.call_args_list], [32] * pop.call_count)
            finally:
                gateway.stop()

    def test_bus_bounds_each_lane_and_coalesces_ticks(self):
        bus = engine.Bus()
        for _ in range(3):
            bus.emit("sys.tick")
        for idx in range(2048):
            self.assertTrue(bus.emit("stk.rpt.deal", idx))
        for idx in range(1024):
            self.assertTrue(bus.emit("mkt.md.bar", idx))
        self.assertFalse(bus.emit("stk.rpt.deal", 2048))
        self.assertFalse(bus.emit("mkt.md.bar", 1024))
        with patch.object(bus, "dispatch") as dispatch:
            bus.dispatch_pending()
            self.assertEqual(dispatch.call_args_list[0].args, ("sys.tick", None))
            self.assertEqual(dispatch.call_count, 1 + 64 + 32)
            self.assertEqual(dispatch.call_args_list[-1].args, ("mkt.md.bar", 31))
        self.assertEqual(bus.q.qsize(), 2048 - 64)
        self.assertEqual(bus.market_q.qsize(), 1024 - 32)

    def test_gateway_can_stop_while_its_downstream_queue_is_full(self):
        bus = engine.Bus()
        bus.q = queue.Queue(maxsize=1)
        bus.emit("stk.rpt.deal", None)
        gateway = engine.Gateway(bus, "stk")
        gateway.rpt = self._ring(slot_size=128)
        gateway.rpt.push({"t": "DEAL"})
        gateway.start()
        try:
            deadline = engine.time.monotonic() + 2
            while not gateway.rpt.stats()["read"] and engine.time.monotonic() < deadline:
                threading.Event().wait(0.005)
            self.assertEqual(gateway.rpt.stats()["read"], 1)
        finally:
            gateway.stop()
        self.assertTrue(all(not reader.is_alive() for reader in gateway._readers.values()))

    @unittest.skipUnless(os.name == "nt", "Windows 命名共享内存")
    def test_old_protocol_rings_are_rejected(self):
        tag = "idxmom-ipc-test-" + engine.uuid.uuid4().hex
        for module in (shm_protocol, qmt_adapter_stk, qmt_adapter_opt):
            legacy_header = "<8sIIIIQQQQ"
            size = struct.calcsize(legacy_header) + 64 * 4
            for version in (7, 8, 9, 10):
                with self.subTest(module=module.__name__, version=version), mmap.mmap(-1, size, tagname=tag) as mm:
                    struct.pack_into(legacy_header, mm, 0, module.MAGIC, version, 64, 4, 0, 0, 0, 0, 0)
                    with self.assertRaisesRegex(RuntimeError, "协议版本不匹配"):
                        module.ShmRing(tag, 64, 4, create=False, wait=0)

    def test_pop_all_advances_past_bad_slots_and_counts(self):
        ring = self._ring()
        mm = ring._mm
        slot = ring.slot_size
        # 坏槽 1：长度 0（n <= 0）
        self.assertTrue(ring.push({"t": "BAD"}))
        struct.pack_into("<I", mm, shm_protocol.HDR_SIZE, 0)
        self.assertEqual(ring.pop_all(), [])
        self.assertEqual(ring._bad_slots, 1)
        self.assertEqual(struct.unpack_from("<Q", mm, shm_protocol.OFF_R)[0], 1)

        # 好槽（index 1）+ 坏槽 2：长度超限（n > slot_size-4）
        good = {"t": "PONG", "ts": 1}
        payload = json.dumps(good, ensure_ascii=False,
                             separators=(",", ":")).encode("utf-8")
        pos = shm_protocol.HDR_SIZE + (1 % ring.capacity) * slot
        struct.pack_into("<I", mm, pos, len(payload))
        mm[pos + 4:pos + 4 + len(payload)] = payload
        pos2 = shm_protocol.HDR_SIZE + (2 % ring.capacity) * slot
        struct.pack_into("<I", mm, pos2, slot)   # 超限
        struct.pack_into("<Q", mm, shm_protocol.OFF_W, 3)
        self.assertEqual(ring.pop_all(), [good])
        self.assertEqual(ring._bad_slots, 2)
        self.assertEqual(struct.unpack_from("<Q", mm, shm_protocol.OFF_R)[0], 3)

        # 坏槽 3：长度合法但 JSON 损坏（异常分支）
        pos3 = shm_protocol.HDR_SIZE + (3 % ring.capacity) * slot
        bad_payload = b"\xff\xfe\x00\x01"
        struct.pack_into("<I", mm, pos3, len(bad_payload))
        mm[pos3 + 4:pos3 + 4 + len(bad_payload)] = bad_payload
        struct.pack_into("<Q", mm, shm_protocol.OFF_W, 4)
        self.assertEqual(ring.pop_all(), [])
        self.assertEqual(ring._bad_slots, 3)
        self.assertEqual(struct.unpack_from("<Q", mm, shm_protocol.OFF_R)[0], 4)

        # 无新数据：游标不动、计数不变
        self.assertEqual(ring.pop_all(), [])
        self.assertEqual(ring._bad_slots, 3)

    def test_gateway_readers_keep_dispatching_after_bad_messages(self):
        bus = engine.Bus()
        gateway = engine.Gateway(bus, "stk")
        gateway.md = self._ring(slot_size=256, capacity=12)
        gateway.rpt = self._ring(slot_size=256)
        bar = {"t": "BAR", "code": "000905.SH", "ts": "202612071029",
               "o": 6000, "h": 6000, "l": 6000, "c": 6000, "v": 10}
        deal = {"t": "DEAL", "oid": "test-order", "deal_id": "test-fill", "qty": 100, "price": 6.0}
        bad = [[], "text", 42, None, {}, {"t": 42}, {"t": []}, {"t": None}, {"t": "  "}]
        for message in bad + [bar]:
            self.assertTrue(gateway.md.push(message))
        for message in [{"t": {}}, deal]:
            self.assertTrue(gateway.rpt.push(message))

        gateway.start()
        try:
            events = [bus.q.get(timeout=2), bus.q.get(timeout=2)]
            self.assertCountEqual(events, [("stk.md.bar", bar), ("stk.rpt.deal", deal)])
            self.assertTrue(bus.q.empty())
            self.assertTrue(all(reader.is_alive() for reader in gateway._readers.values()))
            for ring, bad_count in ((gateway.md, len(bad)), (gateway.rpt, 1)):
                stats = ring.stats()
                self.assertEqual(stats["bad_slots"], bad_count)
                self.assertEqual(stats["read"], stats["write"])
        finally:
            gateway._stop.set()
            for reader in gateway._readers.values():
                reader.join(timeout=2)

    def test_market_gateway_forwards_greeks(self):
        bus = engine.Bus()
        gateway = engine.Gateway(bus, "mkt")
        gateway.md = self._ring(slot_size=256)
        greeks = {"t": "GREEKS", "session": "tq-test", "code": "10000111.SHO",
                  "option_at": 1796610600.0, "underlying_at": 1796610599.0, "delta": -0.73}
        gateway.md.push(greeks)
        gateway.start()
        try:
            self.assertEqual(bus.market_q.get(timeout=2), ("mkt.md.greeks", greeks))
        finally:
            gateway.stop()

    def test_adapter_command_readers_skip_bad_messages_and_keep_queued_order(self):
        for adapter in (qmt_adapter_stk, qmt_adapter_opt):
            with self.subTest(adapter=adapter.__name__), patch.object(adapter, "g", adapter.G()):
                adapter._ensure_state()
                state = adapter.g
                state.cmd = self._ring(slot_size=256, capacity=8, protocol=adapter)
                self.assertTrue(state.cmd.push([]))
                self.assertTrue(state.cmd.push({"t": 42}))
                self.assertTrue(state.cmd.push({"t": "UNSUB", "codes": None}))
                self.assertTrue(state.cmd.push({"t": "UNSUB", "codes": [["ignored"]]}))
                self.assertTrue(state.cmd.push({"t": "SUB", "codes": "ignored"}))
                order = {"t": "ORDER", "oid": "test-order"}
                self.assertTrue(state.cmd.push(order))

                reader = threading.Thread(target=adapter._cmd_loop, daemon=True)
                reader.start()
                try:
                    self.assertEqual(state.order_q.get(timeout=2), order)
                    self.assertTrue(reader.is_alive())
                    self.assertTrue(state.order_q.empty())
                    self.assertTrue(state.query_q.empty())
                    stats = state.cmd.stats()
                    self.assertEqual(stats["bad_slots"], 2)
                    self.assertEqual(stats["read"], stats["write"])
                finally:
                    state.stop_flag.set()
                    reader.join(timeout=2)


class OptlistSplitTests(unittest.TestCase):
    """P1 OPTLIST 按 UTF-8 字节数拆包 + 引擎侧分片合并。"""

    def test_overlong_payload_splits_and_reassembles(self):
        rows = [{"code": "1000%04d.SH" % i, "strike": 6.0 + i / 1000,
                 "expiry": "20261223", "last": 0.123456789}
                for i in range(60)]
        reports = market_adapter.split_rows(
            {"t": "OPTLIST", "kind": "P", "month": "2612", "request_id": "req-1", "err": ""},
            "rows", rows, 1020)
        self.assertGreater(len(reports), 1)
        self.assertEqual([r["part"] for r in reports], list(range(len(reports))))
        self.assertEqual({r["total"] for r in reports}, {len(reports)})
        self.assertEqual({r["request_id"] for r in reports}, {"req-1"})
        for r in reports:
            self.assertLessEqual(
                len(json.dumps(r, ensure_ascii=False, separators=(",", ":")).encode("utf-8")),
                1020)

        state = engine.G()
        state.optlist_parts = {}
        merged = None
        with patch.object(engine, "g", state):
            for r in reports:
                merged = engine._assemble_optlist(r) or merged
        self.assertEqual(len(merged["rows"]), 60)
        self.assertEqual([r["code"] for r in merged["rows"]],
                         [r["code"] for r in rows])

class MarketCacheReplaceTests(unittest.TestCase):
    """P1 行情缓存：历史回补与实时同分钟数据按（代码, 分钟）可替换。"""

    def _state(self):
        state = engine.G()
        state.bar_ts = {}
        state.bars = {}
        state.day_rows = {}
        state.index_history_revision = 0
        state.cur_day = "20261207"
        return state

    def test_history_then_realtime_same_minute_replaces(self):
        code = engine.CFG["index_code"]
        hist = ("202612071030", 6100.0, 6110.0, 6090.0, 6105.0, 100.0)
        live = ("202612071030", 6100.0, 6120.0, 6090.0, 6115.0, 120.0)
        state = self._state()
        with patch.object(engine, "g", state):
            self.assertTrue(engine._store_bar(code, hist, replace=False))
            self.assertEqual(state.bars[code], [hist])
            # 历史回补同分钟去重，不覆盖
            self.assertFalse(engine._store_bar(code, hist, replace=False))
            # 实时 bar 同分钟替换：bars 与 day_rows 都用实时值
            self.assertTrue(engine._store_bar(code, live, replace=True))
            self.assertEqual(state.bars[code], [live])
            self.assertEqual(state.day_rows[code]["20261207"], [live])

class SignalIdempotencyTests(TimedEngineTestCase):
    """信号幂等与下单防重：同一 signal_id 在同一交易日不会产生第二笔订单。"""

    def _signal(self, **kw):
        base = {"action": "OPEN_LONG", "frac": 1.0, "reason": "测试",
                "ts": "202612071029", "day": "20261207"}
        base.update(kw)
        engine._signal(base)

    def test_duplicate_signal_and_inflight_intent_are_both_rejected(self):
        self.update_quotes(close=6200)
        self.assertEqual(engine.g.signal_seen, {})
        self._signal()
        self.assertEqual(len(self.messages("ORDER")), 1)
        # 同一决策时点重复投递，应被幂等拦截，不再下单
        self._signal()
        self.assertEqual(len(self.messages("ORDER")), 1)
        # 第一笔订单仍在途（SENT 非终态），同 signal_id 的重复 intent 也应被拒
        engine.on_intent({"action": "OPEN_LONG", "side": "BUY", "leg": "ETF",
                          "qty": 100, "contract": self.ETF, "px": 6.0,
                          "strike": 0.0, "expiry": "", "delta": 1.0,
                          "ref_px": 6.0, "equity": 1_000_000.0, "reason": "测试",
                          "trigger": "breakout", "signal_wall": self.now,
                          "signal_id": "OPEN_LONG||20261207|202612071029"})
        self.assertEqual(len(self.messages("ORDER")), 1)

class AuditLogTests(unittest.TestCase):
    def _make_engine_state(self):
        state = engine.G()
        state.cur_day = "20261207"
        state.audit_q = queue.Queue()
        return state

    def test_audit_writes_append_only_jsonl(self):
        import tempfile
        with tempfile.TemporaryDirectory() as scratch:
            path = str(Path(scratch) / "audit.jsonl")
            state = self._make_engine_state()
            with patch.object(engine, "g", state), \
                    patch.dict(engine.CFG, audit_file=path, audit_max_bytes=1024):
                engine._audit("signal", action="OPEN_LONG", signal_id="s1")
                engine._audit("signal_dup", signal_id="s1")
                state.audit_q.put(None)   # 退出哨兵，让同步调用能返回
                engine._audit_writer_loop()
            lines = Path(path).read_text(encoding="utf-8").strip().split("\n")
            self.assertEqual(len(lines), 2)
            first = json.loads(lines[0])
            self.assertEqual(first["evt"], "signal")
            self.assertEqual(first["signal_id"], "s1")
            self.assertEqual(first["strategy_id"], engine.CFG["strategy_id"])
            self.assertEqual(first["day"], "20261207")
            self.assertIn("ts", first)

class OrderRemarkLengthTests(unittest.TestCase):
    """券商报单备注长度限制：oid 必须 ≤ 24 字节（GBK），超限拒单。"""

    def test_overlong_oid_is_rejected_before_passorder(self):
        oid = "I" + "中" * 20   # 中文字符 GBK 2 字节，超限
        self.assertGreater(len(oid.encode("gbk")), 24)
        with patch.object(qmt_adapter_opt, "g", SimpleNamespace(account="mock")), \
                patch.object(qmt_adapter_opt, "_push_rpt") as rpt, \
                patch.object(qmt_adapter_opt, "passorder", create=True) as submit, \
                patch.object(qmt_adapter_opt.time, "time", return_value=100), \
                patch.dict(qmt_adapter_opt.CFG, log=False):
            qmt_adapter_opt._submit(None, {"oid": oid, "kind": "OPT",
                                           "code": "10000001.SH", "qty": 1,
                                           "price": 0.1, "expires_at": 130,
                                           "action": "OPEN_SHORT"})
        submit.assert_not_called()
        self.assertTrue(rpt.call_args.args[0]["not_sent"])


class AlertDispatcherTests(unittest.TestCase):
    """P1 告警通道：邮件发送 + 结果/异常记录 + 冷却限流 + AI 占位。"""

    def _dispatcher(self, **overrides):
        cfg = {
            "smtp_host": "smtp.example.com",
            "smtp_port": "465",
            "smtp_ssl": "1",
            "smtp_starttls": "0",
            "smtp_user": "u",
            "smtp_password": "p",
            "smtp_from": "alerts@example.com",
            "smtp_to": "a@example.com,b@example.com",
            "alert_file": "",
            "alert_max_bytes": 32 * 1024 * 1024,
            "cooldown_sec": "300",
            "strategy_id": "test-strategy",
        }
        cfg.update(overrides)
        return alerts.AlertDispatcher(cfg)

    def _records(self, path):
        return [json.loads(line) for line in
                Path(path).read_text(encoding="utf-8").strip().split("\n")]

    def test_cooldown_skips_repeat_and_still_records(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = str(Path(scratch) / "alert.jsonl")
            d = self._dispatcher(alert_file=path, cooldown_sec="300")
            with patch.object(d, "_send_mail", return_value=(True, None)):
                d._process(d.emit("WARNING", "gateway_offline", "心跳超时"))
                d._process(d.emit("WARNING", "gateway_offline", "心跳超时"))
            recs = self._records(path)
            self.assertEqual(len(recs), 2)
            self.assertTrue(recs[0]["delivery"]["ok"])
            self.assertEqual(recs[1]["delivery"]["skipped"], "cooldown")
            self.assertFalse(recs[1]["delivery"]["ok"])

    def test_process_catches_mail_exception(self):
        with tempfile.TemporaryDirectory() as scratch:
            path = str(Path(scratch) / "alert.jsonl")
            d = self._dispatcher(alert_file=path, cooldown_sec="0")
            with patch.object(d, "_send_mail", side_effect=RuntimeError("boom")):
                d._process(d.emit("CRITICAL", "state_save_failed", "保存失败"))
            recs = self._records(path)
            self.assertFalse(recs[0]["delivery"]["ok"])
            self.assertIn("通道异常", recs[0]["delivery"]["error"])

class ConfigValidationTests(unittest.TestCase):
    """P2-8：启动时配置一致性校验，致命配置错误 fail-fast 拒启动。"""

    def test_invalid_time_order_rejected(self):
        with patch.dict(engine.CFG, decision_times=("1500",), flat_time="1455",
                        verbose=False):
            with self.assertRaises(ValueError):
                engine._validate_cfg()

class PruneDataTests(unittest.TestCase):
    """P2-9：换日清理旧交易日数据，防长期运行内存只增不减。"""

    def _state(self):
        state = engine.G()
        state.bars = {}
        state.bar_ts = {}
        state.day_rows = {}
        state.daily = {}
        state.signal_seen = {}
        state.orders = {}
        state.recovery_order_ids = set()
        state.ledger = {"strategy_id": "default", "positions": {}, "journal": []}
        return state

    def test_prune_removes_stale_intraday_and_keeps_recent(self):
        state = self._state()
        today, old_day, recent_day = "20261209", "20261001", "20261208"
        old_ts, recent_ts = old_day + "1000", recent_day + "1000"
        state.bars["000905.SH"] = [(old_ts, 1, 1, 1, 1, 1),
                                   (recent_ts, 2, 2, 2, 2, 2)]
        state.bar_ts["000905.SH"] = {old_ts, recent_ts}
        state.day_rows["000905.SH"] = {old_day: [(old_ts, 1, 1, 1, 1, 1)],
                                       recent_day: [(recent_ts, 2, 2, 2, 2, 2)]}
        state.daily["000905.SH"] = {old_day: (1.0, 1.0), recent_day: (2.0, 2.0)}
        with patch.object(engine, "g", state), \
                patch.dict(engine.CFG, bar_keep_days=60, order_keep_days=7):
            engine._prune_intraday_data(today)
        self.assertEqual(state.bars["000905.SH"],
                         [(recent_ts, 2, 2, 2, 2, 2)])
        self.assertEqual(state.bar_ts["000905.SH"], {recent_ts})
        self.assertNotIn(old_day, state.day_rows["000905.SH"])
        self.assertIn(recent_day, state.day_rows["000905.SH"])
        self.assertIn(old_day, state.daily["000905.SH"])
        self.assertIn(recent_day, state.daily["000905.SH"])

class DiskWatermarkTests(unittest.TestCase):
    """P2-9：磁盘剩余空间水位告警，不自动删文件。"""

    def test_low_space_alerts(self):
        state = engine.G()
        state._last_disk_check = 0.0
        state.alert_dispatcher = Mock()
        with patch.object(engine, "g", state), \
                patch.dict(engine.CFG, disk_check_sec=300, disk_warn_free_mb=200,
                           state_file="C:/tmp/state.json", verbose=False), \
                patch.object(engine.shutil, "disk_usage",
                             return_value=SimpleNamespace(free=100 * 1024 * 1024)):
            engine._check_disk_watermark(1000.0)
        state.alert_dispatcher.emit.assert_called_once()
        self.assertEqual(state.alert_dispatcher.emit.call_args.args[1],
                         "disk_low_space")

class ReconcileReportTests(unittest.TestCase):
    """P2-7：三方对账闭环——方向无法确认告警 + diff 汇总告警。"""

    def _state(self):
        state = engine.G()
        state.opt_unconfirmed = []
        state.ledger = {"strategy_id": "default", "positions": {}, "journal": []}
        state.pos = {"etf_qty": 0, "contract": "", "qty": 0,
                     "hedge_contract": "", "hedge_qty": 0}
        state.alert_dispatcher = Mock()
        return state

    def test_warn_unconfirmed_alerts_when_ledger_has_contract(self):
        state = self._state()
        state.opt_unconfirmed = [{"code": "10000001.SH", "volume": 2}]
        state.ledger["positions"]["10000001.SH"] = {"qty": 2, "leg": "OPT"}
        with patch.object(engine, "g", state), \
                patch.object(engine, "_audit") as audit:
            engine._warn_unconfirmed()
        state.alert_dispatcher.emit.assert_called_once()
        audit.assert_called_once()


class HeartbeatTests(EngineTestCase):
    """控制台周期心跳：空闲 tick 也输出一行关键指标，节流与开关可配置。"""

    def _hb(self, mock_log):
        return [c for c in mock_log.call_args_list
                if c.args and "[心跳]" in str(c.args[0])]

    def test_throttles_within_interval_and_prints_again_after(self):
        with patch.object(engine, "log") as mock_log, \
                patch.dict(engine.CFG, heartbeat_interval=30.0):
            for _ in range(3):
                engine.on_tick(None)
            self.assertEqual(len(self._hb(mock_log)), 1)
            self.g._last_heartbeat -= 31.0
            engine.on_tick(None)
            self.assertEqual(len(self._hb(mock_log)), 2)

    def test_disabled_by_flag_or_zero_interval(self):
        for settings in ({"heartbeat_enabled": False}, {"heartbeat_interval": 0}):
            with self.subTest(settings=settings):
                with patch.object(engine, "log") as mock_log, patch.dict(engine.CFG, **settings):
                    engine.on_tick(None)
                self.assertEqual(len(self._hb(mock_log)), 0)


class HistDownloadDayTests(EngineTestCase):
    """历史行情每日下载一次：当日已下载则重启/重订阅不再重复下载。"""

    def test_needed_only_when_cached_day_differs(self):
        for stored, expected in (("", True), ("20261207", False), ("20261206", True)):
            with self.subTest(stored=stored):
                self.g.hist_download_day = stored
                self.assertEqual(engine._hist_download_needed(), expected)

    def test_save_does_not_mark_incomplete_history_complete(self):
        with tempfile.TemporaryDirectory() as scratch:
            hist = Path(scratch) / "hist.json"
            self.g.hist_download_day = ""
            self.g.cur_day = "20261207"
            with patch.dict(engine.CFG, persist=True, history_file=str(hist)):
                self.assertTrue(engine.save_history(force=True))
            self.assertEqual(self.g.hist_download_day, "")
            self.assertEqual(json.loads(hist.read_text(encoding="utf-8"))["source"], "tqsdk")

    def test_hist_download_day_survives_history_roundtrip(self):
        with tempfile.TemporaryDirectory() as scratch:
            hist = Path(scratch) / "hist.json"
            self.g.hist_download_day = "20261207"
            self.g.cur_day = "20261207"
            # 提供 >= min_hist_days(14) 个有效历史日（每日 >=10 根分钟 bar），
            # 满足 load_history 的完整性校验，验证完整历史缓存 roundtrip。
            days = ["202611%02d" % d for d in range(20, 31)] + \
                   ["202612%02d" % d for d in range(1, 7)]
            idx_bars = []
            for day in days:
                for m in range(10, 20):
                    idx_bars.append(("%s%02d00" % (day, m), 6.0, 6.1, 5.9, 6.05, 100.0))
            daily = {(datetime.date(2026, 12, 7) - datetime.timedelta(days=offset)).strftime("%Y%m%d"):
                     (6.0, 6.1) for offset in range(1, 26)}
            self.g.bars = {code: idx_bars for code in ("000905.SH", "510500.SH")}
            self.g.daily = {code: daily for code in self.g.bars}
            with patch.dict(engine.CFG, persist=True, history_file=str(hist)):
                self.assertTrue(engine.save_history(force=True))
                self.g.hist_download_day = ""
                self.g.bars = {}
                self.g.daily = {}
                self.assertTrue(engine.load_history())
                self.assertEqual(self.g.hist_download_day, "20261207")
                self.assertEqual(self.g.bars["000905.SH"][0][4], 6.05)
                # 完整性校验通过后，指数历史日被完整恢复。
                self.assertEqual(len(self.g.day_rows["000905.SH"]), len(days))

class HistoryCacheTests(unittest.TestCase):
    """历史行情缓存：load_history 从 bars 重建 day_rows/bar_ts，去重键随缓存落盘。"""

    def _g(self):
        g = engine.G()
        g.bars = {"000905.SH": [
            ("202612081000", 6.0, 6.1, 5.9, 6.05, 100.0),
            ("202612081001", 6.05, 6.2, 6.0, 6.1, 150.0)]}
        g.daily = {"000905.SH": {"20261207": (6.0, 6.1)}}
        g.cur_day = "20261208"
        g.hist_download_day = ""
        g.state_foreign = False
        g.index_history_revision = 0
        return g

    def test_roundtrip_rebuilds_day_rows_and_bar_ts(self):
        with tempfile.TemporaryDirectory() as scratch:
            hist = Path(scratch) / "hist.json"
            g = self._g()
            with patch.object(engine, "g", g), \
                    patch.dict(engine.CFG, persist=True, history_file=str(hist)):
                self.assertTrue(engine.save_history(force=True))
            g2 = engine.G()
            with patch.object(engine, "g", g2), \
                    patch.dict(engine.CFG, persist=True, history_file=str(hist)):
                self.assertTrue(engine.load_history())
            self.assertEqual(g2.hist_download_day, "")
            self.assertEqual(len(g2.bars["000905.SH"]), 2)
            self.assertEqual(g2.bar_ts["000905.SH"], {"202612081000", "202612081001"})
            self.assertEqual(len(g2.day_rows["000905.SH"]["20261208"]), 2)
            self.assertEqual(g2.daily["000905.SH"]["20261207"], (6.0, 6.1))
            self.assertGreater(g2.index_history_revision, 0)

    def test_load_returns_false_when_missing_or_corrupt(self):
        with tempfile.TemporaryDirectory() as scratch:
            missing = Path(scratch) / "nope.json"
            corrupt = Path(scratch) / "corrupt.json"
            corrupt.write_text("{not valid json", encoding="utf-8")
            for path in (missing, corrupt):
                with self.subTest(path=path.name):
                    with patch.object(engine, "g", engine.G()), \
                            patch.dict(engine.CFG, persist=True, history_file=str(path)):
                        self.assertFalse(engine.load_history())

    def test_partial_cache_still_needs_backfill(self):
        with tempfile.TemporaryDirectory() as scratch:
            hist = Path(scratch) / "hist.json"
            g = self._g()
            with patch.object(engine, "g", g), \
                    patch.dict(engine.CFG, persist=True, history_file=str(hist)):
                engine.save_history(force=True)
            g2 = engine.G()
            with patch.object(engine, "g", g2), \
                    patch.dict(engine.CFG, persist=True, history_file=str(hist)):
                engine.load_history()
            with patch.object(engine, "_market_day", return_value="20261208"), \
                    patch.object(engine, "g", g2):
                self.assertTrue(engine._hist_download_needed())


class _TqFrame:
    def __init__(self, rows):
        self.rows = rows
        self.columns = tuple(vars(rows[0])) if rows else ()

    def itertuples(self, *, index):
        return iter(self.rows)

    def tail(self, count):
        return _TqFrame(self.rows[-count:])


class _MarketRing:
    def __init__(self, slot_size):
        self.slot_size = slot_size
        self.messages = []

    def push(self, msg, timeout=0, reserve=0):
        self.messages.append(json.loads(json.dumps(msg)))
        return True

    def pop_all(self, limit=None):
        messages = self.messages[:limit]
        del self.messages[:limit]
        return messages


class SQLiteMarketTests(TimedEngineTestCase):
    def test_decision_waits_for_open_and_all_elapsed_minutes(self):
        self.g.sqlite_market = True
        code = engine.CFG["index_code"]
        day = self.g.cur_day

        def bar(stamp):
            return market_store.Bar(code, 60, stamp, (100, 102, 99, 101, 1), 2)

        engine._apply_market_history([bar("202612041500")])
        self.g.sigma_map = {"1029": 0.01, "1301": 0.02}
        with patch.object(engine, "_refresh_index_history"), patch.object(self.g.bus, "dispatch"):
            def ready(hhmm):
                engine._on_index_bar((day + hhmm, *bar(day + hhmm).values))
                return self.g.ctx["features_ready"]

            engine._apply_market_history([bar(day + t) for t in ("1027", "1028", "1029")])
            self.assertFalse(ready("1029"))
            engine._apply_market_history([bar(day + t) for t in market_store.MINUTE_ENDS
                                          if t not in ("0931", "1015", "1130")])
            self.assertFalse(ready("1029"))
            engine._apply_market_history([bar(day + "0931")])
            self.assertFalse(ready("1029"))
            engine._apply_market_history([bar(day + "1015")])
            self.assertTrue(ready("1029"))
            self.assertFalse(ready("1301"))
            engine._apply_market_history([bar(day + "1130")])
            self.assertTrue(ready("1301"))

    def test_identical_refresh_prevents_late_price_on_reopen(self):
        store = market_store.Store(str(self.open_store()) + ".sqlite3")
        code = engine.CFG["index_code"]
        db = store.connect()
        try:
            for received, close in ((1, 10), (3, 10), (2, 11)):
                store.write(db, [market_store.Bar(code, 60, "202612071029",
                                                    (10, 12, 9, close, 1), 2, received)])
        finally:
            db.close()
        db = store.connect()
        self.addCleanup(db.close)
        saved, = store.load(db, [code])[0]
        self.assertEqual((saved.received, saved.values[3]), (3, 10))

    def test_rolling_window_limit_checked_before_start_and_preflight(self):
        with patch.dict(engine.CFG, lookback_days=40, min_hist_days=40):
            engine._validate_cfg()
            self.assertEqual(market_store.retention_limits(engine.CFG)[60], 40)
        for key in ("lookback_days", "min_hist_days"):
            for value in (41, 60):
                with self.subTest(key=key, value=value), patch.dict(engine.CFG, {key: value}):
                    with self.assertRaisesRegex(ValueError, key):
                        engine._validate_cfg()
                    api = Mock()
                    with self.assertRaisesRegex(ValueError, key):
                        market_adapter.check_market(api, "000905.SH", self.ETF, settings=engine.CFG)
                    self.assertFalse(api.mock_calls)

    def open_store(self):
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        legacy = scratch / "history.json"
        self.enterContext(patch.dict(engine.CFG, persist=True, history_file=str(legacy),
                                     state_file=str(scratch / "state.json")))
        self.g.sqlite_market = True
        return legacy

    def test_forming_updates_stay_out_of_signals_and_final_row_wins(self):
        self.open_store()
        engine._open_market_store()
        writer = self.g.market_writer
        self.addCleanup(writer.close)
        self.g.cur_day = "20261207"
        stamp = self.g.cur_day + "1030"
        update = {"code": engine.CFG["index_code"], "period": 60,
                  "row": [stamp, 6, 6.2, 5.9, 6, 0], "received": self.now}
        with patch.object(engine, "_on_index_bar") as decide:
            engine._on_forming_bar(update)
            update["row"][-2] = 6.1
            engine._on_forming_bar(update)
            engine._on_forming_bar(update)
            self.assertTrue(writer.submit("history", ("forming", (), ())))
            self.assertEqual(writer.results.get(timeout=3)[1], "forming")
            self.assertEqual(self.g.last_px, {})
            self.assertFalse(self.g.bars)
            decide.assert_not_called()
            db = writer.store.connect()
            try:
                self.assertEqual(db.execute("SELECT status, close FROM candles").fetchall(),
                                 [("forming", 6.1)])
                engine._on_historical_bar(update)
                update["row"][-2] = 6.15
                engine._on_forming_bar(update)
                self.assertTrue(writer.submit("history", ("final", (), ())))
                self.assertEqual(writer.results.get(timeout=3)[1], "final")
                self.assertEqual(db.execute("SELECT status, close FROM candles").fetchall(),
                                 [("final", 6.1)])
                self.assertEqual(self.g.bars[update["code"]][0][4], 6.1)
                decide.assert_not_called()
            finally:
                db.close()

    def test_legacy_cache_imports_once_and_does_not_replay_dates(self):
        legacy = self.open_store()
        code = engine.CFG["index_code"]
        legacy.write_text(json.dumps({"v": 2, "source": "tqsdk", "day": "20261204",
                                      "bars": {code: [["202612041029", 8, 8, 8, 8, 0],
                                                      ["202612041500", 8, 8, 8, 8, 100]]},
                                      "daily": {code: {"20261204": [7, 8]}}}), encoding="utf-8")
        engine._open_market_store()
        first = self.g.market_writer
        self.assertTrue(first.close())
        self.assertEqual(self.g.bar_ts[code], {"202612041029"})
        self.assertEqual(self.g.daily[code], {"20261204": (7., 8.)})
        db = first.store.connect()
        try:
            self.assertEqual(db.execute("SELECT status FROM candles WHERE period=60 AND end_time='202612041500'")
                             .fetchone(), ("forming",))
        finally:
            db.close()
        legacy.write_text("changed after import", encoding="utf-8")
        engine._open_market_store()
        self.addCleanup(self.g.market_writer.close)
        self.assertEqual(self.g.bar_ts[code], {"202612041029"})
        self.assertFalse(self.g.last_px)

    def test_prune_keeps_active_window_and_blocks_late_rows(self):
        legacy = self.open_store()
        store = market_store.Store(str(legacy) + ".sqlite3")
        db = store.connect()
        self.addCleanup(db.close)
        first = datetime.date(2025, 11, 3)
        days = [(first + datetime.timedelta(days=i)).strftime("%Y%m%d") for i in range(405)
                if (first + datetime.timedelta(days=i)).weekday() < 5]
        minute_days = days[-17:]
        codes = (engine.CFG["index_code"], self.ETF)
        rows = [market_store.Bar(code, 60, day + minute, (5, 6, 4, 5, 100), 2)
                for code in codes for day in minute_days for minute in market_store.MINUTE_ENDS]
        rows.extend(market_store.Bar(code, 86400, day + "1500", (5, 6, 4, 5, 100), 2)
                    for code in codes for day in days)
        store.write(db, rows, days)
        today = days[-1]
        self.g.cur_day = today
        self.g.market_calendar.update(days)
        engine._apply_market_history(store.load(db, codes)[0])
        decision_bar = self.g.day_rows[codes[0]][today][58]
        with patch.object(self.g.bus, "dispatch"):
            engine._on_index_bar(decision_bar)
        self.assertTrue(self.g.ctx["features_ready"])
        before = dict(self.g.ctx)
        floors = {(code, period): market_store.retention_floor(days[:-1], days[:-1], limit)
                  for code in codes for period, limit in ((60, 14), (86400, 250))}
        self.assertGreater(store.prune(db, today, floors), 1000)
        self.g.market_floors.update(floors)
        engine._trim_market_memory()
        with patch.object(self.g.bus, "dispatch"):
            engine._on_index_bar(decision_bar)
        self.assertEqual(self.g.ctx, before)
        self.assertIsNone(store.prune(db, today, floors))
        store.write(db, rows)
        self.assertEqual(db.execute("SELECT period, count(*) FROM bars GROUP BY period ORDER BY period").fetchall(),
                         [(60, 2 * 15 * 240), (86400, 2 * 251)])
        self.assertEqual(db.execute("SELECT count(*) FROM coverage").fetchone()[0], 2 * (15 + 251))
        self.assertTrue(store.reclaim(db))

    def test_incomplete_recent_day_retains_earlier_sample_and_late_cutover_runs(self):
        dates = ["20260212", "20260213", "20260224", "20260225"]
        self.assertEqual(market_store.retention_floor(dates, [dates[0], dates[1], dates[3]], 3), dates[0])
        after = datetime.datetime(2026, 2, 25, 15, 31, tzinfo=engine.MARKET_TZ)
        self.assertEqual(market_store.cleanup_day(after, dates, ""), dates[-1])
        self.assertEqual(market_store.cleanup_day(after.replace(hour=14), dates, ""), "")
        missed = datetime.datetime(2026, 2, 26, 8, 59, tzinfo=engine.MARKET_TZ)
        self.assertEqual(market_store.cleanup_day(missed, dates, ""), dates[-1])

    def test_complete_cache_only_requests_one_gap_after_holiday(self):
        dates = ["20260212", "20260213", "20260224", "20260225"]
        now = datetime.datetime(2026, 2, 25, 8, 59, tzinfo=engine.MARKET_TZ)
        codes = engine.CFG["index_code"], self.ETF
        minutes = {code: {day: [(day + end,) for end in market_store.MINUTE_ENDS] for day in dates[:-1]}
                   for code in codes}
        daily = {code: dict.fromkeys(dates[:-1]) for code in codes}
        self.assertEqual(market_store.history_ranges(now, codes, {60: 3, 86400: 3}, dates, minutes, daily), [])
        missing, = [row for row in minutes[self.ETF][dates[-2]] if row[0].endswith("1130")]
        minutes[self.ETF][dates[-2]].remove(missing)
        self.assertEqual(market_store.history_ranges(now, codes, {60: 3, 86400: 3}, dates, minutes, daily),
                         [[self.ETF, 60, missing[0], missing[0], 482]])

    def test_read_lock_defers_reclaim_without_losing_new_bars(self):
        legacy = self.open_store()
        store = market_store.Store(str(legacy) + ".sqlite3")
        db = store.connect()
        self.addCleanup(db.close)
        code = self.ETF
        store.write(db, [market_store.Bar(code, 60, "202612040931", (5, 6, 4, 5, 100), 2)])
        self.assertTrue(store.reclaim(db))
        reader = sqlite3.connect(store.path)
        self.addCleanup(reader.close)
        reader.execute("BEGIN")
        self.assertEqual(reader.execute("SELECT count(*) FROM bars").fetchone()[0], 1)
        store.write(db, [market_store.Bar(code, 60, "202612070931", (5, 6, 4, 5, 100), 2)])
        self.assertEqual(store.prune(db, "20261207", {(code, 60): "20261207"}), 1)
        self.assertFalse(store.reclaim(db))
        self.assertEqual(db.execute("SELECT end_time FROM bars").fetchall(), [("202612070931",)])
        reader.rollback()
        self.assertTrue(store.reclaim(db))

    def test_vwap_rebuild_excludes_future_rows_and_accounts_for_late_insert(self):
        self.g.sqlite_market = True
        code = engine.CFG["index_code"]
        day = "20261207"
        for minute, px, qty in (("0931", 1, 100), ("0933", 4, 100), ("0934", 10, 200)):
            engine._store_bar(code, (day + minute, px, px, px, px, qty), True)
        rows = self.g.day_rows[code][day]
        self.assertEqual(engine._advance_vwap(rows, 2, day)[0], engine._cum_vwap(rows[:2]))
        engine._store_bar(code, (day + "0932", 3, 3, 3, 3, 200), False)
        self.assertIsNone(self.g.vwap_progress)
        rows = self.g.day_rows[code][day]
        self.assertEqual(engine._advance_vwap(rows, 3, day)[0], engine._cum_vwap(rows[:3]))
        self.assertEqual(engine._advance_vwap(rows, 4, day)[0], engine._cum_vwap(rows))


class MarketPipelineTests(TimedEngineTestCase):
    INDEX = "000905.SH"
    CONTRACT = "10000111.SHO"

    def setUp(self):
        super().setUp()
        self.stk, self.opt, self.market = Mock(), Mock(), Mock()
        self.market.stalled_readers.return_value = []
        self.rings = {kind: _MarketRing(4096 if kind == "md" else 1024)
                      for kind in ("cmd", "md", "rpt")}
        self.market.send.side_effect = self.rings["cmd"].push
        self.g.gw = engine.Router({"stk": self.stk, "opt": self.opt}, self.market)
        self.g.market_required = True
        self.g.market_expected = "tq-test"
        self.api = Mock()
        self.api.create_task.side_effect = self.run_fake_task
        self.api.is_serial_ready.return_value = True
        self.frames = {}
        for symbol, price in (("SSE.000905", 6000.0), ("SSE.510500", 6.0)):
            days = [datetime.date(2026, 12, 7) - datetime.timedelta(days=i)
                    for i in range(25, 0, -1)]
            self.frames[symbol, 60] = _TqFrame([self.row(day, 10, minute, price)
                                                for day in days for minute in range(19, 29)])
            self.frames[symbol, 86400] = _TqFrame([self.row(day, 0, 0, price) for day in days])
        self.api.get_kline_serial.side_effect = lambda symbol, duration, count: self.frames[symbol, duration]
        self.feed = market_adapter.MarketAdapter(self.api, self.rings, self.INDEX, self.ETF, "tq-test")
        self.feed._status()
        self.dispatch("rpt")

    @staticmethod
    def row(day, hour, minute, value):
        stamp = datetime.datetime.combine(day, datetime.time(hour, minute), engine.MARKET_TZ)
        return SimpleNamespace(datetime=int(stamp.timestamp()) * 10**9, open=value, high=value,
                               low=value, close=value, volume=100)

    def dispatch(self, kind, messages=None):
        for msg in self.rings[kind].pop_all() if messages is None else messages:
            self.g.bus.dispatch("mkt." + kind + "." + msg["t"].lower(), msg)

    @staticmethod
    def run_fake_task(task):
        try:
            task.send(None)
        except StopIteration:
            return Mock(done=lambda: True)
        task.close()
        raise AssertionError("fake SDK task did not complete synchronously")

    def consume_market_commands(self):
        async def wait_fake_sdk_call(awaitable, timeout):
            return await awaitable

        with patch.object(market_adapter.asyncio, "wait_for", wait_fake_sdk_call):
            self.feed._commands()

    def backfill(self, drop_first=False):
        self.consume_market_commands()
        self.feed._history(self.now)
        msgs = self.rings["md"].pop_all()
        self.assertEqual(msgs[-1]["t"], "HIST_DONE")
        self.dispatch("md", msgs[1:] if drop_first else msgs)

    def trigger(self, price, *, etf_ready=True):
        day = datetime.date(2026, 12, 7)
        self.frames["SSE.000905", 60].rows.extend([
            self.row(day, 10, 27, 6000.0), self.row(day, 10, 28, price), self.row(day, 10, 29, price)])
        if etf_ready:
            self.frames["SSE.510500", 60].rows.extend(
                [self.row(day, 10, 28, 6.0), self.row(day, 10, 29, 6.0)])
        self.feed._live(self.now)
        self.dispatch("md")

    def submitted(self, profile):
        return [call.args[0] for call in profile.send.call_args_list if call.args[0]["t"] == "ORDER"]

    def test_pressure_backoff_is_bounded_and_preserves_priority(self):
        md = self.rings["md"]
        with patch.object(market_adapter.time, "monotonic", return_value=10.0) as clock, \
                patch.object(md, "push", return_value=False) as send:
            for i, delay in enumerate((5, 10, 20, 40, 80, 100, 100), 1):
                self.assertFalse(self.feed._try_publish(md, {"t": "QUOTE"}, reserve=16))
                clock.return_value += (delay - 1) / 1000
                self.assertFalse(self.feed._try_publish(md, {"t": "QUOTE"}, reserve=16))
                self.assertEqual(send.call_count, i)
                clock.return_value += 0.002
            send.return_value = True
            self.assertTrue(self.feed._try_publish(md, {"t": "QUOTE"}, reserve=16))
            self.assertFalse(self.feed.write_retry)
            send.return_value = False
            self.assertFalse(self.feed._try_publish(md, {"t": "QUOTE"}, reserve=16))
            send.return_value = True
            self.assertTrue(self.feed._try_publish(md, {"t": "BAR"}))
            self.feed._status()
            self.assertEqual(self.rings["rpt"].messages[-1]["t"], "MARKET_READY")
            self.assertFalse(self.feed._try_publish(md, {"t": "QUOTE"}, reserve=16))
            clock.return_value += 0.006
            self.assertTrue(self.feed._try_publish(md, {"t": "QUOTE"}, reserve=16))

    def test_market_quote_and_replies_retry_without_marking_sent(self):
        quote = SimpleNamespace(datetime="2026-12-07 10:29:05", last_price=0.12, volume_multiple=12345)
        self.feed.replies.append({"t": "OPTLIST"})
        with patch.object(market_adapter.time, "monotonic", return_value=10.0) as clock:
            with patch.object(self.rings["md"], "push", return_value=False), \
                    patch.object(self.rings["rpt"], "push", return_value=False):
                self.feed._publish_quote(self.CONTRACT, quote, self.now)
                self.feed._flush_replies()
            self.assertNotIn(self.CONTRACT, self.feed.last_quotes)
            quote.last_price = 0.14
            self.feed._publish_quote(self.CONTRACT, quote, self.now)
            self.feed._flush_replies()
            self.assertFalse(self.rings["md"].messages)
            self.assertTrue(self.feed.replies)
            clock.return_value += 0.006
            self.feed._publish_quote(self.CONTRACT, quote, self.now)
            self.feed._flush_replies()
            self.assertFalse(self.feed.replies)
            self.assertEqual(self.rings["rpt"].messages, [{"t": "OPTLIST"}])
            self.assertEqual([m["price"] for m in self.rings["md"].messages], [0.14])

    def test_full_market_ring_retains_history_in_front_of_completion_marker(self):
        self.consume_market_commands()
        with patch.object(self.rings["md"], "push", return_value=False):
            self.feed._history(self.now)
        pending = list(self.feed.history_packets)
        self.assertEqual(pending[0]["t"], "HIST")
        self.assertEqual(pending[-1]["t"], "HIST_DONE")
        self.assertFalse(self.rings["md"].messages)
        with patch.object(market_adapter.time, "monotonic", return_value=market_adapter.time.monotonic() + 1):
            for _ in range((len(pending) + 31) // 32):
                self.feed._history(self.now)
        self.assertIsNone(self.feed.history)
        self.assertEqual(self.rings["md"].messages, [json.loads(json.dumps(m)) for m in pending])
        self.dispatch("md")
        self.assertEqual(self.g.hist_download_day, self.g.cur_day)

    def test_lunch_tail_is_applied_before_next_live_decision_and_close_is_history(self):
        self.consume_market_commands()
        self.g.sqlite_market = True
        self.g.market_history = None
        day = datetime.date(2026, 12, 7)
        frame = self.frames["SSE.000905", 60]
        frame.rows = [self.row(day, 11, minute, 6.0) for minute in (28, 29)]
        wall = datetime.datetime.combine(day, datetime.time(11, 30, 20), engine.MARKET_TZ)
        self.now = wall.timestamp()
        with patch.object(engine, "_on_index_bar") as decide:
            self.feed._live(self.now)
            self.dispatch("md")
            self.assertNotIn("202612071130", self.g.bar_ts.get(self.INDEX, ()))
            decide.assert_not_called()
            frame.rows.extend([self.row(day, 13, minute, 6.1) for minute in (0, 1)])
            self.now = wall.replace(hour=13, minute=1).timestamp()
            self.feed._live(self.now)

            def check_tail(row):
                self.assertIn("202612071130", self.g.bar_ts[self.INDEX])
                self.assertEqual(row[0], "202612071301")

            decide.side_effect = check_tail
            self.dispatch("md")
            decide.assert_called_once()
            # 完成的 15:00 末根在下次开盘作为历史进入引擎。
            decide.reset_mock(side_effect=True)
            frame.rows[:] = [self.row(day, 14, 59, 6.2)]
            self.now = wall.replace(hour=15, minute=0).timestamp()
            self.feed._live(self.now)
            self.dispatch("md")
            self.assertNotIn("202612071500", self.g.bar_ts[self.INDEX])
            tomorrow = day + datetime.timedelta(days=1)
            frame.rows.append(self.row(tomorrow, 9, 30, 6.3))
            self.now = (wall.replace(hour=9, minute=30) + datetime.timedelta(days=1)).timestamp()
            self.feed._live(self.now)
            self.dispatch("md")
            self.assertIn("202612071500", self.g.bar_ts[self.INDEX])
            decide.assert_not_called()

    def test_range_history_reads_short_window_without_opening_history_connection(self):
        self.consume_market_commands()
        self.g.sqlite_market = True
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        writer = market_store.Writer(market_store.Store(scratch / "history.sqlite3"))
        self.g.market_writer = writer
        self.addCleanup(writer.close)
        self.addCleanup(self.feed.close)
        self.feed.history_factory = Mock(side_effect=AssertionError("short range must reuse the existing SDK"))
        self.feed.history = {"request_id": "only-hole", "ranges": [
            [self.ETF, 60, "202612061020", "202612061020", 482]]}
        self.g.market_history = {"id": "only-hole", "ranges": {
            (self.ETF, 60): ("202612061020", "202612061020")}, "streams": {}}
        self.feed._history(self.now)
        self.feed.history_future.result(timeout=3)
        self.feed._history(self.now)
        self.dispatch("md")
        self.assertNotIn(self.ETF, self.g.bar_ts)
        committed = writer.results.get(timeout=3)
        self.assertEqual(committed[0], "history")
        writer.results.put(committed)
        engine._poll_market_storage(self.now)
        self.assertEqual(self.g.bar_ts[self.ETF], {"202612061020"})
        self.assertIsNone(self.g.market_history)
        self.feed.history_factory.assert_not_called()
        db = writer.store.connect()
        try:
            self.assertEqual(db.execute("SELECT end_time, status FROM candles").fetchall(),
                             [("202612061020", "final")])
            self.assertEqual(db.execute("SELECT day, bars FROM coverage").fetchall(), [("20261206", 1)])
        finally:
            db.close()

    def test_close_tail_uses_static_history_without_replaying_signal(self):
        self.consume_market_commands()
        self.g.sqlite_market = True
        self.addCleanup(self.feed.close)
        day = datetime.date(2026, 12, 7)
        self.now = datetime.datetime.combine(day, datetime.time(15, 31), engine.MARKET_TZ).timestamp()
        self.frames["SSE.000905", 60].rows = [self.row(day, 14, 59, 6.0)]
        archive = Mock()
        archive.get_kline_data_series.return_value = _TqFrame([self.row(day, 14, 59, 6.2)])
        self.feed.history_factory = lambda: nullcontext(archive)
        spec = (self.INDEX, 60, "202612071500", "202612071500", 242)
        self.feed.history = {"request_id": "close", "ranges": [spec]}
        self.g.market_history = {"id": "close", "ranges": {spec[:2]: spec[2:4]}, "streams": {}}
        with patch.object(engine, "_on_index_bar") as decide:
            self.feed._history(self.now)
            self.feed.history_future.result(timeout=3)
            self.feed._history(self.now)
            self.dispatch("md")
            self.assertEqual(self.g.bars[self.INDEX][-1][4], 6.2)
            self.assertNotIn(self.INDEX, self.g.last_px)
            archive.get_kline_data_series.assert_called_once()
            self.assertEqual(archive.get_kline_data_series.call_args.args[2].strftime("%H:%M"), "14:59")
            decide.assert_not_called()

    def test_market_reader_delivers_forming_final_and_calendar_to_sqlite(self):
        self.g.sqlite_market = True
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        writer = market_store.Writer(market_store.Store(scratch / "routed.sqlite3"))
        self.g.market_writer = writer
        self.addCleanup(writer.close)
        gateway = engine.Gateway(self.g.bus, "mkt")
        gateway.md = ShmRingBadSlotTests._ring(self, slot_size=1024)
        gateway.rpt = ShmRingBadSlotTests._ring(self, slot_size=1024)
        gateway.rpt.heartbeat()
        self.g.gw.market = gateway
        self.g.market_history = {"id": "range", "ranges": {}, "streams": {}}
        label = self.g.cur_day + "1029"
        common = {"session": "tq-test", "code": self.INDEX, "period": 60, "received": self.now}
        messages = [dict(common, t="BAR_UPDATE", row=[label, 6, 7, 5, 6, 100]),
                    dict(common, t="BAR_HISTORY", row=[label, 6, 7, 5, 6.5, 110]),
                    {"t": "HIST_CAL", "session": "tq-test", "request_id": "range",
                     "part": 0, "total": 1, "days": [self.g.cur_day]},
                    {"t": "HIST_DONE", "session": "tq-test", "request_id": "range", "calendar_parts": 1}]
        for message in messages:
            self.assertTrue(gateway.md.push(message))
        gateway.start()
        self.addCleanup(gateway.stop)
        with patch.object(engine, "_on_index_bar") as decide:
            event, payload = self.g.bus.market_q.get(timeout=3)
            self.assertEqual(payload, messages[0])
            self.g.bus.dispatch(event, payload)
            self.assertTrue(writer.submit("history", ("forming", (), ())))
            self.assertEqual(writer.results.get(timeout=3)[1], "forming")
            db = sqlite3.connect(writer.store.path)
            self.addCleanup(db.close)
            self.assertEqual(db.execute("SELECT status, close FROM candles").fetchall(), [("forming", 6.0)])
            for message in messages[1:]:
                event, payload = self.g.bus.market_q.get(timeout=3)
                self.assertEqual(payload, message)
                self.g.bus.dispatch(event, payload)
            decide.assert_not_called()
        self.assertEqual(writer.results.get(timeout=3)[0], "history")
        self.assertEqual(db.execute("SELECT status, close FROM candles").fetchall(), [("final", 6.5)])
        self.assertEqual(db.execute("SELECT day FROM calendar").fetchall(), [(self.g.cur_day,)])

    def test_archive_retries_timeout_and_empty_then_reuses_valid_result(self):
        self.addCleanup(self.feed.close)
        self.feed.history_factory = Mock()
        day = datetime.date(2026, 12, 7)
        end = datetime.datetime.combine(day, datetime.time(15, 31), engine.MARKET_TZ).timestamp()
        label = "202612071500"
        sdk = Mock()
        sdk.get_kline_data_series.side_effect = [TimeoutError("private diagnostic"), _TqFrame([]),
                                                 _TqFrame([self.row(day, 14, 59, 6.2)])]
        def read():
            return self.feed._archive_tails(lambda: sdk, self.INDEX, 60, label, label, [], end)

        with patch.object(market_adapter.time, "monotonic") as clock, patch.object(market_adapter.sys, "stderr") as stderr:
            for when, calls in ((100, 1), (129, 1), (130, 2), (189, 2)):
                clock.return_value = when
                self.assertEqual(read(), [])
                self.assertEqual(sdk.get_kline_data_series.call_count, calls)
            clock.return_value = 190
            self.assertEqual(read()[0][4], 6.2)
            self.assertEqual(read()[0][4], 6.2)
            self.assertEqual(sdk.get_kline_data_series.call_count, 3)
            self.assertNotIn("private diagnostic", str(stderr.write.call_args_list))

    def test_archive_permission_disables_calls_and_keeps_live_fallback(self):
        self.feed.history_factory = Mock()
        day = datetime.date(2026, 12, 7)
        end = datetime.datetime.combine(day, datetime.time(15, 31), engine.MARKET_TZ).timestamp()
        sdk = Mock()
        sdk.get_kline_data_series.side_effect = Exception("get_kline_data_series 仅限专业版用户使用")
        with patch.object(market_adapter.sys, "stderr"):
            for _ in range(2):
                self.assertEqual(self.feed._archive_tails(lambda: sdk, self.INDEX, 60, "202612071500",
                                                          "202612071500", [], end), [])
        sdk.get_kline_data_series.assert_called_once()

    def test_archive_empty_results_back_off_and_retry_after_1535(self):
        self.feed.history_factory = Mock()
        sdk = Mock()
        sdk.get_kline_data_series.return_value = _TqFrame([])
        end = datetime.datetime(2026, 12, 7, 15, 31, tzinfo=engine.MARKET_TZ).timestamp()
        with patch.object(market_adapter.time, "monotonic") as clock, patch.object(market_adapter.sys, "stderr"):
            for when, calls in ((1, 1), (31, 2), (91, 3), (210, 3), (211, 4), (1000, 4)):
                clock.return_value = when
                self.assertEqual(self.feed._archive_tails(lambda: sdk, self.INDEX, 60, "202612071500",
                                                          "202612071500", [], end), [])
                self.assertEqual(sdk.get_kline_data_series.call_count, calls)
            self.feed._archive_tails(lambda: sdk, self.INDEX, 60, "202612071500",
                                     "202612071500", [], end + 900)
            self.assertEqual(sdk.get_kline_data_series.call_count, 5)

    def test_loop_recovers_from_timeout_and_fatal_reply_preserves_request(self):
        self.consume_market_commands()
        stopped = threading.Event()
        self.addCleanup(self.feed.close)
        self.rings["rpt"].heartbeat = Mock()
        self.api.wait_update.side_effect = [TimeoutError("private diagnostic"), None, ConnectionError(),
                                           ConnectionError(), ConnectionError()]
        chain = Mock()
        chain.done.return_value = False
        self.feed.chain_tasks["chain"] = chain
        self.feed.chain_requests["chain"] = {"kind": "P", "month": "2612"}
        with patch.object(stopped, "wait"), patch.object(self.feed, "_history"), patch.object(self.feed, "_live"):
            self.feed.history = {"request_id": "history"}
            with self.assertRaisesRegex(market_adapter.MarketDataError, "wait_update/ConnectionError"):
                self.feed.run(stopped)
        messages = self.rings["rpt"].pop_all()
        states = [m["state"] for m in messages if m["t"] == "MARKET_HEALTH"]
        self.assertEqual(states, ["degraded", "recovered", "degraded", "degraded", "fatal"])
        report, = [m for m in messages if m["t"] == "OPTLIST"]
        self.assertEqual((report["request_id"], report["kind"], report["month"]), ("chain", "P", "2612"))
        self.assertNotIn("private diagnostic", str(messages))
        self.assertTrue(self.rings["md"].pop_all()[0]["aborted"])
        chain.cancel.assert_called_once()

    def test_unsubscribe_preserves_needed_options_and_ignores_late_delta(self):
        self.consume_market_commands()
        codes = ["10000111.SHO", "10000112.SHO", "10000113.SHO", "10000114.SHO"]
        held, working, pending, expired = codes
        clock = datetime.datetime.fromtimestamp(self.now, engine.MARKET_TZ).isoformat()
        for code in codes:
            self.g.subs.add(code)
            self.g.market_option_use[code] = self.now - 601
            self.feed.subscribed.add(code)
            self.feed.sub_tokens[code] = object()
            self.feed.quotes[code] = SimpleNamespace(datetime=clock, last_price=0.2,
                                                     option_class="PUT", underlying_symbol="SSE.510500")
        self.g.pos.update(qty=1, contract=held)
        self.g.orders["working"] = {"status": "ACK", "leg": "OPT", "contract": working}
        self.g.pending_open = {"row": {"code": pending}}
        underlying = SimpleNamespace(datetime=clock, last_price=6.2)
        self.feed.underlying_quotes["SSE.510500"] = underlying
        async def result(symbols, **kwargs):
            engine._poll_market_subscriptions(self.now)
            self.feed._commands()
            return _TqFrame([SimpleNamespace(instrument_id=symbol, option_class="PUT", delta=-0.5)
                             for symbol in symbols])

        async def wait(awaitable, timeout):
            return await awaitable

        with patch.object(market_adapter.asyncio, "wait_for", wait):
            self.api.query_option_greeks = result
            self.run_fake_task(self.feed._query_deltas())
        self.assertNotIn(expired, self.g.subs)
        self.assertNotIn(expired, self.feed.quotes)
        self.assertEqual(set(self.feed.pending_greeks), {held, working, pending})

    def test_delta_batch_timeout_leaves_later_batch_available(self):
        clock = datetime.datetime.fromtimestamp(self.now, engine.MARKET_TZ).isoformat()
        self.feed.underlying_quotes["SSE.510500"] = SimpleNamespace(datetime=clock, last_price=6.2)
        for n in range(51):
            self.feed.quotes[f"{10000100 + n}.SHO"] = SimpleNamespace(
                datetime=clock, last_price=0.2, option_class="PUT", underlying_symbol="SSE.510500")
        good = SimpleNamespace(instrument_id="SSE.10000150", option_class="PUT", delta=-0.6)
        async def query(symbols, **kwargs):
            if len(symbols) == 50:
                stamp = datetime.datetime.fromtimestamp(self.now - 1, engine.MARKET_TZ)
                self.feed.quotes["10000100.SHO"].datetime = stamp.isoformat()
                raise TimeoutError()
            return _TqFrame([good])
        self.api.query_option_greeks = AsyncMock(side_effect=query)
        async def wait(awaitable, timeout):
            return await awaitable
        with patch.object(market_adapter.asyncio, "wait_for", wait), patch.object(market_adapter.sys, "stderr"):
            self.run_fake_task(self.feed._query_deltas())
        self.assertEqual([len(args.args[0]) for args in self.api.query_option_greeks.await_args_list], [50, 1])
        self.assertEqual(set(self.feed.greek_errors.values()), {"sdk_timeout"})
        self.assertIn("10000100.SHO", self.feed.greek_errors)
        self.assertEqual([m["size"] for m in self.feed.greek_metrics], [50, 1])
        self.assertEqual(self.feed.pending_greeks["10000150.SHO"]["delta"], -0.6)

    def test_market_fault_blocks_new_order_and_delta_alert_rearms_after_recovery(self):
        self.backfill()
        engine.on_market_health({"session": "tq-test", "component": "loop", "state": "degraded",
                                 "stage": "wait_update", "reason": "TimeoutError"})
        self.assertTrue(self.g.market_transport_fault)
        self.trigger(6150.0)
        self.assertFalse(self.submitted(self.stk))
        self.assertTrue(self.g.gw.send({"t": "CANCEL", "profile": "opt", "oid": "test"}))
        self.opt.send.assert_called_once()
        engine.on_market_health({"session": "tq-test", "component": "loop", "state": "recovered",
                                 "stage": "wait_update"})
        self.assertFalse(self.g.market_transport_fault)
        self.g.pending_open = {"row": {"code": self.CONTRACT}}
        engine._sub(self.CONTRACT)
        failure = {"session": "tq-test", "component": "greeks", "state": "degraded",
                   "code": self.CONTRACT, "reason": "sdk_timeout"}
        with patch.object(engine, "_alert") as alert:
            engine.on_market_health(failure)
            engine._poll_delta_health(self.now)
            engine._poll_delta_health(self.now)
            self.assertEqual(alert.call_count, 1)
            self.seed_option_delta(self.CONTRACT, -0.7)
            engine.on_market_health(dict(failure, state="recovered", reason=""))
            engine._poll_delta_health(self.now)
            self.assertFalse(self.g.market_greek_alerts)
            engine.on_greeks({"code": self.CONTRACT, "option_at": self.now,
                              "underlying_at": self.now, "delta": None})
            engine.on_market_health(failure)
            engine._poll_delta_health(self.now)
            self.assertEqual(alert.call_count, 2)

    def test_preopen_rotation_is_nonblocking_and_only_runs_once(self):
        manager = engine.MarketProcess(self.g.gw)
        manager.configured = True
        old, new = Mock(), Mock()
        old.poll.return_value = new.poll.return_value = None
        manager.child = old
        manager.launch_day = "20261204"
        self.market._readers = {}
        self.now = datetime.datetime(2026, 12, 7, 9, tzinfo=engine.MARKET_TZ).timestamp()
        self.g.market_calendar.add("20261208")
        manager.last_healthy = self.now
        with patch.object(engine.subprocess, "Popen", return_value=new) as launch, patch.object(engine, "Gateway"):
            manager.poll(self.now)
            old.stdin.close.assert_not_called()
            self.g.market_calendar.add("20261207")
            manager.poll(self.now)
            old.stdin.close.assert_called_once()
            old.wait.assert_not_called()
            self.assertTrue(self.g.gw.send({"t": "CANCEL", "profile": "opt", "oid": "test"}))
            self.opt.send.assert_called_once()
            old.poll.return_value = 0
            manager.poll(self.now + 1)
            manager.poll(self.now + 2)
            launch.assert_called_once()
        self.assertEqual(manager.rotated_day, "20261207")

    def test_backfill_retry_then_late_etf_order_fill_and_offline_cancel(self):
        first_id = self.g.market_history["id"]
        self.backfill(drop_first=True)
        self.assertFalse(self.g.hist_download_day)
        self.now += engine.CFG["order_query_sec"]
        engine._poll_market_data(self.now)
        self.assertNotEqual(self.g.market_history["id"], first_id)
        self.backfill()
        self.assertEqual(self.g.hist_download_day, self.g.cur_day)
        scratch = Path(self.enterContext(tempfile.TemporaryDirectory()))
        writer = market_store.Writer(market_store.Store(scratch / "pipeline.sqlite3"))
        self.g.market_writer = writer
        self.g.sqlite_market = True
        self.addCleanup(writer.close)
        prior_day = max(self.g.day_rows[self.INDEX])
        engine._on_historical_bar({"code": self.INDEX, "period": 60,
                                   "row": [prior_day + "1500", 6000, 6000, 6000, 6000, 100]})
        engine._apply_market_history([
            market_store.Bar(self.INDEX, 60, self.g.cur_day + t, (6000, 6000, 6000, 6000, 100), 2)
            for t in market_store.MINUTE_ENDS if t < "1028"])
        self.trigger(6150.0, etf_ready=False)
        self.assertEqual(self.g.pending_minute["ts"], self.g.cur_day + "1029")
        self.assertFalse(self.g.signal_seen)
        self.assertFalse(self.submitted(self.stk))
        self.frames["SSE.510500", 60].rows.extend(
            [self.row(datetime.date(2026, 12, 7), 10, minute, 6.0) for minute in (28, 29)])
        self.feed._live(self.now)
        self.dispatch("md")
        order, = self.submitted(self.stk)
        self.assertFalse(self.submitted(self.opt))
        self.assertEqual(order["code"], self.ETF)
        fill = {"oid": order["oid"], "qty": 100, "price": 6.0, "deal_id": "partial"}
        self.g.bus.dispatch("stk.rpt.deal", fill)
        self.g.bus.dispatch("stk.rpt.deal", fill)
        self.assertEqual(self.g.pos["etf_qty"], 100)
        self.market.alive.return_value = False
        engine._poll_market_data(self.now)
        self.assertFalse(self.g.last_px)
        engine._send_order_command("CANCEL", order["oid"], self.g.orders[order["oid"]], "stk")
        self.assertEqual(self.stk.send.call_args.args[0]["t"], "CANCEL")
        self.g.bus.dispatch("stk.rpt.order_st", dict(oid=order["oid"], status=53, filled=100))
        self.assertEqual(self.g.orders[order["oid"]]["status"], "CANCELED")
        engine.on_intent({"action": "CLOSE", "kind": "ETF", "leg": "ETF", "side": "SELL",
                          "qty": 100, "contract": self.ETF, "px": 6.0, "equity": 1000000})
        self.assertEqual(len(self.submitted(self.stk)), 1)
        self.assertTrue(writer.close())
        with sqlite3.connect(writer.store.path) as db:
            self.assertEqual(db.execute("SELECT code, status FROM candles WHERE end_time=? ORDER BY code",
                                        (self.g.cur_day + "1029",)).fetchall(),
                             [(self.INDEX, "final"), (self.ETF, "final")])
        db.close()

    def test_option_chain_quote_source_and_broker_suffix_reconcile(self):
        with patch.dict(engine.CFG, allow_short=True, opt_contract_override={}):
            self.backfill()
            self.feed.etf_quotes[self.ETF] = SimpleNamespace(datetime="2026-12-07 10:29:03", last_price=6.0)
            self.trigger(5800.0)
            self.assertTrue(self.g.pending_open)
            month = self.g.pending_open["month"]
            expiry = datetime.datetime(2000 + int(month[:2]), int(month[2:]), 23,
                                       tzinfo=engine.MARKET_TZ)
            self.api.query_options = AsyncMock(return_value=["SSE.10000111"])
            row = SimpleNamespace(instrument_id="SSE.10000111", underlying_symbol="SSE.510500",
                                  option_class="PUT", expired=False, exercise_year=expiry.year,
                                  exercise_month=expiry.month, strike_price=6.0,
                                  last_exercise_datetime=expiry.timestamp(), volume_multiple=10000)
            self.api.query_symbol_info = AsyncMock(return_value=_TqFrame([row]))
            self.consume_market_commands()
            self.dispatch("rpt", list(self.feed.replies))
            quote = SimpleNamespace(datetime="2026-12-07 10:20:00", last_price=0.12,
                                    volume_multiple=12_345, option_class="PUT",
                                    underlying_symbol="SSE.510500")
            underlying = SimpleNamespace(datetime="2026-12-07 10:29:03", last_price=6.0)
            self.api.get_quote.side_effect = {"SSE.10000111": quote, "SSE.510500": underlying}.__getitem__
            self.consume_market_commands()
            self.feed._live(self.now)
            self.dispatch("md")
            engine._poll_pending_open(self.now)
            self.assertFalse(self.submitted(self.opt))
            quote.datetime = "2026-12-07 10:29:03"
            quote.volume_multiple = 0
            self.feed._live(self.now)
            self.dispatch("md")
            engine._poll_pending_open(self.now)
            self.assertFalse(self.submitted(self.opt))
            quote.volume_multiple = 12_345
            self.feed._live(self.now)
            self.dispatch("md")
            engine._poll_pending_open(self.now)
            self.assertTrue(self.g.pending_open)
            self.assertFalse(self.submitted(self.opt))

            greek = SimpleNamespace(instrument_id="SSE.10000111", option_class="PUT", delta=-0.73)
            self.api.query_option_greeks = AsyncMock(return_value=_TqFrame([greek]))

            async def wait_fake_sdk_call(awaitable, timeout):
                return await awaitable

            with patch.object(market_adapter.asyncio, "wait_for", wait_fake_sdk_call):
                self.feed._poll_greeks(self.now)
                self.feed._poll_greeks(self.now)
            self.api.query_option_greeks.assert_awaited_once_with(["SSE.10000111"], r=0.02)
            self.api.get_quote.assert_called_with("SSE.510500")
            self.dispatch("md")
            engine._poll_pending_open(self.now)
            order, = self.submitted(self.opt)
            self.assertEqual(order["code"], self.CONTRACT)
            self.assertEqual(order["expires_at"], self.now - 2 + engine.CFG["option_quote_sec"])
            self.assertEqual(self.g.orders[order["oid"]]["volume_multiple"], 12_345)
            self.assertEqual(self.g.orders[order["oid"]]["delta"], -0.73)
            exposure = 0.73 * 12_345 * 6
            expected = round(engine._equity() * engine.CFG["target_notional"] / exposure)
            self.assertEqual(order["qty"], expected)
            self.assertFalse(self.submitted(self.stk))
            self.g.bus.dispatch("opt.rpt.deal", dict(oid=order["oid"], code="10000111.SH",
                                                  deal_id="option-fill", qty=order["qty"], price=0.12))
            self.assertEqual(self.g.pos["qty"], order["qty"])
            self.assertEqual(self.g.pos["contract"], self.CONTRACT)
            self.assertEqual(self.g.pos["volume_multiple"], 12_345)
            positions = [{"code": "10000111.SH", "volume": order["qty"],
                          "side_flag": engine.QMT_OPTION_RIGHT}]
            engine._reconcile_opt(engine._collect_option_balances(positions))
            self.assertEqual(self.g.pos["qty"], order["qty"])

    def test_chain_reports_missing_sdk_columns_to_stderr_and_engine(self):
        self.api.query_options = AsyncMock(return_value=["SSE.10000111"])
        self.api.query_symbol_info = AsyncMock(return_value=_TqFrame([
            SimpleNamespace(instrument_id="SSE.10000111"),
        ]))
        self.rings["cmd"].push({"t": "OPTLIST", "session": "tq-test", "request_id": "bad-schema",
                                "kind": "P", "month": "2612", "underlying": self.ETF})
        with patch.object(market_adapter.sys, "stderr") as diagnostics:
            self.consume_market_commands()
        report, = self.feed.replies
        self.assertEqual(report["request_id"], "bad-schema")
        self.assertEqual(report["rows"], [])
        self.assertIn("query_symbol_info", report["err"])
        self.assertIn("last_exercise_datetime", report["err"])
        diagnostics.write.assert_any_call(report["err"])

    def test_new_market_epoch_rejects_old_quotes_and_resubscribes_held_contract(self):
        self.g.pos.update(qty=2, contract=self.CONTRACT)
        engine.on_quote({"code": self.CONTRACT, "source_at": self.now, "price": 0.12,
                         "volume_multiple": 12_345})
        self.assertEqual(engine._quote_multiplier(self.CONTRACT), 12_345)
        self.seed_option_delta(self.CONTRACT, -0.52)
        self.assertEqual(engine._quoted_delta(self.CONTRACT, self.now), -0.52)
        self.g.market_expected = "tq-second"
        engine.on_market_ready({"session": "tq-second"})
        engine._subscribe_held_options()
        self.dispatch("md", [{"t": "QUOTE", "session": "tq-test", "code": self.CONTRACT,
                              "source_at": self.now, "price": 0.13, "volume_multiple": 10_000}])
        self.assertNotIn(self.CONTRACT, self.g.last_px)
        self.assertEqual(engine._quote_multiplier(self.CONTRACT), 0)
        self.assertIsNone(engine._quoted_delta(self.CONTRACT, self.now))
        self.assertEqual(self.g.pos["volume_multiple"], 12_345)
        self.assertIn({"t": "SUB", "session": "tq-second", "codes": [self.CONTRACT]},
                      self.rings["cmd"].messages)

    def test_future_option_quote_waits_while_sdk_continues_updating(self):
        def source(offset):
            return datetime.datetime.fromtimestamp(self.now + offset, engine.MARKET_TZ).isoformat()

        quote = SimpleNamespace(datetime=source(2), last_price=0.12, volume_multiple=12_345)
        self.api.get_quote.return_value = quote
        engine._sub(self.CONTRACT)
        self.consume_market_commands()
        first_source = self.now + 2
        self.feed._live(self.now)
        self.dispatch("md")
        self.assertNotIn(self.CONTRACT, self.g.last_px)

        self.now += 2
        quote.datetime, quote.last_price = source(2), 0.13
        self.feed._live(self.now)
        self.dispatch("md")
        self.assertEqual(self.g.quote_source_at[self.CONTRACT], first_source)
        self.assertEqual(engine._quoted_px(self.CONTRACT, self.now), 0.12)

        self.now += 2
        quote.datetime, quote.last_price = source(60), 0.99
        self.feed._live(self.now)
        self.dispatch("md")
        self.assertEqual(self.g.quote_source_at[self.CONTRACT], first_source + 2)
        self.assertEqual(engine._quoted_px(self.CONTRACT, self.now), 0.13)
        self.assertNotIn(self.CONTRACT, self.feed.pending_quotes)


class MarketTimeTests(unittest.TestCase):
    def test_managed_imports_sdk_before_blocking_parent_read(self):
        events = []

        class FakeSDK:
            TqAuth = TqTimeoutError = object

            @property
            def TqApi(self):
                events.append("sdk")
                return object

        def stop_at_watch(fd, stopped, failures):
            events.append("watch")
            stopped.set()

        with (patch.object(sys, "argv", ["market_adapter.py", "--managed"]),
              patch.object(market_adapter, "read_config", return_value={"engine": {}, "market": {}}),
              patch.object(market_adapter, "load_tq_auth", return_value=("test", "test")),
              patch.dict(sys.modules, {"tqsdk": FakeSDK(),
                                       "websockets.exceptions": SimpleNamespace(ConnectionClosed=Exception)}),
              patch.object(market_adapter, "_parent_pipe", return_value=1),
              patch.object(threading, "Thread", side_effect=lambda target, args, **kw:
                           SimpleNamespace(start=lambda: stop_at_watch(*args)))):
            self.assertEqual(market_adapter.main(), 0)
        self.assertEqual(events, ["sdk", "watch"])

    def test_parent_pipe_rejects_invalid_input_and_exits_on_parent_death(self):
        with tempfile.TemporaryFile() as ordinary:
            with self.assertRaises(market_adapter.MarketDataError):
                market_adapter._parent_pipe(ordinary)
        with self.assertRaises(market_adapter.MarketDataError):
            market_adapter._parent_pipe(None)
        child = textwrap.dedent("""
            import sys, threading
            from market_adapter import _parent_pipe, _watch_parent
            stopped, errors = threading.Event(), []
            _watch_parent(_parent_pipe(sys.stdin), stopped, errors)
            assert stopped.is_set() and not errors
            print('child received EOF', flush=True)
        """)
        parent = textwrap.dedent(f"""
            import os, subprocess, sys
            child = subprocess.Popen([sys.executable, '-B', '-c', {child!r}], stdin=subprocess.PIPE)
            child.stdin.write(b'unexpected bytes')
            child.stdin.flush()
            os._exit(0)
        """)
        result = subprocess.run([sys.executable, "-B", "-c", parent], capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("child received EOF", result.stdout, result.stderr)
        stopped, failures = threading.Event(), []
        with patch.object(market_adapter.os, "read", side_effect=OSError("private diagnostic")), \
                patch.object(market_adapter.sys, "stderr") as stderr:
            market_adapter._watch_parent(-1, stopped, failures)
            self.assertNotIn("private diagnostic", str(stderr.write.call_args_list))
        self.assertTrue(stopped.is_set())
        self.assertEqual(failures, ["OSError"])

    def test_preflight_uses_actual_target_month_or_override(self):
        api = Mock()
        history_days = [datetime.date(2026, 11, 20) - datetime.timedelta(days=n) for n in range(25)]
        samples = {60: [MarketPipelineTests.row(day, 10, minute, 6.2)
                        for day in history_days for minute in range(10)],
                   86400: [MarketPipelineTests.row(day, 0, 0, 6.2) for day in history_days]}
        api.get_kline_serial.side_effect = lambda symbol, period, count: _TqFrame(samples[period])
        api.query_options.return_value = ["SSE.10000111"]
        for day, mode, year, month, override in (
            (datetime.date(2026, 12, 7), "front", 2026, 12, ""),
            (datetime.date(2026, 12, 21), "front", 2027, 1, ""),
            (datetime.date(2026, 12, 7), "next", 2027, 1, ""),
            (datetime.date(2026, 12, 7), "front", 2027, 1, "10000111.SHO"),
        ):
            with self.subTest(day=day, mode=mode, override=override):
                api.query_options.reset_mock()
                expires = datetime.datetime(year, month, 28, tzinfo=engine.MARKET_TZ).timestamp()
                metadata = SimpleNamespace(instrument_id="SSE.10000111", underlying_symbol="SSE.510500",
                                           option_class="PUT", expired=False, exercise_year=year,
                                           exercise_month=month, strike_price=6, last_exercise_datetime=expires)
                api.query_symbol_info.return_value = _TqFrame([metadata])
                api.query_option_greeks.return_value = _TqFrame([
                    SimpleNamespace(instrument_id="SSE.10000111", option_class="PUT", delta=-0.6)])
                settings = dict(market_adapter.MARKET_CHECK_DEFAULTS, opt_month_mode=mode,
                                opt_contract_override={"C": "", "P": override})
                with patch.object(market_adapter, "_check_trade_day", return_value=day), \
                        patch.object(market_adapter, "_check_quote", return_value={"price": 6.2,
                                     "source_at": expires - 86400, "volume_multiple": 10_000}), \
                        patch("builtins.print"):
                    market_adapter.check_market(api, "000905.SH", "510500.SH", settings=settings)
                if override:
                    api.query_options.assert_not_called()
                else:
                    api.query_options.assert_called_once_with("SSE.510500", option_class="PUT", expired=False,
                                                               exercise_year=year, exercise_month=month)

    def test_dependency_differences_only_warn(self):
        from importlib.metadata import PackageNotFoundError
        from io import StringIO
        lock = "tqsdk==3.10.2 --hash=sha256:abc\nnumpy==2\npandas==2\nwebsockets==16"
        with (patch.object(Path, "read_text", return_value=lock),
              patch("importlib.metadata.version", side_effect=["4.0.0", "2", PackageNotFoundError(), OSError()]),
              patch.object(sys, "stderr", new_callable=StringIO) as stderr):
            market_adapter.warn_dependency_versions()
        warnings = stderr.getvalue()
        self.assertRegex(warnings, "tqsdk.*4.0.0.*3.10.2.*继续启动")
        self.assertNotIn("numpy", warnings)
        self.assertIn("pandas", warnings)
        self.assertIn("websockets", warnings)

    def test_missing_dependency_lock_only_warns(self):
        with (patch.object(Path, "read_text", side_effect=FileNotFoundError),
              patch.object(sys, "stderr") as stderr):
            market_adapter.warn_dependency_versions()
        self.assertIn("继续启动", str(stderr.write.call_args_list))

    def test_lunch_and_session_end_bars_wait_for_close(self):
        day = datetime.date(2026, 12, 7)
        for hour, minute in ((11, 29), (14, 59)):
            with self.subTest(hour=hour):
                row = MarketPipelineTests.row(day, hour, minute, 6.0)
                end = row.datetime // 10**9 + 60
                self.assertIsNone(market_adapter.bar_row(row, 60, end + 1))
                self.assertEqual(market_adapter.bar_row(row, 60, end + 2)[0],
                                 datetime.datetime.fromtimestamp(end, engine.MARKET_TZ).strftime("%Y%m%d%H%M"))
        noon = MarketPipelineTests.row(day, 11, 30, 6.0)
        self.assertIsNone(market_adapter.bar_row(noon, 60, noon.datetime // 10**9 + 62))

    def test_qmt_timer_is_the_only_order_pump(self):
        for adapter in (qmt_adapter_stk, qmt_adapter_opt):
            cmd, rpt, reader = Mock(_bad_slots=0), Mock(), Mock()
            with self.subTest(adapter=adapter.__name__), patch.object(adapter, "g", adapter.G()), \
                    patch.object(adapter, "_drain_orders") as orders, patch.object(adapter, "_drain_queries") as queries, \
                    patch.object(adapter, "_push_account"), patch.object(adapter, "_push_position"), \
                    patch.object(adapter, "_push_rpt", return_value=True) as report, patch.object(adapter, "log"), \
                    patch.object(adapter, "ShmRing", side_effect=[cmd, rpt]), \
                    patch.object(adapter.threading, "Thread", return_value=reader):
                context = Mock(do_back_test=False)

                def register(*args):
                    reader.start.assert_called_once()
                    self.assertIs(adapter.g.cmd, cmd)
                    self.assertIs(adapter.g.rpt, rpt)

                context.run_time.side_effect = register
                adapter.init(context)
                context.run_time.assert_called_once_with("trade_tick", "1nSecond", "2020-01-01 00:00:00")
                adapter.handlebar(context)
                orders.assert_not_called()
                adapter.trade_tick(context)
                orders.assert_called_once_with(context)
                queries.assert_called_once_with(context)
                report.assert_any_call({"t": "READY", "profile": adapter.CFG["profile"],
                                        "ver": shm_protocol.PROTO_VERSION})
                self.assertEqual(report.call_args.args[0]["t"], "ACCOUNT_STATUS")


class AdapterStopTests(unittest.TestCase):
    ADAPTERS = (qmt_adapter_stk, qmt_adapter_opt)

    def test_console_heartbeat_is_throttled_independently_of_shared_memory(self):
        for adapter, label in zip(self.ADAPTERS, ("股票", "股票期权")):
            with (self.subTest(label=label), patch.object(adapter, "g", adapter.G()),
                  patch.dict(adapter.CFG, log=True, heartbeat_log_sec=60),
                  patch.object(adapter, "log") as log,
                  patch.object(adapter.time, "monotonic") as clock,
                  patch.object(adapter.time, "time") as wall):
                clock.return_value = 100
                adapter._ensure_state()
                state = adapter.g
                state.trade_ready = True
                state.cmd, state.rpt, state.thread = Mock(_bad_slots=0), Mock(), Mock()
                for elapsed in (0, 1, 59, 60, 120):
                    clock.return_value = state.last_cmd_poll = 100 + elapsed
                    wall.return_value = state.last_acct_push = 1000 + elapsed
                    if elapsed == 60:
                        state.thread.is_alive.return_value = False
                    if elapsed == 120:
                        adapter.CFG["heartbeat_log_sec"] = 0
                    adapter.trade_tick(None)
                messages = [args[0] for args, _ in log.call_args_list if "[心跳]" in args[0]]
                self.assertEqual(len(messages), 2)
                self.assertIn("00:00:00", messages[0])
                self.assertIn("读取正常", messages[0])
                self.assertIn("队列空", messages[0])
                self.assertIn("00:01:00", messages[1])
                self.assertIn("读取停滞", messages[1])
                self.assertEqual(state.rpt.heartbeat.call_count, 5)

    def test_timer_registration_failure_stops_reader_and_closes_rings(self):
        for adapter in self.ADAPTERS:
            cmd, rpt = Mock(), Mock()
            cmd.pop_all.return_value = []
            context = Mock(do_back_test=False)
            context.run_time.side_effect = RuntimeError("定时器注册失败")
            with self.subTest(adapter=adapter.__name__), patch.object(adapter, "g", adapter.G()), \
                    patch.dict(adapter.CFG, log=False), patch.object(adapter, "ShmRing", side_effect=[cmd, rpt]):
                with self.assertRaisesRegex(RuntimeError, "定时器注册失败"):
                    adapter.init(context)
                self.assertFalse(adapter.g.thread.is_alive())
                self.assertTrue(adapter.g.stop_flag.is_set())
                adapter.stop(context)
                cmd.close.assert_called_once_with()
                rpt.close.assert_called_once_with()

    def test_stop_before_init_leaves_lifecycle_state_uninitialized(self):
        for adapter in self.ADAPTERS:
            with self.subTest(adapter=adapter.__name__), patch.object(adapter, "g", adapter.G()), \
                    patch.object(adapter, "_drain_orders") as drain:
                adapter.stop(None)
                adapter.stop(None)
                adapter.trade_tick(None)
                drain.assert_not_called()
                self.assertFalse(hasattr(adapter.g, "stop_flag"))

    def test_stop_after_only_cmd_ring_was_created(self):
        for adapter in self.ADAPTERS:
            cmd = Mock()
            with self.subTest(adapter=adapter.__name__), patch.object(adapter, "g", adapter.G()), \
                    patch.dict(adapter.CFG, log=False), \
                    patch.object(adapter, "ShmRing", side_effect=[cmd, RuntimeError("rpt 初始化失败")]):
                with self.assertRaisesRegex(RuntimeError, "rpt 初始化失败"):
                    adapter.init(Mock(do_back_test=False))
                adapter.stop(None)
                adapter.stop(None)
                self.assertTrue(adapter.g.stop_flag.is_set())
                cmd.close.assert_called_once_with()
                self.assertIsNone(adapter.g.cmd)
                self.assertIsNone(adapter.g.rpt)

    def test_stop_closes_both_rings_despite_failed_stats_and_skips_late_ticks(self):
        for adapter in self.ADAPTERS:
            with self.subTest(adapter=adapter.__name__), patch.object(adapter, "g", adapter.G()), \
                    patch.dict(adapter.CFG, log=True), patch.object(adapter, "log") as log, \
                    patch.object(adapter, "_drain_orders") as orders, \
                    patch.object(adapter, "_drain_queries") as queries:
                adapter._ensure_state()
                cmd, rpt = Mock(), Mock()
                rpt.stats.side_effect = ValueError("rpt 统计不可用")
                adapter.g.cmd, adapter.g.rpt = cmd, rpt
                adapter.g.thread = reader = threading.Thread(target=adapter._cmd_loop, daemon=True)
                reading = threading.Event()

                def read(*, limit):
                    reading.set()
                    return []

                cmd.pop_all.side_effect = read
                reader.start()
                try:
                    self.assertTrue(reading.wait(2))
                    adapter.stop(None)
                    adapter.stop(None)
                    adapter.trade_tick(None)
                    self.assertFalse(reader.is_alive())
                    cmd.close.assert_called_once_with()
                    rpt.close.assert_called_once_with()
                    rpt.stats.assert_called_once_with()
                    self.assertIn("不可用 (ValueError)", log.call_args.args[0])
                    self.assertIsNone(adapter.g.cmd)
                    self.assertIsNone(adapter.g.rpt)
                    orders.assert_not_called()
                    queries.assert_not_called()
                finally:
                    adapter.g.stop_flag.set()
                    reader.join(timeout=2)

    def test_stop_timeout_defers_cmd_close_until_reader_exits(self):
        for adapter in self.ADAPTERS:
            with self.subTest(adapter=adapter.__name__), patch.object(adapter, "g", adapter.G()), \
                    patch.dict(adapter.CFG, log=True), patch.object(adapter, "log") as log:
                adapter._ensure_state()
                cmd, rpt = Mock(), Mock()
                adapter.g.cmd, adapter.g.rpt = cmd, rpt
                reading, release = threading.Event(), threading.Event()

                def read(*, limit):
                    reading.set()
                    release.wait()
                    return [{"t": "ORDER"}]

                cmd.pop_all.side_effect = read
                adapter.g.thread = reader = threading.Thread(target=adapter._cmd_loop, daemon=True)
                reader.start()
                try:
                    self.assertTrue(reading.wait(2))
                    with patch.object(reader, "join") as wait:
                        adapter.stop(None)
                        adapter.stop(None)
                    wait.assert_called_once_with(timeout=1.0)
                    self.assertTrue(reader.is_alive())
                    self.assertIsNone(adapter.g.rpt)
                    cmd.close.assert_not_called()
                    rpt.close.assert_called_once_with()
                    self.assertIn("cmd 将在读线程退出时释放", log.call_args.args[0])
                finally:
                    adapter.g.stop_flag.set()
                    release.set()
                    reader.join(timeout=2)
                self.assertFalse(reader.is_alive())
                cmd.close.assert_called_once_with()
                self.assertIsNone(adapter.g.cmd)
                self.assertTrue(adapter.g.order_q.empty())


class DecisionLagTests(EngineTestCase):
    """P1：决策延迟埋点——bar 定稿 → 信号产生，纳入心跳 + 超阈值告警。"""

    def test_bar_wall_parses_and_rejects_invalid(self):
        expected = datetime.datetime(2026, 12, 7, 10, 29, tzinfo=engine.MARKET_TZ).timestamp()
        self.assertAlmostEqual(engine._bar_wall("202612071029"), expected, places=1)
        for bad in ("bad", "", None):
            with self.subTest(bad=bad):
                self.assertEqual(engine._bar_wall(bad), 0.0)

    def test_track_decision_lag_records_and_alerts_only_when_slow(self):
        bar_wall = datetime.datetime(2026, 12, 7, 10, 29, tzinfo=engine.MARKET_TZ).timestamp()
        for lag, expect_alert in ((3.0, False), (60.0, True)):
            with self.subTest(lag=lag):
                with patch.object(engine, "_alert") as alert:
                    engine._track_decision_lag({"ts": "202612071029", "signal_wall": bar_wall + lag})
                self.assertAlmostEqual(self.g.last_decision_lag, lag, places=1)
                if expect_alert:
                    alert.assert_called_once()
                    self.assertEqual(alert.call_args[0][1], "decision_lag")
                else:
                    alert.assert_not_called()

    def test_signal_tracks_lag_on_new_decision(self):
        # 一次性决策信号走 _signal → 幂等去重通过 → 埋点 last_decision_lag。
        self.g.ctx = {"ts": "202612071029"}
        self.g.signal_seen = {}
        wall = datetime.datetime(2026, 12, 7, 10, 29, 4).timestamp()
        with patch.object(engine, "time") as t, \
                patch.object(engine, "_track_decision_lag") as track:
            t.time.return_value = wall
            engine._signal({"action": "OPEN_LONG", "reason": "x"})
        track.assert_called_once()


class LinkObservabilityTests(EngineTestCase):
    """链路可观测：报价停滞判定 + 异常计数告警。"""

    def test_quote_stale_covers_missing_recent_and_old(self):
        for stamp, expected in ((None, True), ("202612071028", False), ("202612071000", True)):
            with self.subTest(stamp=stamp):
                self.g.last_quote_ts = {} if stamp is None else {"510500.SH": stamp}
                self.assertEqual(engine._quote_stale("510500.SH", self.now), expected)

    def test_handler_warning_is_once_per_episode_and_rearms_after_recovery(self):
        self.g.bus.error_count = 3
        with patch.object(engine, "_alert") as alert, patch.object(engine, "log"):
            engine._heartbeat(self.now)
            engine._heartbeat(self.now + 1)
            alert.assert_called_once()
            self.assertEqual(alert.call_args.args[1], "link_anomaly")
            self.assertIn("bus", self.g.link_active)
            engine._heartbeat(self.now + 11)
            self.assertFalse(self.g.link_active)
            self.g.bus.error_count += 1
            engine._heartbeat(self.now + 12)
            self.assertEqual(alert.call_count, 2)

    def test_link_history_is_separate_from_active_risk_and_audit_excludes_ring_name(self):
        gateway = engine.Gateway(self.g.bus, "mkt")
        gateway.md = Mock()
        gateway.rpt = Mock()
        gateway.rpt.peer_alive.return_value = True
        md = dict(name="secret", write=903, read=901, depth=2, capacity=512,
                  high_water=512, dropped=149079, bad_slots=0)
        gateway.md.stats.return_value = md
        gateway.rpt.stats.return_value = dict(md, dropped=1)
        self.g.gw = gateway
        with patch.object(engine, "_audit") as audit, patch.object(engine, "_alert") as alert, \
                patch.object(engine, "log") as log, patch.dict(engine.CFG, heartbeat_interval=1):
            engine._heartbeat(self.now)
            self.assertIn("拒写 149080", log.call_args.args[0])
            self.assertNotIn("链路异常", log.call_args.args[0])
            alert.assert_not_called()
            md["dropped"] += 2
            gateway.rpt.stats.return_value["dropped"] = 0
            engine._heartbeat(self.now + 1)
            self.assertIn("链路异常 mkt.md", log.call_args.args[0])
            self.assertIn("拒写+2", log.call_args.args[0])
            alert.assert_called_once()
            event, = [c.kwargs for c in audit.call_args_list if c.args[0] == "link_anomaly"]
            self.assertEqual(event["write"], 903)
            self.assertEqual(event["read"], 901)
            self.assertEqual(event["dropped_delta"], 2)
            md.update(depth=512, write=1413)
            engine._heartbeat(self.now + 12)
            self.assertIn("mkt.md", self.g.link_active)
            md.update(depth=0, read=1413)
            engine._heartbeat(self.now + 13)
            self.assertNotIn("链路异常", log.call_args.args[0])
            recovered, = [c.kwargs for c in audit.call_args_list if c.args[0] == "link_recovered"]
            self.assertEqual(recovered["channel"], "mkt.md")
            self.assertNotIn("secret", str(audit.call_args_list))

    def test_invalid_cursor_raises_warning_even_without_heartbeat_display(self):
        gateway = engine.Gateway(self.g.bus, "stk")
        gateway.rpt = Mock()
        gateway.rpt.stats.return_value = dict(write=0, read=30, cursor_valid=False)
        self.g.gw = gateway
        with patch.dict(engine.CFG, heartbeat_enabled=False), patch.object(engine, "_audit") as audit:
            engine._heartbeat(self.now)
            self.assertIn("stk.rpt", self.g.link_active)
            self.assertEqual(audit.call_args.kwargs["read"], 30)

    def test_heartbeat_identifies_bad_slots_and_stalled_reader_by_channel(self):
        gateway = engine.Gateway(self.g.bus, "stk")
        gateway.rpt = Mock()
        gateway.rpt.peer_alive.return_value = True
        gateway.rpt.stats.return_value = {"bad_slots": 2}
        gateway._readers["rpt"] = Mock()
        gateway._readers["rpt"].is_alive.return_value = True
        gateway._last_read_poll["rpt"] = 1.0
        self.g.gw = gateway

        with patch.object(engine.time, "monotonic", return_value=100.0), \
                patch.object(engine, "_alert") as alert, patch.object(engine, "log"):
            engine._heartbeat(self.now)

        alerts_by_code = {call.args[1]: call.kwargs for call in alert.call_args_list}
        self.assertEqual(alerts_by_code["shm_reader_stalled"]["channels"], ["stk.rpt"])
        self.assertEqual(alerts_by_code["link_anomaly"]["bad_slots_by_channel"], {"stk.rpt": 2})


class MarkPxTests(EngineTestCase):
    """P2-4：浮盈 mark-to-market 用价加断流看门狗，行情停摆时不虚增浮盈。"""

    def _hold_etf_and_put(self):
        self.g.pos.update({
            "etf_qty": 10000, "etf_px": 5.0,
            "qty": 10, "entry_px": 0.5, "volume_multiple": self.OPTION_MULTIPLE,
            "contract": "10001234.SHO",
            "hedge_qty": 0, "hedge_px": 0.0,
        })

    def test_lunch_tail_marks_without_refreshing_trade_quotes(self):
        self.now = datetime.datetime(2026, 12, 7, 12, tzinfo=engine.MARKET_TZ).timestamp()
        code = engine.CFG["etf_code"]
        self.g.pos.update(etf_qty=36100, etf_px=6.63)
        self.g.last_px[code] = 6.573
        self.g.last_quote_ts[code] = "202612071129"
        engine._apply_market_history([market_store.Bar(code, 60, "202612071130",
                                                       (6.57, 6.58, 6.56, 6.571, 1), 2)])
        engine._refresh_unrealized()
        self.assertAlmostEqual(self.g.unrealized, -2129.9)
        self.assertEqual(engine._mark_px(code, self.now), 0)
        self.assertEqual(engine._etf_px(), 6.573)
        self.now += 3600
        engine._refresh_unrealized()
        self.assertEqual(self.g.unrealized, 0)
        self.assertIn("估值不全", self.g.mark_note)

    def test_close_replaces_provisional_mark_and_rejects_yesterday_option(self):
        self.now = datetime.datetime(2026, 12, 7, 15, 10, tzinfo=engine.MARKET_TZ).timestamp()
        self._hold_etf_and_put()
        code, put = engine.CFG["etf_code"], self.g.pos["contract"]
        self.g.last_px.update({code: 5.1, put: 0.6})
        self.g.last_quote_ts[code] = "202612071459"
        self.g.quote_source_at[put] = self.now - 86400
        engine._refresh_unrealized()
        self.assertAlmostEqual(self.g.unrealized, 1000)
        self.assertIn("ETF取14:59", self.g.mark_note)
        self.assertIn("缺少 OPT", self.g.mark_note)
        self.assertFalse(self.g.close_day)
        self.g.quote_source_at[put] = self.now - 600
        engine._store_bar(code, ("202612071500", 5, 5.2, 5, 5.2, 1), True)
        engine._refresh_unrealized()
        self.assertAlmostEqual(self.g.close_pnl, 12000)
        engine._clear_market_session()
        engine._refresh_unrealized()
        self.assertAlmostEqual(self.g.unrealized, 12000)

    def test_close_marks_survive_restart_and_do_not_change_sizing(self):
        self.now = datetime.datetime(2026, 12, 7, 16, tzinfo=engine.MARKET_TZ).timestamp()
        code, hedge = engine.CFG["etf_code"], "10005678.SHO"
        self.g.pos.update(etf_qty=10000, etf_px=5, etf_day="20261207", hedge_qty=2,
                          hedge_px=0.2, hedge_contract=hedge, hedge_volume_multiple=10000)
        self.g.realized = 50
        self.g.last_px[hedge] = 0.23
        self.g.quote_source_at[hedge] = self.now - 3605
        engine._store_bar(code, ("202612071500", 5, 5, 4.9, 4.9, 1), True)
        with tempfile.TemporaryDirectory() as scratch, patch.dict(
                engine.CFG, strategy_capital=300000, persist=True,
                state_file=str(Path(scratch) / "state.json")):
            engine._refresh_unrealized()
            self.assertAlmostEqual(self.g.unrealized, -400)
            self.assertEqual(engine._equity(), 300000)
            with patch.object(engine, "log") as log:
                engine._heartbeat(self.now)
                self.assertIn("策略权益 299,650.00", str(log.call_args_list))
            self.assertTrue(engine.save_state(force=True))
            self.now += 16 * 3600
            engine.bootstrap()
            engine._refresh_unrealized()
            self.assertAlmostEqual(self.g.unrealized, -400)
            self.assertFalse(self.g.last_px)
            self.now += 2 * 3600
            engine._refresh_unrealized()
            self.assertEqual(self.g.unrealized, 0)
            engine._directional_open_block()
            self.assertAlmostEqual(self.g.day_start_equity, 299650)

    def test_mark_px_uses_only_fresh_quotes(self):
        self.g.last_px = {"510500.SH": 6.0}
        for stamp, expected in ((None, 0.0), ("202612071000", 0.0), ("202612071028", 6.0)):
            with self.subTest(stamp=stamp):
                self.g.last_quote_ts = {} if stamp is None else {"510500.SH": stamp}
                self.assertEqual(engine._mark_px("510500.SH", self.now), expected)

    def test_refresh_unrealized_rejects_stale_and_values_fresh_prices(self):
        expected = (6.0 - 5.0) * 10000 + (0.6 - 0.5) * 10 * self.OPTION_MULTIPLE
        for stamp, want in (("202612071000", 0.0), ("202612071028", expected)):
            with self.subTest(stamp=stamp):
                self._hold_etf_and_put()
                self.g.unrealized = 0.0
                self.g.last_px = {"510500.SH": 6.0, "10001234.SHO": 0.6}
                self.g.last_quote_ts = {"510500.SH": stamp, "10001234.SHO": stamp}
                engine._refresh_unrealized()
                self.assertAlmostEqual(self.g.unrealized, want)

    def test_open_put_and_hedge_use_their_own_quote_multipliers(self):
        put, hedge = "10001234.SHO", "10005678.SHO"
        self.g.pos.update(qty=3, entry_px=0.10, contract=put,
                          hedge_qty=2, hedge_px=0.20, hedge_contract=hedge, delta=-0.5)
        engine.on_quote({"code": put, "source_at": self.now, "price": 0.12,
                         "volume_multiple": 12_000})
        engine.on_quote({"code": hedge, "source_at": self.now, "price": 0.23,
                         "volume_multiple": 8_000})
        self.assertIsNone(engine._hedge_covered_shares())
        self.seed_option_delta(hedge, -0.5)
        self.assertEqual(engine._hedge_covered_shares(), 8_000)
        engine._refresh_unrealized()
        self.assertAlmostEqual(self.g.unrealized, 3 * 0.02 * 12_000 + 2 * 0.03 * 8_000)
        self.g.realized_by_leg.update(ETF=-100, HEDGE=20)
        self.g.realized = -80
        self.assertIn("ETF-100.00 认沽+1220.00(方向+720.00 对冲+500.00) 组合+1120.00",
                      engine._performance_text(self.now))
