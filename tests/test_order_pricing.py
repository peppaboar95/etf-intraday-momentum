"""补单价格离线回归。使用模拟行情、网关、时钟和临时快照。"""
import asyncio
import datetime
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import engine as e
import market_adapter
from etf_mom import exposure, order_pricing
from etf_mom import portfolio as pf
from tests.test_portfolio import INDEX, PUT, SH, SZ
from tests.test_safety import fixture


def quote(t, code, price, bid, ask, **extra):
    msg = dict(code=code, price=price, source_at=t.now, bid_price1=bid, ask_price1=ask,
               bid_volume1=20, ask_volume1=10, price_tick=.001 if code in (SH, SZ) else .0001,
               volume_multiple=10000)
    e.on_quote(dict(msg, **extra))


class PriceTests(unittest.TestCase):
    def price(self, leg, side, ref, **fields):
        book = dict(source_at=100, bid_volume1=5, ask_volume1=5)
        return order_pricing.price(e.CFG, leg, side, ref, True, dict(book, **fields), 100)

    def test_bid_ask_and_caps(self):
        for leg, side, ref, cap, prices in [
            ("ETF", "BUY", 6., 6.006, [6.001, 6.004, 6.006, 6.012]),
            ("ETF", "SELL", 6., 5.994, [5.999, 5.996, 5.994, 5.990]),
            ("OPT", "BUY", .1, .102, [.1002, .1015, .102, .105]),
            ("OPT", "SELL", .1, .098, [.0998, .099, .098, .095]),
            ("HEDGE", "BUY", .1, .102, [.1002, .102, .105]),
            ("HEDGE", "SELL", .1, .098, [.0998, .098, .095]),
        ]:
            for i, opposite in enumerate(prices):
                with self.subTest(leg=leg, side=side, opposite=opposite):
                    key = "ask_price1" if side == "BUY" else "bid_price1"
                    result = self.price(leg, side, ref, **{key: opposite})
                    self.assertEqual(result["boundary"], cap)
                    self.assertEqual(result["limit_px"], cap if i == len(prices)-1 else opposite)
                    self.assertEqual(result["reason"] == "对手价", i < len(prices)-1)

    def test_round_toward_reference_in_ticks(self):
        for leg, ref, tick, buy, sell in [
            ("ETF", 5.999, .001, 6.004, 5.994),
            ("OPT", .1049, .0001, .1069, .1029),
            ("HEDGE", .12, .0005, .122, .118),
            ("ETF", 6., .001, 6.006, 5.994),
        ]:
            for side, expected in (("BUY", buy), ("SELL", sell)):
                self.assertEqual(self.price(leg, side, ref, price_tick=tick)["limit_px"], expected)

    def test_invalid_books_use_limit_and_valid_side_requires_volume(self):
        for fields in [{}, dict(ask_price1=0), dict(ask_price1=float("nan")),
                       dict(ask_price1=6.001, ask_volume1=0), dict(ask_price1=6.0015),
                       dict(bid_price1=6.002, ask_price1=6.001),
                       dict(ask_price1=6.001, source_at=94.99)]:
            self.assertEqual(self.price("ETF", "BUY", 6, **fields)["limit_px"], 6.006)
        self.assertEqual(self.price("ETF", "BUY", 6, ask_price1=6.002, source_at=95)["limit_px"], 6.002)
        self.assertEqual(self.price("OPT", "SELL", .1, bid_price1=.099, bid_volume1=0)["limit_px"], .098)
        self.assertIsNone(self.price("ETF", "BUY", 0))

    def test_nonfinite_and_extreme_feed_values(self):
        for value in (float("inf"), float("nan"), 1.7976931348623157e308):
            self.assertEqual(self.price("OPT", "SELL", .1, bid_price1=value)["limit_px"], .098)
            self.assertEqual(self.price("ETF", "BUY", 6, ask_price1=value)["limit_px"], 6.006)
        self.assertIsNone(self.price("ETF", "BUY", float("nan")))
        self.assertIsNone(self.price("ETF", "SELL", float("inf")))

    def test_feed_both_etfs_and_put_publish_only_changes(self):
        with fixture() as (t, g):
            rings = {k: Mock() for k in ("cmd", "md", "rpt")}
            api = Mock()
            api.get_kline_serial.return_value.columns = ["datetime", "open", "high", "low", "close", "volume"]
            api.is_serial_ready.return_value = False
            api.get_quote.side_effect = lambda symbol: SimpleNamespace(
                datetime=datetime.datetime.fromtimestamp(t.now, e.MARKET_TZ).isoformat(),
                last_price=6.01, bid_price1=6.009, ask_price1=6.011, ask_volume1=20,
                bid_volume1=10, price_tick=.001, volume_multiple=10000)
            feed = market_adapter.MarketAdapter(api, rings, INDEX[SH], SH,
                                                symbols=e._market_symbols(), history_days=(14, 250))
            self.addCleanup(feed.close)
            for code in (*e._market_symbols(), PUT[SH]):
                feed.sub_tokens[code] = object()
                asyncio.run(feed._subscribe(code, feed.sub_tokens[code]))
            self.assertEqual(set(feed.etf_quotes), {SH, SZ})
            self.assertEqual(set(feed.quotes), {PUT[SH]})
            feed._live(t.now)
            feed._live(t.now)
            self.assertEqual(feed.md.push.call_count, 3)
            feed.etf_quotes[SH].ask_price1 = 6.013
            feed._live(t.now)
            feed.etf_quotes[SH].ask_volume1 = 0
            feed._live(t.now)
            self.assertEqual(feed.md.push.call_count, 5)
            prices = []
            for call in feed.md.push.call_args_list:
                msg = call.args[0]
                e.on_quote(msg)
                if msg["code"] == SH:
                    prices.append(e._order_price("ETF", "BUY", SH, 6, True, t.now)["limit_px"])
            self.assertEqual(prices, [6.011, 6.013, 6.016])
            self.assertEqual(g.last_px[SH], 6)
            self.assertNotIn(SH, g.quote_source_at)

    def test_source_time_and_reconnect(self):
        with fixture(False) as (t, g):
            quote(t, SH, 6, 5.999, 6.003)
            for at in (t.now - 1, t.now + 1, t.now - 121):
                quote(t, SH, 7, 6.999, 7.001, source_at=at)
            price = lambda: e._order_price("ETF", "BUY", SH, 6, True, t.now)
            self.assertEqual(price()["limit_px"], 6.003)
            t.now += 6
            self.assertEqual(price()["limit_px"], 6.006)
            t.now += e.CFG["retry_quote_sec"]
            self.assertIsNone(price())
            quote(t, SH, 6, 5.999, 6.001)
            self.assertEqual(price()["limit_px"], 6.001)
            e._clear_market_session()
            self.assertFalse(g.order_books)
            self.assertIsNone(price())

    def test_disabled_opponent_and_new_stage_use_original_rule(self):
        with fixture(False) as (t, g):
            quote(t, SH, 6, 5.999, 6.002)
            t.bar("1029", 6200)
            first, = t.messages("ORDER")
            t.status(first["oid"], 54, 0)
            plan = g.rebalance
            self.assertTrue(e._is_retry(plan, "ETF", "BUY", SH))
            self.assertFalse(e._is_retry(dict(plan, stage=0), "ETF", "BUY", SH))
            self.assertFalse(e._is_retry(dict(plan, id="new"), "ETF", "BUY", SH))
            self.assertFalse(e._is_retry(plan, "ETF", "SELL", SH))
            self.assertFalse(e._is_retry(plan, "ETF", "BUY", SZ))
            with patch.dict(e.CFG, retry_opponent_price=False):
                e.on_tick(None)
            self.assertEqual(t.messages("ORDER")[-1]["price"], 6.006)

    def test_invalid_age_and_switch_fail_validation(self):
        for cfg in [dict(order_book_max_age=-1), dict(order_book_max_age=float("nan")),
                    dict(retry_opponent_price="false")]:
            with patch.dict(e.CFG, **cfg), patch.object(e, "log"):
                with self.assertRaisesRegex(ValueError, next(iter(cfg))):
                    e._validate_cfg()


class ExecutionTests(unittest.TestCase):
    def test_first_partial_and_zero_fill_dynamic_retries(self):
        with fixture(False) as (t, g), patch.object(e, "_audit") as audit:
            quote(t, SH, 6.010, 6.009, 6.012)
            t.bar("1029", 6200)
            first, = t.messages("ORDER")
            self.assertEqual(first["price"], 6.006)
            t.status(first["oid"], 53, 10000)
            e.on_tick(None)
            self.assertEqual(len(t.messages("ORDER")), 1)
            t.fill(first["oid"], 10000, 6, "late")
            e.on_tick(None)
            _, second = t.messages("ORDER")
            self.assertEqual((second["price"], second["qty"]), (6.012, 30000))
            t.status(second["oid"], 54, 0)
            quote(t, SH, 6.020, 6.019, 6.040)
            e.on_tick(None)
            _, _, third = t.messages("ORDER")
            self.assertEqual((third["price"], third["qty"]), (6.026, 30000))
            self.assertEqual(g.orders[third["oid"]]["ref"], 6.020)
            events = [c.kwargs for c in audit.call_args_list if c.args[0] == "retry_price"]
            self.assertEqual([r["reason"] for r in events], ["对手价", "上限保护"])
            self.assertTrue({"ref", "bid_price1", "ask_price1", "source_at", "slip",
                             "boundary", "limit_px"} <= events[0].keys())

    def test_not_sent_is_still_first_order(self):
        with fixture(False) as (t, g):
            quote(t, SH, 6, 5.999, 6.002)
            t.bar("1029", 6200)
            first, = t.messages("ORDER")
            e.on_order_err(dict(oid=first["oid"], not_sent=True), "stk")
            self.assertEqual(sum(g.rebalance["attempts"].values()), 0)
            e.on_tick(None)
            self.assertEqual([m["price"] for m in t.messages("ORDER")], [6.006, 6.006])
            self.assertEqual(sum(g.rebalance["attempts"].values()), 1)

    def test_book_expires_during_persistence(self):
        with fixture(False) as (t, g):
            t.bar("1029", 6200)
            first, = t.messages("ORDER")
            t.status(first["oid"], 54, 0)
            quote(t, SH, 6, 5.999, 6.002, source_at=t.now-4.99)

            def save(force=False):
                if force:
                    t.now += .02
                return True

            with patch.object(e, "save_state", side_effect=save):
                exposure.advance(e, t.now)
            self.assertEqual(len(t.messages("ORDER")), 1)
            self.assertEqual(sum(g.rebalance["attempts"].values()), 1)
            t.now += e.CFG["order_query_sec"]
            e.on_tick(None)
            _, retry = t.messages("ORDER")
            self.assertEqual(retry["price"], 6.006)

    def test_option_close_partial_retries_at_bid(self):
        with fixture(False) as (t, g):
            t.bar("1029", 5800)
            opening, = t.messages("ORDER")
            t.fill(opening["oid"], opening["qty"], .12, "open")
            t.bar("1030", 6200)
            _, close = t.messages("ORDER")
            self.assertEqual(close["side"], "SELL")
            t.fill(close["oid"], 3, .12, "close")
            t.status(close["oid"], 53, 3)
            quote(t, t.PUT, .12, .1198, .1203)
            e.on_tick(None)
            _, _, retry = t.messages("ORDER")
            self.assertEqual((retry["kind"], retry["qty"], retry["price"]), ("OPT", 5, .1198))

    def test_tail_stop_and_take_profit_protection(self):
        for hm, close, trigger in [("1455", 6000, "tail"), ("1029", 5800, "line"), ("1029", 6200, "tp")]:
            with self.subTest(trigger=trigger), fixture(False) as (t, g):
                t.seed(1)
                if trigger == "tp":
                    g.pos["etf_px"] = 5.8
                t.bar(hm, close)
                first, = t.messages("ORDER")
                self.assertEqual((first["kind"], first["price"]), ("HEDGE", .1224))
                self.assertEqual(g.rebalance["trigger"], trigger)
                t.status(first["oid"], 54, 0)
                quote(t, t.PUT, .1200, .1199, .1203)
                e.on_tick(None)
                _, retry = t.messages("ORDER")
                self.assertEqual((retry["kind"], retry["price"]), ("HEDGE", .1203))

    def test_etf_sell_and_protection_release_reprice(self):
        with fixture(False) as (t, g):
            t.seed(0, yesterday=True)
            t.bar("1029", 6000)
            first, = t.messages("ORDER")
            t.status(first["oid"], 54, 0)
            quote(t, SH, 6, 5.998, 6.001)
            e.on_tick(None)
            _, sell = t.messages("ORDER")
            self.assertEqual(sell["price"], 5.998)
            t.fill(sell["oid"], sell["qty"], 6, "sell")
            _, _, release = t.messages("ORDER")
            self.assertEqual(release["price"], .1176)
            t.status(release["oid"], 54, 0)
            t.now += e.CFG["order_query_sec"]
            quote(t, t.PUT, .12, .1197, .1202)
            e.on_tick(None)
            _, _, _, retry = t.messages("ORDER")
            self.assertEqual((retry["kind"], retry["side"], retry["price"]), ("HEDGE", "SELL", .1197))

    def test_legacy_retry_waits_and_sizes_at_limit(self):
        with fixture(False) as (t, g):
            t.update_quotes(6200)
            oid = t.order("OPEN_LONG", "BUY", "ETF", SH, 40000, 6, trigger="breakout")
            t.start_cancel(oid)
            t.status(oid, 54, 0)
            t.update_quotes(6200)
            g.last_quote_ts[SH] = g.cur_day + "0931"
            e._retry_canceled_order(t.now)
            self.assertFalse(g.orders[oid].get("retry_used"))
            t.update_quotes(6200)
            quote(t, SH, 6, 5.999, 6.000)
            e._retry_canceled_order(t.now)
            _, retry = t.messages("ORDER")
            self.assertEqual((retry["price"], retry["qty"]), (6, 40000))

    def test_dual_stock_grant_repriced_before_submission(self):
        with fixture() as (t, g):
            for code in (SH, SZ):
                t.plan(code, 1)
            t.flush()
            for msg in t.messages("ORDER"):
                t.status(msg["oid"], 54, 0)
            e.on_account_stk(dict(balance=500000, available=360000))
            for code in (SH, SZ):
                quote(t, code, 6, 5.999, 6.001)
            e.each_book(exposure.advance, e, t.now)
            for code in (SH, SZ):
                self.assertAlmostEqual(g.execution_queue[code]["unit"], 100 * 6.001 * 1.00005)
                quote(t, code, 6, 5.999, 6.004)
            t.flush()
            self.assertEqual(len(t.messages("ORDER")), 2)
            t.flush()
            retries = t.messages("ORDER")[2:]
            self.assertEqual([(m["code"], m["qty"], m["price"]) for m in retries],
                             [(SH, 40000, 6.004), (SZ, 19900, 6.004)])
            self.assertAlmostEqual(pf.cash(e, "stk", t.now), 360000 - 59900 * 6.004 * 1.00005)

    def test_option_premium_and_fees_use_final_limit(self):
        with fixture() as (t, g):
            t.plan(SZ, -1)
            t.flush()
            first, = t.messages("ORDER")
            t.status(first["oid"], 54, 0)
            e.on_account_opt(dict(balance=500000, available=3*(1201+5)))
            quote(t, PUT[SZ], .12, .1199, .1201)
            e.each_book(exposure.advance, e, t.now)
            t.flush()
            _, retry = t.messages("ORDER")
            self.assertEqual((retry["qty"], retry["price"]), (3, .1201))
            self.assertAlmostEqual(pf.budgets(e)[SZ]["reserved"], 3*(1201+5))

    def test_tail_restart_keeps_attempt_but_not_order_book(self):
        with fixture(False) as (t, g), tempfile.TemporaryDirectory() as tmp:
            t.seed(1)
            t.bar("1455")
            first, = t.messages("ORDER")
            t.status(first["oid"], 54, 0)
            quote(t, t.PUT, .12, .1199, .1201)
            with patch.dict(e.CFG, persist=True, state_file=str(Path(tmp)/"state.json"),
                            history_file=str(Path(tmp)/"history.json")):
                self.assertTrue(e.save_state(force=True))
                self.assertTrue(e.recovery.stop_writers(e))
                e.bootstrap()
            self.assertFalse(g.order_books)
            t.connect()
            g.pos_synced = True
            t.update_quotes()
            quote(t, t.PUT, .12, .1199, .1205)
            e.on_tick(None)
            retry, = t.messages("ORDER")
            self.assertEqual(retry["price"], .1205)
            self.assertEqual(g.flat_tries, 2)
