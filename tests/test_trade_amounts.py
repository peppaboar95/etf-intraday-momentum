"""逐笔成交金额核对。使用模拟订单和内存账本。"""
import json
import unittest

import engine as e
from etf_mom import operations, trading_fees
from tests.test_safety import fixture


class TradeAmountTests(unittest.TestCase):
    def compare_fill(self, leg, price, qty, **report):
        row = dict(qty=qty, price=price, multiple=1 if leg == "ETF" else 10000, fee=1.6)
        order = dict(leg=leg, side="BUY", volume_multiple=12500, fill_fees={"d": row})
        message = dict(deal_id="d", price=price, qty=qty, side="BUY")
        message.update(report)
        return trading_fees.differences(order, message, closing=True)

    def test_hedge_average_uses_original_price_and_fill_multiplier(self):
        avg = 0.06138333333333333
        self.assertEqual(self.compare_fill("HEDGE", avg, 18, amount=11049), [])
        self.assertEqual(self.compare_fill("HEDGE", avg, 18, amount=11052),
                         [dict(field="金额", local=11049., broker=11052., delta=3.)])

    def test_price_rounding_does_not_round_etf_amount_or_hide_other_differences(self):
        avg = 2.391125
        self.assertEqual(self.compare_fill("ETF", avg, 800, amount=1912.90), [])
        diff = self.compare_fill("ETF", avg, 800, amount=1912.90, side="SELL", fee=1.7)
        self.assertEqual([d["field"] for d in diff], ["方向", "手续费"])
        self.assertEqual(self.compare_fill("OPT", .061325, 4, amount=2453), [])

    def test_half_cent_threshold_both_signs(self):
        for amount in (600.00499, 599.99501):
            self.assertEqual(self.compare_fill("ETF", 6., 100, amount=amount), [])
        for amount in (600.005, 599.995, 600.01, 599.99):
            diff, = self.compare_fill("ETF", 6., 100, amount=amount)
            self.assertEqual(diff["field"], "金额")
            self.assertAlmostEqual(diff["delta"], amount - 600)
            json.dumps(diff, allow_nan=False)

    def test_absent_and_invalid_amounts_are_distinct(self):
        self.assertFalse(self.compare_fill("HEDGE", .06138333333333333, 18))
        for bad in (None, "11049", float("nan"), float("inf")):
            diff, = self.compare_fill("HEDGE", .06138333333333333, 18, amount=bad)
            self.assertEqual(diff["field"], "金额")
            json.dumps(diff, allow_nan=False)

    def test_partial_fills_replay_and_end_of_day(self):
        with fixture(False) as (t, g):
            oid = t.order("OPEN_SHORT", "BUY", "OPT", t.PUT, 5, .12)
            fills = []
            for key, qty, price, amount in (("a", 3, .06133333333333333, 1840),
                                            ("b", 2, .06135, 1227)):
                fill = dict(t="DEAL", oid=oid, code=t.PUT, deal_id=key, broker_id="1234",
                            price=price, amount=amount, qty=qty, side="BUY",
                            fee=1.6*qty, fee_source="m_dCommission")
                fills.append(fill)
                e.on_deal(fill, "opt")
                e.on_deal(dict(fill), "opt")
            t.status(oid, 56, 5)
            self.assertFalse(g.fill_conflicts)
            self.assertEqual(g.pos["qty"], 5)
            self.assertAlmostEqual(g.pos["premium_cost"]["OPT"], 3067)
            self.assertAlmostEqual(g.fees["actual"], 8.)
            self.assertEqual(g.day_trades, 1)
            snaps = {(k, p): [] for k in ("POSITION", "OPEN_ORDERS", "EOD_TRADES")
                     for p in ("stk", "opt")}
            snaps["POSITION", "opt"] = [dict(code=t.PUT, volume=5, side_flag=e.QMT_OPTION_RIGHT)]
            snaps["EOD_TRADES", "opt"] = [
                dict(t="ORDER_ST", oid=oid, code=t.PUT, broker_id="1234",
                     status=56, filled=5, broker_qty=5), *fills]
            _, rows, issues = operations.reconcile(e, snaps, g.cur_day)
            self.assertEqual(issues, [])
            self.assertEqual(rows[0]["differences"], [])
            fills[1]["amount"] += .01
            _, rows, issues = operations.reconcile(e, snaps, g.cur_day)
            self.assertEqual(rows[0]["differences"][0]["deal_id"], "b")
            self.assertIn("金额", str(issues))
            self.assertFalse(g.fill_conflicts)

    def test_amount_conflict_blocks_additions_and_survives_correct_replay(self):
        with fixture(False) as (t, g):
            oid = t.order("OPEN_LONG", "BUY", "ETF", t.ETF, 100, 6.)
            fill = dict(oid=oid, deal_id="d", price=5.9999, qty=100, amount=600.)
            e.on_deal(fill, "stk")
            self.assertEqual(g.fill_conflicts[oid]["d"]["differences"][0]["field"], "金额")
            e.on_deal(dict(fill, amount=599.99), "stk")
            self.assertIn("成交冲突", e._directional_open_block())
            self.assertEqual(len(t.messages("QUERY")), 1)
            self.assertEqual(g.pos["etf_qty"], 100)
