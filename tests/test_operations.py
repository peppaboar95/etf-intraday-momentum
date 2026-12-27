import datetime
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import engine
import qmt_adapter_opt
import qmt_adapter_stk
from etf_mom import market_store, operations
from tests.test_engine import TimedEngineTestCase


class MonitorTests(TimedEngineTestCase):
    def setUp(self):
        super().setUp()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        engine.CFG["state_file"] = str(self.root / "engine_state.json")
        with patch.dict(engine.CFG, persist=True):
            self.monitor = operations.Monitor(engine)
        self.addCleanup(self.monitor.close, "stopped")
        self.g.monitor = self.monitor

    def wall(self, h, m):
        wall = datetime.datetime(2026, 12, 7, h, m, 5, tzinfo=engine.MARKET_TZ)
        self.now = wall.timestamp()
        return wall

    def test_gap_records_only_trading_minutes(self):
        index = engine.CFG["index_code"]
        self.monitor.last[index] = "202612071129"
        self.monitor.bar(index, "202612071301", self.now)
        self.assertFalse(self.monitor.gaps)
        self.monitor.last[index] = "202612071422"
        self.monitor.bar(index, "202612071441", self.now)
        self.assertEqual(self.monitor.gaps[-1]["minutes"], 18)
        self.assertTrue(self.monitor.needs_review)
        self.assertTrue(self.monitor.check_sync)

    def test_recovery_review_uses_current_complete_bar_once(self):
        wall = self.wall(14, 41)
        self.update_quotes()
        self.g.ctx.update(today=self.g.cur_day, features_ready=True)
        self.g.pos.update(dir=1, etf_qty=10000, etf_day=self.g.cur_day,
                          entry_day=self.g.cur_day, etf_px=6.0)
        self.monitor.needs_review = True
        for code in engine._market_symbols():
            for t in market_store.MINUTE_ENDS:
                if t <= "1441":
                    engine._store_bar(code, (self.g.cur_day+t, 1, 1, 1, 1, 1), True)
            self.g.last_quote_ts[code] = "202612071441"
        with patch.object(engine, "_market_online", return_value=True), patch.object(
                engine, "_on_index_bar") as refresh, patch.object(engine, "_signal") as signal:
            self.g.pos_synced = False
            self.monitor.review(self.now, wall)
            self.g.pos_synced = True
            self.g.bar_ts[self.ETF].remove("202612071423")
            self.monitor.review(self.now, wall)
            signal.assert_not_called()
            self.g.bar_ts[self.ETF].add("202612071423")
            self.monitor.review(self.now, wall)
            self.monitor.review(self.now, wall)
            refresh.assert_called_once()
            signal.assert_called_once()
            self.assertEqual(signal.call_args.args[0]["action"], "CLOSE")

    def test_no_replayed_entry_or_duplicate_hedge(self):
        self.update_quotes(close=6200)
        self.g.ctx.update(today=self.g.cur_day, features_ready=True, exit_only=True)
        with patch.object(engine, "_signal") as signal:
            engine.on_bar_ctx(self.g.ctx)
            self.g.ctx.update(close=5700, exit_only=False, hhmm="1028", ts="202612071028")
            self.g.pos.update(dir=1, etf_qty=36100, hedge_qty=9, hedge_done_qty=36100,
                              entry_day=self.g.cur_day)
            for _ in range(125):
                engine.on_bar_ctx(self.g.ctx)
            signal.assert_not_called()

    def test_preheat_adjacent_strikes_only(self):
        self.update_quotes()
        rows = [dict(code="1000000%d.SH" % i, strike=5.6+i/10) for i in range(9)]
        self.g.opt_chains[engine._chain_key("P", engine._pick_month())] = rows
        with patch.object(engine, "_market_online", return_value=True), patch.dict(
                engine.CFG, opt_contract_override={}):
            engine._warm_hedge(self.now)
        self.assertEqual(self.g.subs, {r["code"] for r in rows[1:8]})
        self.assertFalse(self.messages("ORDER"))

    def test_eod_retries_partial_snapshots_without_adjusting_positions(self):
        day = self.g.cur_day
        self.g.market_calendar.add(day)
        self.g.pos.update(etf_qty=100, etf_px=6.0)
        engine._ledger_apply("ETF", "BUY", self.ETF, 100)
        wall = self.wall(15, 5)
        self.monitor.after_close(self.now, wall)
        rid = self.monitor.request["id"]
        engine.on_position_stk({"request_id": rid, "items": []})
        self.monitor.after_close(self.now+11, wall)
        self.monitor.pool.submit(lambda: None).result()
        path = self.root / "reports" / (day+".json")
        self.assertEqual(json.loads(path.read_text(encoding="utf8"))["status"], "待确认")
        self.assertEqual(self.g.pos["etf_qty"], 100)
        for code in engine._market_symbols():
            for t in market_store.MINUTE_ENDS:
                self.g.market_quality[code, 60, day+t] = (2, self.now)
            self.g.market_quality[code, 86400, day+"1500"] = (2, self.now)
        wall = self.wall(15, 31)
        self.g.close_day = day
        self.monitor.after_close(self.now, wall)
        for k in ("POSITION", "OPEN_ORDERS", "EOD_TRADES"):
            for profile in ("stk", "opt"):
                items = [{"code": self.ETF, "volume": 100}] if (k, profile)==("POSITION","stk") else []
                self.g.bus.dispatch(profile+".rpt."+k.lower(),
                                    dict(request_id=self.monitor.request["id"], items=items))
        self.monitor.after_close(self.now+1, wall)
        self.monitor.pool.submit(lambda: None).result()
        report = json.loads(path.read_text(encoding="utf8"))
        self.assertEqual(report["status"], "通过", report["issues"])
        self.assertEqual(report["stage"], "定稿")
        self.assertTrue(path.with_suffix(".txt").exists())
        self.assertFalse(self.messages("ORDER"))

    def test_fee_replaced_once_across_restart(self):
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        self.fill(oid, 100, 6.0, "one")
        self.assertAlmostEqual(self.g.realized, -600*engine.CFG["etf_commission_rate"])
        msg = dict(oid=oid, deal_id="one", price=6.0, qty=100, fee=1.2, fee_source="m_dCommission")
        with patch.dict(engine.CFG, persist=True):
            engine.save_state(force=True)
            engine.bootstrap()
            engine.on_deal(msg, "stk")
            engine.on_deal(msg, "stk")
            self.assertEqual(self.g.pos["etf_qty"], 100)
            self.assertAlmostEqual(self.g.realized, -1.2)
            self.assertAlmostEqual(self.g.fees["estimated"], 0)
            self.assertAlmostEqual(self.g.fees["actual"], 1.2)

    def test_slow_order_latency_is_measured(self):
        self.update_quotes()
        with patch.object(engine, "_audit") as audit:
            oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6, signal_wall=self.now-4)
            self.fill(oid, 100, 6, "one")
        events = {c.args[0]: c.kwargs for c in audit.call_args_list}
        self.assertEqual(events["order_delay"]["elapsed_ms"], 4000)
        self.assertIn("risk_ms", events["order_sent"])
        self.assertIn("fill_ms", events["deal"])

    def test_missing_order_auto_resolution_requires_empty_broker_records_at_close(self):
        self.update_quotes()
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        order = self.g.orders[oid]
        order.update(status="REJECTED", auto_resolution_reason="missing_after_three_checks",
                     auto_resolved_at=self.now)
        snapshots = {(k, p): [] for k in ("POSITION", "OPEN_ORDERS", "EOD_TRADES")
                     for p in ("stk", "opt")}
        _, rows, issues = operations.reconcile(engine, snapshots, self.g.cur_day)
        self.assertFalse(issues, issues)
        self.assertEqual(rows[0]["auto_resolution_reason"], "missing_after_three_checks")
        snapshots["EOD_TRADES", "stk"].append(dict(t="ORDER_ST", oid=oid, broker_qty=100,
                                                  filled=0, code=self.ETF, status=57))
        self.assertTrue(operations.reconcile(engine, snapshots, self.g.cur_day)[2])
        snapshots["EOD_TRADES", "stk"].clear()
        order["auto_resolution_reopened"] = True
        self.assertTrue(operations.reconcile(engine, snapshots, self.g.cur_day)[2])

    def test_verified_fees_flow_to_loss_gate_and_readonly_report(self):
        self.update_quotes()
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        deal = dict(t="DEAL", oid=oid, code=self.ETF, deal_id="one", price=6.0,
                    qty=100, fee=1.25, fee_source="m_dCommission")
        engine.on_deal(deal, "stk")
        self.status(oid, 56, 100)
        with patch.dict(engine.CFG, strategy_capital=1000, daily_max_loss=0.001):
            self.g.day_start_equity = 1000
            self.assertTrue(engine._daily_loss_breached())
        snapshots = {(k, p): [] for k in ("POSITION", "OPEN_ORDERS", "EOD_TRADES")
                     for p in ("stk", "opt")}
        snapshots["POSITION", "stk"] = [dict(code=self.ETF, volume=100, cost=6.0125)]
        reports = snapshots["EOD_TRADES", "stk"]
        reports.extend([dict(t="ORDER_ST", oid=oid, broker_qty=100, filled=100, code=self.ETF, status=56,
                             broker_id="1234"), dict(deal, broker_id="1234")])
        holdings, _, issues = operations.reconcile(engine, snapshots, self.g.cur_day)
        self.assertFalse(issues, issues)
        self.assertEqual(holdings[self.ETF]["cost_gap"], 1.25)
        reports[1]["qty"] = 50
        self.assertTrue(operations.reconcile(engine, snapshots, self.g.cur_day)[2])
        self.assertEqual(self.g.realized, -1.25)
        self.assertEqual(self.g.pos["etf_qty"], 100)

    def test_legacy_fee_migration_is_idempotent(self):
        oid = self.order("OPEN_LONG", "BUY", "ETF", self.ETF, 100, 6.0)
        self.fill(oid, 100, 6.0, "buy")
        with patch.dict(engine.CFG, persist=True):
            engine.save_state(force=True)
            path = Path(engine.CFG["state_file"])
            snap = json.loads(path.read_text("utf8"))
            del snap["fees"], snap["orders"][oid]["fill_fees"]
            snap["realized"] = snap["realized_by_leg"]["ETF"] = 0
            snap.update(close_day=self.g.cur_day, close_pnl=10)
            path.write_text(json.dumps(snap), encoding="utf8")
            engine.bootstrap()
            engine.save_state(force=True)
            engine.bootstrap()
            fee = 600*engine.CFG["etf_commission_rate"]
            self.assertAlmostEqual(self.g.realized, -fee)
            self.assertAlmostEqual(self.g.close_pnl, 10-fee)

    def test_unclean_shutdown_audited_on_next_start(self):
        self.monitor.pool.submit(lambda: None).result()
        with patch.object(engine, "_audit") as audit, patch.dict(engine.CFG, persist=True):
            successor = operations.Monitor(engine)
            successor.close("stopped")
        self.assertIn("unclean_exit", [c.args[0] for c in audit.call_args_list])
        self.assertEqual(json.loads(successor.path.read_text("utf8"))["status"], "stopped")

    def test_overdue_close_warns_once(self):
        self.g.market_calendar.add(self.g.cur_day)
        wall = self.wall(15, 36)
        with patch.object(engine, "_alert") as alert:
            self.monitor.after_close(self.now, wall)
            self.monitor.after_close(self.now+1, wall)
            alert.assert_called_once()


class AdapterFees(unittest.TestCase):
    def test_verified_deal_field_and_missing_fee(self):
        for a in (qmt_adapter_stk, qmt_adapter_opt):
            row = SimpleNamespace(m_strTradeID="one", m_nVolume=1, m_dPrice=0.1)
            self.assertNotIn("fee", a._deal_data("oid", row))
            row.m_dCommission = 0
            self.assertNotIn("fee", a._deal_data("oid", row))
            row.m_dCommission = 1.6
            self.assertEqual(a._deal_data("oid", row)["fee"], 1.6)
            row.m_nDirection, row.m_nOffsetFlag, row.m_dTradeAmount = 48, 49, 1250.
            report = a._deal_data("oid", row)
            self.assertEqual((report['side'], report['amount']), ('SELL', 1250.))

