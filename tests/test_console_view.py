"""仅使用模拟行情、内存输出和适配器状态。"""
import io
import os
import re
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import engine
import qmt_adapter_opt
import qmt_adapter_stk
from etf_mom import console_view as view
from tests.test_portfolio import SH, SZ
from tests.test_safety import fixture


class ConsoleTests(unittest.TestCase):
    def test_panel_width_and_complete_fields(self):
        with fixture() as (t, g), patch.object(view, "supports_color", return_value=False):
            t.seed(SH, -1)
            g.books[SH]["pos"]["contract"] = "10000002.SHO"
            g.pos_synced = False
            g.state_failed = True
            for n in (40, 60, 79, 96, 110, 120):
                with self.subTest(n=n), patch.object(view, "columns", return_value=n), \
                        patch.object(engine, "log") as log:
                    g._last_heartbeat = 0
                    engine._heartbeat(t.now)
                    msg = view.message("10:29:00", log.call_args.args[0])
                    self.assertIn("禁交易", msg)
                    self.assertIn("状态失败", msg)
                    self.assertIn("10000001.SHO", msg)
                    self.assertIn("10000002.SHO", msg)
                    for line in msg.splitlines():
                        self.assertLessEqual(view.width(line), n, line)
                    headers = [x for x in msg.splitlines() if x.startswith("  标的")]
                    self.assertEqual(len(headers), 1 if n >= 79 else 2)
                    self.assertIn(SH, headers[0])
                    self.assertIn(SZ, headers[-1])
                    if n >= 79:
                        cells = [x.split("|")[1] for x in msg.splitlines() if x.count("|") == 2]
                        self.assertEqual(len(set(map(view.width, cells))), 1)

    def test_terminal_color_and_plain_text_have_same_content(self):
        for msg in ("[心跳] 测试\n  风险  网关离线", "[委托] " + "委托异常 " * 20 + "oid=abc"):
            with patch.object(view, "supports_color", return_value=True):
                colored = view.message("11:29:00", msg)
            with patch.dict(os.environ, NO_COLOR="1"):
                plain = view.message("11:29:00", msg)
            self.assertIn("\033[", colored)
            self.assertNotIn("\033[", plain)
            self.assertEqual(re.sub(r"\033\[[0-9;]+m", "", colored), plain)

    def test_qmt_plain_logs_keep_channel_and_order_number(self):
        for adapter, channel in ((qmt_adapter_stk, "股票"), (qmt_adapter_opt, "期权")):
            with patch.dict(adapter.CFG, log=True), redirect_stdout(io.StringIO()) as output:
                adapter.log("[待核] " + "委托详情 " * 20 + "oid=" + "a" * 23)
                msg = output.getvalue()
                self.assertIn("[QMT %s] [待核]" % channel, msg)
                self.assertNotIn("\033[", msg)
                self.assertEqual(msg.count("委托详情"), 20)
                self.assertIn("oid=" + "a" * 23, msg)
                self.assertTrue(all(view.width(line) <= 80 for line in msg.splitlines()))
