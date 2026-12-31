"""实盘账户联动保护。由引擎事件线程串行驱动，账户状态与通道心跳分开。"""
import datetime
import hashlib
import math
import time
import uuid

from etf_mom import exposure, operations

PROFILES = ("stk", "opt")
LABEL = {"stk": "股票", "opt": "期权"}
STATES = {"online": "在线", "offline": "离线", "unknown": "状态未知"}
SNAPSHOTS = ("POSITION", "OPEN_ORDERS", "EOD_TRADES")


def identity(profile, account, secret):
    value = "%s|%s|%s" % (profile, str(account).strip(), secret)
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def recent(stamp, now, age):
    return type(stamp) in (int, float) and 0 <= now - stamp <= age


class AccountGuard:
    def __init__(self, engine, accounts, secret):
        self.e = engine
        self.keys = {p: identity(p, accounts[p]["account"], secret) for p in PROFILES
                     if str(accounts.get(p, {}).get("account") or "").strip()}
        self.states = dict.fromkeys(PROFILES, "unknown")
        self.samples = {}
        self.epoch = {}
        self.phase = "等待账户"
        self.token = 0
        self.request = None
        self.last_notice = ""
        self.positions = {}
        self.deferred = {}
        self.thresholds = {}
        self.trusted = False
        self.since = time.time()
        self._rotate()
        engine.each_book(self._interrupt)

    def _rotate(self):
        # 先撤销旧授权。报单出队时还会再核对本账户的登录代次。
        self.token = 0
        for gw in self.e.g.gw.gws.values():
            gw.cmd.set_permit(0)
        token = uuid.uuid4().int & ((1 << 63) - 1) or 1
        for gw in self.e.g.gw.gws.values():
            gw.cmd.set_permit(token)
        self.token = token

    def close(self):
        self.token = 0
        for gw in self.e.g.gw.gws.values():
            gw.cmd.set_permit(0)

    def online(self, profile, now):
        sample = self.samples.get(profile, {})
        return (self.states[profile] == "online" and recent(sample.get("source_at"), now, 4)
                and recent(sample.get("callback_at"), now, 10)
                and self.e.g.gw.gws[profile].alive())

    def connected(self, now):
        return all(self.online(p, now) for p in PROFILES)

    def checking(self, now):
        return self.phase in ("正常", "恢复对账") and self.connected(now)

    def ready(self, now):
        return self.phase == "正常" and self.connected(now)

    def event(self, level, code, message, **fields):
        self.e.log("[账户] " + message)
        self.e._audit(code, reason=message, **fields)
        alert_code = code + "_" + fields["profile"] if "profile" in fields else code
        self.e._alert(level, alert_code, message, **fields)

    def restrict(self, profile, reason):
        e, g = self.e, self.e.g
        self.phase = "联动保护"
        self.request = None
        self._rotate()
        self.last_notice = ""
        g.accts[profile]["refresh_after"] = time.time()
        g.open_order_request = g.position_request = None
        g.open_order_parts.clear()
        g.position_parts.clear()
        e._reset_missing_order_round()
        e.each_book(self._interrupt)
        e.mark_state_dirty()
        self.event("CRITICAL", "account_restricted", LABEL[profile] + "账户" + reason +
                   "，暂停双账户方向交易", profile=profile)

    def _interrupt(self):
        g = self.e.g
        plan = g.rebalance
        if plan and plan["trigger"] in ("line", "breakout") and abs(plan["target"]) == 1:
            plan["recheck"] = True
        for order in self.e.local_orders().values():
            if order.get("trigger") == "breakout" and (order["status"] not in self.e.ORDER_TERMINAL
                                                        or self.e._can_retry(order)):
                order["account_recheck"] = True
        for pending in (g.pending_open, g.pending_etf_signal):
            if pending:
                self.defer(pending)
        g.pending_open = g.pending_etf_signal = None
        g.execution_queue.pop(self.e.settings()["etf_code"], None)

    def status(self, profile, msg):
        now = time.time()
        stamp = msg.get("source_at")
        old = self.samples.get(profile)
        if old and type(stamp) in (float, int) and stamp < old["source_at"]:
            return
        state = msg.get("state")
        epoch = msg.get("epoch")
        if (msg.get("profile") != profile or not self.keys.get(profile)
                or msg.get("key") != self.keys[profile] or type(epoch) is not int or epoch <= 0
                or not recent(stamp, now, 4) or state not in STATES):
            state = "unknown"
            self.samples.pop(profile, None)
        else:
            self.samples[profile] = msg
            if state == "online" and not recent(msg.get("callback_at"), now, 10):
                state = "unknown"
        previous = self.states[profile]
        changed = self.epoch.get(profile) != epoch or bool(
            old and previous == "online" and (not recent(old["source_at"], now, 4)
                                              or not recent(old.get("callback_at"), now, 10)))
        self.states[profile] = state
        self.epoch[profile] = epoch
        if (state != "online" and (previous != state or old is None and self.phase == "等待账户")) or (
                previous == "online" and changed):
            reason = STATES[state] if state != "online" else "登录会话变化"
            if state != "online" and self.samples.get(profile) and msg.get("reason"):
                reason += "（%s）" % msg["reason"]
            self.restrict(profile, reason)
        if state == "online" and (previous != state or changed):
            self.event("INFO", "account_online", LABEL[profile] + "账户已登录，等待核对",
                       profile=profile, source=msg.get("source"))
        if state != "online" and previous != state:
            self.e._audit("account_status", profile=profile, state=state, detail=msg.get("reason"))

    def poll(self, now):
        e, g = self.e, self.e.g
        for profile in PROFILES:
            if self.states[profile] == "online" and not self.online(profile, now):
                self.states[profile] = "unknown"
                self.restrict(profile, "状态已过期或适配器离线")
        if not self.connected(now):
            if self.phase == "等待账户" and now - self.since > 5:
                self.restrict(next(p for p in PROFILES if not self.online(p, now)), "状态未知")
            return
        if self.phase in ("等待账户", "联动保护"):
            self.phase = "恢复对账"
            self.trusted = False
            self.since = now
            self._rotate()
            for p in PROFILES:
                g.accts[p]["refresh_after"] = now
            g.gw.send({"t": "QUERY", "what": "ACCOUNT"})
            e._start_ipc_recovery(set(PROFILES), account_sync=True)
            e._audit("account_sync_start")
            return
        if self.phase != "恢复对账":
            return
        if (not g.pos_synced or g.state_foreign or g.restarting_orders or g.ipc_recovery or g.position_request
                or g.open_order_request or g.state_failed or g.legacy_orders
                or any(o["status"] not in e.ORDER_TERMINAL for o in g.orders.values())):
            self.request = None
            if now - self.since > 15:
                self._warn("委托或持仓尚未核清")
            return
        if not all(self._cash_fresh(p, now) for p in PROFILES):
            self._warn("等待双账户新资金快照")
            return
        req = self.request
        if req is None or now - req["at"] >= 10:
            if req and not req.get("failed"):
                self._warn("对账快照超时")
            self.request = dict(id="login-" + uuid.uuid4().hex, at=now, parts={}, rows={})
            for kind in SNAPSHOTS:
                g.gw.send({"t": "QUERY", "what": kind, "request_id": self.request["id"]})
            return
        if req.get("failed") or len(req["rows"]) != len(PROFILES) * len(SNAPSHOTS):
            return
        issues = e.each_book(lambda: operations.reconcile(e, req["rows"], e._market_day(now))[2])
        if any(issues):
            self._warn("持仓、委托或成交与账本不一致")
            e._audit("account_sync_difference", issues=issues)
            req["failed"] = True
            return
        if not e.save_state(force=True) or not self.connected(time.time()) or e._check_rpt_gaps():
            return
        self._rotate()
        self.phase = "正常"
        self.trusted = True
        self.request = None
        self.event("INFO", "account_resumed", "双账户对账通过，恢复交易")

    def _warn(self, reason):
        if reason != self.last_notice:
            self.last_notice = reason
            self.event("WARNING", "account_sync_pending", reason + "，继续限制交易")

    def _cash_fresh(self, profile, now):
        acct = self.e.g.accts[profile]
        return ("refresh_after" not in acct and recent(acct.get("received"), now, 10)
                and acct["received"] >= self.since and acct.get("day") == self.e._market_day(now))

    def receive(self, kind, profile, msg):
        rid = msg.get("request_id")
        now = time.time()
        if not isinstance(rid, str) or not rid.startswith("login-"):
            return False
        req = self.request
        if req and rid == req["id"] and self.connected(now) and not msg.get("error"):
            key = kind, profile
            batch = self.e._assemble_snapshot(req["parts"], key, msg)
            if batch:
                rows = batch.get("items")
                if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
                    return True
                if kind == "POSITION":
                    if not self.e._valid_position_items(rows):
                        return True
                    self.positions[profile] = now, rows
                if kind == "EOD_TRADES" and any(
                        row.get("t") not in ("ORDER_ST", "DEAL") or not row.get("oid")
                        or (row["t"] == "DEAL" and not row.get("deal_id")) for row in rows):
                    return True
                req["rows"][key] = rows
        return True

    def describe(self, now):
        status = "  ".join("%s适配器%s / 账户%s" % (
            LABEL[p], "在线" if self.e.g.gw.gws[p].alive() else "离线",
            STATES[self.states[p]]) for p in PROFILES)
        return status + "  " + self.phase

    def _verified(self, now, exclude):
        # 掉线前最后一次已核实持仓只用于减险，过期、变化或有在途单均停止。
        e, g = self.e, self.e.g
        if (not self.trusted or not g.pos_synced or g.fill_conflicts or g.legacy_orders
                or any(o["status"] not in e.ORDER_TERMINAL for oid, o in g.orders.items() if oid != exclude)):
            return False
        if not all(recent(self.positions.get(p, (None,))[0], now, 10) for p in PROFILES):
            return False
        stock = sum(row["volume"] for row in self.positions["stk"][1]
                    if row["code"] == e.settings()["etf_code"])
        balances, unknown = e._option_position_totals(self.positions["opt"][1])
        if (unknown or stock != g.pos["etf_qty"]
                or e._ledger_qty(e.settings()["etf_code"]) != stock):
            return False
        for key in ("contract", "hedge_contract"):
            code = g.pos[key]
            if code and e._ledger_qty(code) != balances.get(e.contract_identity(code), 0):
                return False
        if g.opt_unconfirmed:
            return False
        return e._positions_match_recovery_book(self.positions["stk"][1], balances)

    def authorize(self, it, now, exclude=None):
        leg, side = it["leg"], it["side"]
        p = "stk" if leg == "ETF" else "opt"
        if not self.token or not self.online(p, now):
            return False
        if self.ready(now):
            return True
        if (self.phase != "联动保护" or it.get("directional") or it.get("trigger") == "breakout"
                or not self._verified(now, exclude)):
            return False
        e, g = self.e, self.e.g
        pos = g.pos
        if side == "BUY" and (leg != "HEDGE" or it.get("trigger") not in ("tail", "line")
                              or not exposure.locked(pos, g.cur_day)):
            return False
        if side == "SELL" and leg == "HEDGE":
            # 只解除已有卖出成交额度覆盖的保护，且下方仍要求净敞口下降。
            if not it.get("overnight_exit_id"):
                return False
        if side not in ("BUY", "SELL"):
            return False
        # 只允许实际净敞口绝对值下降，不以买卖方向代替风险判断。
        shares = pos["etf_qty"]
        for kind, (_, key, _) in e.OPTION_LEGS.items():
            if pos[key]:
                unit = exposure.per_lot(e, kind, now)
                if not unit:
                    return False
                shares -= pos[key] * unit
        unit = 1 if leg == "ETF" else abs(e._quoted_delta(it["contract"], now) or 0) * (
            e._quote_multiplier(it["contract"]) or 0)
        if leg == "HEDGE" and side == "BUY":
            # 仅覆盖锁定现货中尚未被认沽覆盖的部分，禁止越过零敞口。
            gap = exposure.locked(pos, g.cur_day) - (pos["etf_qty"] - shares)
            if (not self._cash_fresh("opt", now) or pos["etf_day"] != g.cur_day
                    or pos.get("locked_qty") is None
                    or it["qty"] * unit > gap):
                return False
        change = it["qty"] * unit * (1 if leg == "ETF" else -1) * (1 if side == "BUY" else -1)
        return bool(unit and math.isfinite(change) and abs(shares + change) < abs(shares))

    def stamp(self, msg, now):
        p = "stk" if msg["kind"] == "ETF" else "opt"
        until = now + 2.5
        required = PROFILES if self.phase == "正常" else (p,)
        for profile in required:
            sample = self.samples[profile]
            until = min(until, sample["source_at"] + 4, sample["callback_at"] + 10)
        if self.phase == "联动保护":
            until = min(until, *(stamp + 10 for stamp, _ in self.positions.values()))
        msg.update(permit=self.token, epoch=self.epoch[p], permit_until=until)

    def remember(self, sig):
        if sig.get("trigger") not in ("breakout", "line") or abs(sig.get("target", 0)) != 1:
            return
        ctx, cfg = self.e.g.ctx or {}, self.e.settings()
        if sig.get("ts") == ctx.get("ts") and ctx.get("upper") and ctx.get("lower"):
            self.thresholds.setdefault(sig["signal_id"], dict(
                ts=ctx["ts"], upper=ctx["upper"], lower=ctx["lower"],
                short=ctx["lower"] * (1 - cfg["short_buffer_rate"])))

    def defer(self, sig):
        code = self.e.settings()["etf_code"]
        sid = sig.get("signal_id")
        if sid and self.deferred.get(code, {}).get("signal_id") != sid:
            direction = 1 if sig["action"] == "OPEN_LONG" else -1
            self.deferred[code] = dict(sig, instrument=code, trigger="breakout", target=direction,
                                       recheck=True, levels=self.thresholds.get(sid))
            self.e._audit("account_signal_held", signal_id=sid, target=direction,
                          levels=self.thresholds.get(sid), phase=self.phase)

    def capture(self, ctx, now):
        # 账户保护期间仍在原决策点记下候选信号，独立于交易授权和指标预热。
        e, cfg = self.e, self.e.settings()
        if (self.ready(now) or ctx.get("index_only") or ctx.get("exit_only")
                or not ctx.get("features_ready") or ctx["hhmm"] not in cfg["decision_times"]
                or not e._minute_pair_ready() or e.g.last_decision == ctx["ts"]):
            return
        up = ctx["close"] > ctx["upper"]
        down = cfg["allow_short"] and ctx["close"] < ctx["lower"] * (1 - cfg["short_buffer_rate"])
        if up == down:
            return
        sig = dict(trigger="breakout", ts=ctx["ts"], day=ctx["today"],
                   action="OPEN_LONG" if up else "OPEN_SHORT", target=1 if up else -1,
                   reason="账户恢复后复核突破", signal_wall=ctx.get("decision_wall", now))
        sig["signal_id"] = e._make_signal_id(sig)
        self.remember(sig)
        self.defer(sig)

    def resume(self, now):
        e, g = self.e, self.e.g
        code = e.settings()["etf_code"]
        sig = self.deferred.get(code)
        if not sig:
            return
        wall = datetime.datetime.fromtimestamp(now, e.MARKET_TZ)
        start = datetime.datetime.fromtimestamp(sig["signal_wall"], e.MARKET_TZ)
        if (not 0 <= now - sig["signal_wall"] < e.settings()["open_retry_sec"]
                or sig.get("day") != g.cur_day or wall.date() != start.date()
                or not e._market_session(wall) or e._market_session(wall) != e._market_session(start)
                or wall.strftime("%H%M") >= e.settings()["flat_time"]):
            self.deferred.pop(code)
            self.event("INFO", "account_signal_expired", code + " 原方向信号已过期，放弃补单",
                       signal_id=sig["signal_id"])
            return
        if (not self.ready(now) or not g.pos_synced or g.state_failed or g.restarting_orders
                or g.market_transport_fault or not all(self._cash_fresh(p, now) for p in PROFILES)
                or g.ipc_recovery or g.rebalance or e._has_pending() or e._review_blocked()
                or not e._minute_pair_ready() or not e._market_online() or e._hist_download_needed()):
            return
        self.deferred.pop(code)
        reason = exposure.recheck(e, sig["levels"], sig["target"], now)
        if reason or e._directional_open_block() or g.day_trades >= e.settings()["max_trades_day"]:
            self.event("INFO", "account_signal_rejected", code + " 放弃补单，" + (reason or "风控限制"),
                       signal_id=sig["signal_id"])
            return
        if sig["signal_id"] in g.signal_seen and g.last_decision != sig["ts"]:
            return
        g.last_decision = sig["ts"]
        g.signal_seen[sig["signal_id"]] = sig["day"]
        e._audit("account_signal_resumed", signal_id=sig["signal_id"])
        exposure.start(e, sig)
