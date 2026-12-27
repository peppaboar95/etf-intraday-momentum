#coding:utf-8
# ============================================================
# 告警通知通道：统一邮件发送 + 发送结果/异常记录 + AI 层占位接入
#
# 设计原则
# ---------
# 1. 本模块只被外部引擎 engine.py import（引擎是外部进程，允许用标准库
#    smtplib）。QMT 沙箱内的 adapter 不 import 本模块。
# 2. 非阻塞：emit 只入队（O(1)），SMTP 慢连接交给后台线程，绝不拖累
#    "行情 -> 决策 -> 下单" 的关键路径。告警失败不影响交易，只记录。
# 3. 结果可回放：每个告警以一行 JSON 追加到 alert_file，同时携带告警内容
#    与发送结果/异常（delivery 字段），可 grep、可重放、可对账。
# 4. 冷却限流：同一告警码在冷却窗口内不再重复发邮件（避免无人值守下
#    心跳类告警每 30 秒轰炸一次），但仍会写入记录，告警不丢。
# 5. AI 层仅占位：AIAdvisor 为空实现，只保留接入位置，不做模型调用、
#    智能分析、告警判断。后续接入真实模型只需替换 AIAdvisor 实现。
# ============================================================
import datetime
import json
import os
import queue
import smtplib
import threading
import time
from email.header import Header
from email.mime.text import MIMEText
from email.utils import formataddr

LEVELS = ("CRITICAL", "WARNING", "INFO")
TZ = datetime.timezone(datetime.timedelta(hours=8))

_ALERT_BATCH_MAX = 200   # 后台线程每轮最多处理条数


def _iso_now():
    return datetime.datetime.now(TZ).isoformat(timespec="milliseconds")


def _day_now():
    return datetime.datetime.now(TZ).strftime("%Y%m%d")


class AIAdvisor(object):
    """AI 层占位接入。

    本项目的 AI 能力只保留「接入位置」，不实现模型调用、智能分析或告警判断。
    后续若接入真实模型，只需替换本类实现（或在 analyze 里调用外部服务），
    告警通道本身无需改动。当前 analyze 为空实现，返回 None。
    """

    def analyze(self, alert):
        """对告警做 AI 分析（占位，当前为空实现）。"""
        return None


class AlertDispatcher(object):
    """告警分发器：组装告警 -> 入队 -> 后台线程发邮件 -> 记录结果/异常。

    cfg 支持的键（均可缺省）：
        smtp_host / smtp_port / smtp_ssl / smtp_starttls
        smtp_user / smtp_password / smtp_from / smtp_to（逗号或分号分隔多收件人）
        alert_file（发送结果/异常记录文件，append-only JSONL）
        alert_max_bytes（记录文件轮转阈值）
        cooldown_sec（同码冷却窗口，0 表示不限流）
        strategy_id
    """

    def __init__(self, cfg, log=None):
        self.cfg = dict(cfg or {})
        self.log = log or (lambda msg: None)
        self.q = queue.Queue()
        self.thread = None
        self._last_sent = {}            # code -> 上次发送时间戳（冷却）
        self._lock = threading.Lock()
        self.ai = AIAdvisor()           # AI 层占位接入点

    # ---- 入队（非阻塞，关键路径安全） ----
    def emit(self, level, code, message, day=None, strategy_id=None, **ctx):
        """触发一条告警：组装并入队。永远不抛异常、不阻塞主循环。"""
        if level not in LEVELS:
            level = "WARNING"
        alert = {
            "ts": _iso_now(),
            "day": day or _day_now(),
            "strategy_id": strategy_id or self.cfg.get("strategy_id", "default"),
            "level": level,
            "code": code,
            "message": message,
            "ctx": ctx,
        }
        try:
            self.q.put_nowait(alert)
        except queue.Full:
            # 极端背压：丢弃也要落一条记录，便于事后发现漏发。
            self._write({"evt": "alert_dropped", **alert})
        return alert

    # ---- 生命周期 ----
    def start(self):
        if self.thread is not None:
            return
        self.thread = threading.Thread(target=self._worker_loop, daemon=True)
        self.thread.start()

    def stop(self, timeout=5.0):
        try:
            self.q.put_nowait(None)     # 退出哨兵
        except queue.Full:
            pass
        if self.thread is not None and self.thread.is_alive():
            self.thread.join(timeout=timeout)

    # ---- 后台线程 ----
    def _worker_loop(self):
        while True:
            item = self.q.get()
            if item is None:            # 退出哨兵
                return
            batch = [item]
            stop = False
            while len(batch) < _ALERT_BATCH_MAX:
                try:
                    nxt = self.q.get_nowait()
                except queue.Empty:
                    break
                if nxt is None:
                    stop = True
                    break
                batch.append(nxt)
            for it in batch:
                self._process(it)
            if stop:
                return

    def _process(self, alert):
        # AI 层占位：预留接入点。当前空实现，即使异常也不影响告警主流程。
        try:
            self.ai.analyze(alert)
        except Exception:
            pass

        code = alert["code"]
        if self._in_cooldown(code):
            delivery = {"ok": False, "skipped": "cooldown", "error": None}
            self._write({"evt": "alert", **alert, "delivery": delivery})
            return

        try:
            ok, error = self._send_mail(alert)
        except Exception as exc:        # 邮件通道整体异常兜底
            ok, error = False, "通道异常: %s" % exc
        delivery = {"ok": ok, "error": error,
                    "to": self._recipients(),
                    "host": (self.cfg.get("smtp_host") or "").strip()}
        if ok:
            self._mark_sent(code)
        self._write({"evt": "alert", **alert, "delivery": delivery})

    # ---- 邮件发送 ----
    def _send_mail(self, alert):
        """发送邮件，返回 (ok, error)。任何异常都转成 (False, 描述)，不外抛。"""
        host = (self.cfg.get("smtp_host") or "").strip()
        recipients = self._recipients()
        if not host:
            return False, "未配置 SMTP 主机（smtp_host 为空）"
        if not recipients:
            return False, "未配置收件人（smtp_to 为空）"

        try:
            port = int(self.cfg.get("smtp_port", 465) or 465)
        except (TypeError, ValueError):
            port = 465
        ssl = str(self.cfg.get("smtp_ssl", "1")) in ("1", "true", "True")
        starttls = str(self.cfg.get("smtp_starttls", "0")) in ("1", "true", "True")
        user = (self.cfg.get("smtp_user") or "").strip()
        password = self.cfg.get("smtp_password") or ""
        sender = (self.cfg.get("smtp_from") or user or "").strip()

        msg = self._build_message(alert, sender, recipients)
        server = None
        try:
            if ssl:
                server = smtplib.SMTP_SSL(host, port, timeout=10)
            else:
                server = smtplib.SMTP(host, port, timeout=10)
                server.ehlo()
                if starttls:
                    server.starttls()
                    server.ehlo()
            if user:
                server.login(user, password)
            server.sendmail(sender, recipients, msg.as_string())
            return True, None
        except Exception as exc:
            return False, "%s: %s" % (type(exc).__name__, exc)
        finally:
            if server is not None:
                try:
                    server.quit()
                except Exception:
                    pass

    def _build_message(self, alert, sender, recipients):
        subject = "[策略告警-%s] %s: %s" % (
            alert["level"], alert["code"], (alert["message"] or "")[:60])
        lines = [
            "时间: %s" % alert["ts"],
            "策略: %s" % alert.get("strategy_id", ""),
            "交易日: %s" % alert.get("day", ""),
            "级别: %s" % alert.get("level", ""),
            "告警码: %s" % alert.get("code", ""),
            "消息: %s" % alert.get("message", ""),
        ]
        ctx = alert.get("ctx") or {}
        if ctx:
            lines.append("上下文:")
            for k, v in ctx.items():
                lines.append("  %s: %s" % (k, v))
        msg = MIMEText("\n".join(lines), "plain", "utf-8")
        msg["Subject"] = Header(subject, "utf-8")
        msg["From"] = formataddr((sender, sender)) if sender else ""
        msg["To"] = ", ".join(recipients)
        return msg

    def _recipients(self):
        raw = str(self.cfg.get("smtp_to") or "")
        return [a.strip() for a in raw.replace(";", ",").split(",") if a.strip()]

    # ---- 冷却限流 ----
    def _cooldown(self):
        try:
            return float(self.cfg.get("cooldown_sec", 300) or 0)
        except (TypeError, ValueError):
            return 300.0

    def _in_cooldown(self, code):
        window = self._cooldown()
        if window <= 0:
            return False
        with self._lock:
            last = self._last_sent.get(code)
            return last is not None and time.time() - last < window

    def _mark_sent(self, code):
        if self._cooldown() <= 0:
            return
        with self._lock:
            self._last_sent[code] = time.time()

    # ---- 记录（append-only JSONL，轮转） ----
    def _write(self, record):
        path = self.cfg.get("alert_file")
        if not path:
            return
        try:
            d = os.path.dirname(path)
            if d and not os.path.isdir(d):
                os.makedirs(d)
            try:
                max_bytes = int(self.cfg.get("alert_max_bytes", 32 * 1024 * 1024))
            except (TypeError, ValueError):
                max_bytes = 32 * 1024 * 1024
            if os.path.isfile(path) and os.path.getsize(path) > max_bytes:
                try:
                    os.replace(path, path + ".1")
                except OSError:
                    pass
            line = json.dumps(record, ensure_ascii=False, default=str)
            with open(path, "a", encoding="utf-8") as f:
                f.write(line + "\n")
                f.flush()
                os.fsync(f.fileno())
        except Exception as exc:
            if self.log:
                self.log("[告警] 记录落盘失败：%s" % exc)
