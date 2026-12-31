#coding:utf-8
# ============================================================
# 共享内存协议（引擎侧）—— Windows 命名共享内存段
#
# 【为什么不用文件】
#   QMT 内置 Python 沙箱禁止文件读写，基于 open() + mmap(file) 的方案不可用。
#   这里改用 mmap.mmap(-1, size, tagname="...")：
#   映射的是内核分页文件中的匿名命名段，不是磁盘文件，
#   全程不碰 open()/os.path，两端用同一 tagname 即挂到同一块物理内存。
#
# 【三个通道】
#   idxmom_md    QMT -> 引擎   历史回补 + 分钟 bar
#   idxmom_rpt   QMT -> 引擎   委托状态 / 成交 / 持仓 / 账户
#   idxmom_cmd   引擎 -> QMT   订单 / 订阅 / 查询 / 心跳
#
# 【并发前提】
#   每个段只有一个写进程：写者先写载荷再提交 write_seq，
#   读者先读 write_seq 再读载荷。Windows x64 上对齐 8 字节存储是原子的。
#   要支持多写者必须加锁，不要指望"看起来没出问题"。
#
# 【注意】QMT 侧 qmt_adapter.py 内联了同一套布局（不 import 本文件），
#        两边 PROTO_VERSION / MAGIC / 槽位参数必须一致，否则握手时报错。
# ============================================================
import mmap
import json
from numbers import Real
import time
import struct

from etf_mom.project_config import merge_settings, read_config

PROTO_VERSION = 11
MAGIC = b"QMTSHM02"

# ============================================================
# 通道名随机后缀（H2 第一层防护）
# 命名共享内存的 tagname 是 Windows 全局可见的内核对象名，任何本机进程
# 只要知道固定名字就能 attach 上来读行情、甚至往 cmd 塞假订单。加一个
# 在本地配置中设置随机后缀，让"不知道名字就挂不上"。两端（引擎 + QMT 适配器）
# 必须一致：在 config_local.py 修改 ipc.tag_secret 后重新生成适配器。
# 留空则退回无后缀（本地联调）。
# ============================================================
TAG_SECRET = merge_settings({"tag_secret": ""}, read_config()["ipc"], "ipc")["tag_secret"]
if any(not (c.isascii() and (c.isalnum() or c in "_-")) for c in TAG_SECRET):
    raise ValueError("配置的 ipc.tag_secret 只能使用 ASCII 字母、数字、下划线或连字符")
_TAG_SUFFIX = ("_" + TAG_SECRET) if TAG_SECRET else ""

# magic(8s) version(I) slot(I) cap(I) high_water(I) w(q) r(q) drop(q) hb(q)
# v10 在原头部后追加通道代际、写游标代际、读游标代际，均为对齐的 uint64。
_HDR_FMT = "<8sIIIIQQQQQQQQ"
HDR_SIZE = struct.calcsize(_HDR_FMT)      # 88
OFF_HIGH = 20
OFF_W = 24
OFF_R = 32
OFF_DROP = 40
OFF_HB = 48
OFF_GENERATION = 56
OFF_W_GEN = 64
OFF_R_GEN = 72
OFF_PERMIT = 80  # v11 命令通道的可撤销授权，零表示禁止报单

# ------------------------------------------------------------------
# 双账户：ETF 在股票账户、期权在期权账户，是两个独立资金账号，
# 因此必须各跑一个 QMT 适配器、各占一组共享内存通道，互不干扰。
#   profile="stk" -> idxmom_stk_cmd / idxmom_stk_rpt
#   profile="opt" -> idxmom_opt_cmd / idxmom_opt_rpt
#   profile="mkt" -> idxmom_mkt_md / idxmom_mkt_cmd / idxmom_mkt_rpt
#   profile=""    -> 旧的单账户通道名，便于本地联调
#
# 多实例隔离：多个策略实例（不同 strategy_id）共用同一账户时，若都用同一组
# 通道名会互相读到对方的行情/回报。strategy_id 纳入通道名派生，每实例独立
# 通道，避免通道冲突与委托归属混淆。
# ------------------------------------------------------------------
def _sanitize_strategy(sid):
    """把 strategy_id 清理成可安全用作命名共享内存 tagname 的片段。"""
    return "".join(c if c.isalnum() or c in "_-" else "_"
                   for c in str(sid or ""))


def channels(profile="", strategy_id=""):
    sid = _sanitize_strategy(strategy_id)
    suffix = ("_" + sid) if sid else ""
    tag = ("idxmom_%s_" % profile) if profile else "idxmom_"
    rings = {
        "cmd": (tag + "cmd" + suffix + _TAG_SUFFIX, 1024, 512),
        "rpt": (tag + "rpt" + suffix + _TAG_SUFFIX, 1024, 2048),
    }
    if profile not in ("stk", "opt"):
        rings["md"] = (tag + "md" + suffix + _TAG_SUFFIX, 4096, 512)
    return rings


def _now_ms():
    return int(time.time() * 1000)


def contract_identity(code):
    """归一化券商期权市场后缀用于比对，保留委托和快照中的原始编码。"""
    if isinstance(code, str):
        instrument, _, suffix = code.partition(".")
        if len(instrument) == 8 and instrument.isdigit() and suffix in ("SHO", "SZO"):
            return code[:-1]
    return code


def valid_volume_multiple(value):
    if isinstance(value, bool) or not isinstance(value, Real):
        return 0
    try:
        whole = int(value)
    except (ValueError, OverflowError):
        return 0
    return whole if whole > 0 and value == whole else 0


def usable_put_delta(value):
    """认沽 Delta 用于换算张数。绝对值低于 0.01 时无法稳健换算。"""
    if isinstance(value, Real) and not isinstance(value, bool) and -1 <= value <= -0.01:
        return float(value)
    return None


# Windows x64，单写单读。用对齐的原生整数一次读写，避免 pack_into
# 在提交前清零。只用临时视图，避免长期导出缓冲区妨碍 mmap.close()。
def _load64(mm, offset):
    return memoryview(mm)[offset:offset + 8].cast("Q")[0]


def _store64(mm, offset, value):
    memoryview(mm)[offset:offset + 8].cast("Q")[0] = value


def _init_header(mm, slot_size, capacity):
    # 仅创建者换代。相同毫秒内连续重建也不能复用上一代的标识。
    _store64(mm, 0, 0)
    _store64(mm, OFF_GENERATION, _load64(mm, OFF_GENERATION) + 1)
    _store64(mm, OFF_PERMIT, 0)
    _store64(mm, OFF_W_GEN, 0)
    _store64(mm, OFF_R_GEN, 0)
    _store64(mm, OFF_W, 0)
    _store64(mm, OFF_R, 0)
    _store64(mm, OFF_DROP, 0)
    _store64(mm, OFF_HB, _now_ms())
    struct.pack_into("<IIII", mm, 8, PROTO_VERSION, slot_size, capacity, 0)
    _store64(mm, 0, int.from_bytes(MAGIC, "little"))


def _same_generation(mm, generation):
    return mm[:8] == MAGIC and _load64(mm, OFF_GENERATION) == generation


def _cursor(mm, offset, tag, generation):
    # 新一代的游标从零开始。先验证标签，再读取该单写者发布的值。
    return _load64(mm, offset) if _load64(mm, tag) == generation else 0


def _publish_cursor(mm, offset, tag, value, generation):
    # 仅对应的单写者能发布该游标。每代首次先写值，后写标签，读者反序取样。
    # 即使重建恰好发生在检查与写值之间，迟到的旧标签也不会在新一代生效。
    _store64(mm, offset, value)
    if _load64(mm, tag) != generation:
        _store64(mm, tag, generation)
    return _same_generation(mm, generation)


class ShmRing(object):
    """
    单写单读环形队列，落在命名共享内存段上。

    create=True  适配器侧，负责初始化头部；若发现残留段则重置序号。
    create=False 引擎侧，等待适配器把头部写好，最多等 wait 秒。
    """

    def __init__(self, name, slot_size, capacity, create, wait=30.0):
        self.name = name
        self.slot_size = slot_size
        self.capacity = capacity
        self._size = HDR_SIZE + slot_size * capacity
        self._mm = None
        self._bad_slots = 0     # 坏槽计数：载荷长度、JSON 或消息格式非法
        self._open(create, wait)

    def describe(self):
        return "shm:%s" % self.name

    def _open(self, create, wait):
        deadline = time.time() + wait
        while True:
            try:
                mm = mmap.mmap(-1, self._size, tagname=self.name)
            except Exception as e:
                if time.time() > deadline:
                    raise RuntimeError(
                        "无法建立命名共享内存 %s（%s）。若报 tagname 相关错误，"
                        "说明当前解释器禁用了 mmap 命名段，需改用 TCP 通道。"
                        % (self.name, e))
                time.sleep(0.05)
                continue

            hdr = struct.unpack(_HDR_FMT, mm[:HDR_SIZE])

            if hdr[0] == MAGIC:
                if hdr[1] != PROTO_VERSION:
                    mm.close()
                    raise RuntimeError(
                        "协议版本不匹配: 对端=%s 本端=%s，请两端同步更新"
                        % (hdr[1], PROTO_VERSION))
                if hdr[2] != self.slot_size or hdr[3] != self.capacity:
                    mm.close()
                    raise RuntimeError(
                        "布局不一致: 对端 slot=%s cap=%s，本端 %s/%s"
                        % (hdr[2], hdr[3], self.slot_size, self.capacity))
                self._mm = mm
                if create:
                    # 上次进程退出后段可能仍在：清空未读数据，序号归零
                    _init_header(mm, self.slot_size, self.capacity)
                return

            if create:
                _init_header(mm, self.slot_size, self.capacity)
                self._mm = mm
                return

            # 段已建立但头部还是零：对端尚未初始化，或这个段是本进程顺手
            # 创建出来的空壳。关掉句柄继续等。
            mm.close()
            if time.time() > deadline:
                raise RuntimeError(
                    "等待共享内存 %s 就绪超时（适配器未启动？）" % self.name)
            time.sleep(0.02)

    def _cursors(self):
        mm = self._mm
        # 跨进程采样可能跨越一次重建或一次整环读写，异常时重新取样。
        for _ in range(3):
            generation = _load64(mm, OFF_GENERATION)
            r = _cursor(mm, OFF_R, OFF_R_GEN, generation)
            w = _cursor(mm, OFF_W, OFF_W_GEN, generation)
            if generation and 0 <= w - r <= self.capacity and _same_generation(mm, generation):
                return w, r, generation
        return w, r, None

    # ---------------- 写 ----------------
    def push(self, obj, timeout=1.0, reserve=0):
        mm = self._mm
        generation = _load64(mm, OFF_GENERATION)
        payload = json.dumps(obj, ensure_ascii=False,
                             separators=(",", ":")).encode("utf-8")
        if len(payload) > self.slot_size - 4:
            raise ValueError("消息 %d 字节超出槽位上限 %d"
                             % (len(payload), self.slot_size - 4))
        deadline = time.monotonic() + timeout
        while True:
            w, r, current = self._cursors()
            if current is not None and current != generation:
                return False
            if current is not None and w - r < self.capacity - reserve:
                pos = HDR_SIZE + (w % self.capacity) * self.slot_size
                struct.pack_into("<I", mm, pos, len(payload))
                mm[pos + 4:pos + 4 + len(payload)] = payload
                if not _same_generation(mm, generation):
                    return False
                if _cursor(mm, OFF_W, OFF_W_GEN, generation) != w:
                    break
                depth = w - r + 1
                high = memoryview(mm)[OFF_HIGH:OFF_HIGH + 4].cast("I")
                if depth > high[0]:
                    high[0] = depth
                return _publish_cursor(mm, OFF_W, OFF_W_GEN, w + 1, generation)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.001, remaining))
            if time.monotonic() >= deadline:
                break
        if _same_generation(mm, generation):
            self.note_failed_write()
        return False

    def note_failed_write(self):
        _store64(self._mm, OFF_DROP, _load64(self._mm, OFF_DROP) + 1)

    # ---------------- 读 ----------------
    def pop_all(self, limit=None):
        mm = self._mm
        w, r, generation = self._cursors()
        if generation is None or w == r:
            return []
        start = r
        bad_slots = 0
        out = []
        end = w if limit is None else min(w, r + limit)
        while r < end:
            pos = HDR_SIZE + (r % self.capacity) * self.slot_size
            n = struct.unpack_from("<I", mm, pos)[0]
            r += 1
            if n <= 0 or n > self.slot_size - 4:
                bad_slots += 1
                continue
            raw = bytes(mm[pos + 4:pos + 4 + n])
            try:
                msg = json.loads(raw.decode("utf-8"))
            except Exception:
                bad_slots += 1
                continue
            kind = msg.get("t") if isinstance(msg, dict) else None
            if not isinstance(kind, str) or not kind.strip():
                bad_slots += 1
                continue
            out.append(msg)
        # 对端重建时废弃旧批次。读者绝不根据一次异常采样回退读游标。
        current, read, latest = self._cursors()
        if latest != generation or read != start or current < w:
            return []
        if not _publish_cursor(mm, OFF_R, OFF_R_GEN, r, generation):
            return []
        self._bad_slots += bad_slots
        return out

    def permit(self):
        return _load64(self._mm, OFF_PERMIT)

    def set_permit(self, value):
        _store64(self._mm, OFF_PERMIT, value)

    def heartbeat(self):
        _store64(self._mm, OFF_HB, _now_ms())

    def peer_alive(self, max_age_ms=5000):
        hb = _load64(self._mm, OFF_HB)
        return hb > 0 and (_now_ms() - hb) <= max_age_ms

    def stats(self):
        mm = self._mm
        write, read, generation = self._cursors()
        return {
            "generation": generation,
            "cursor_valid": generation is not None,
            "name": self.name,
            "write": write,
            "read": read,
            "depth": write - read if generation is not None else 0,
            "high_water": struct.unpack_from("<I", mm, OFF_HIGH)[0],
            "capacity": self.capacity,
            "dropped": _load64(mm, OFF_DROP),
            "peer_hb": _load64(mm, OFF_HB),
            "bad_slots": self._bad_slots,
        }

    def close(self):
        try:
            if self._mm is not None:
                self._mm.close()
        except Exception:
            pass
        self._mm = None


# ============================================================
# 报文约定（两端必须一致）
# ============================================================
# mkt.cmd: 引擎 -> 行情进程（均附行情 session）
#   {"t":"SUB", "codes":["000905.SH"]}
#   {"t":"UNSUB", "codes":["10000111.SHO"]}  # 回收行情进程中的期权缓存
#   {"t":"HIST_REQ", "request_id":"..."}
#   {"t":"OPTLIST","underlying":"510500.SH","month":"2612","kind":"P","request_id":"..."}
#
# stk.cmd / opt.cmd: 引擎 -> QMT
#   {"t":"ORDER", "oid":"...", "code":"510500.SH", "action":"OPEN_LONG",
#                  "kind":"ETF", "side":"BUY", "qty":100, "price":6.005,
#                  "expires_at":1796610600.0}
#   {"t":"CANCEL", "oid":"...", "profile":"stk"|"opt", "broker_id":"...", "day":"YYYYMMDD", "code":"..."}
#   {"t":"QUERY",  "what":"ORDER", "oid":"...", "profile":"stk"|"opt", "day":"YYYYMMDD",
#                  "broker_id":"...", "code":"..."}
#     核对失踪委托时附带 verify_missing=true、request_id，返回 ORDER_LOOKUP。
#   {"t":"QUERY",  "what":"ACCOUNT"|"POSITION"|"OPEN_ORDERS"|"EOD_TRADES", "request_id":"..."}
#   EOD_TRADES 只用于 eod- 前缀的盘后请求，按 POSITION 格式分片返回 ORDER_ST 和 DEAL。
#   DEAL 可附带 fee 和 fee_source。盘后快照不得分发为成交回调。
#   {"t":"PING"}
#
# mkt.md: 行情进程 -> 引擎（均附行情 session，历史附 request_id/part/total）
#   BAR_UPDATE：只进本地行情库的形成中 OHLCV；BAR_HISTORY：仅补历史的已定稿 OHLCV。
#   HIST_REQ 可带 ranges=[(code, period, start, end, count), ...]，HIST_CAL 分片返回交易日。
#   {"t":"HIST",   "code":"...", "bars":[[ts,o,h,l,c,v], ...]}
#   {"t":"HIST_D", "code":"...", "bars":[[date,o,c], ...]}
#   {"t":"BAR",    "code":"...", "ts":"202512021030", "o":..,"h":..,"l":..,"c":..,"v":..}
#
#   {"t":"QUOTE", "code":"...", "price":0.12, "source_at":1796610600.0, "volume_multiple":10000,
#    "bid_price1":0.1199, "bid_volume1":10, "ask_price1":0.1201, "ask_volume1":8, "price_tick":0.0001}
#   期权 quote 只更新合约乘数时可以省略 price 和 source_at。
#   {"t":"GREEKS", "code":"...", "option_at":1796610600.0, "underlying_at":1796610599.0, "delta":-0.53}
#   GREEKS 中 null 表示该次计算未返回有效的认沽 Delta。
#   {"t":"HIST_DONE", "request_id":"..."}
# mkt.rpt: MARKET_READY、MARKET_HEALTH 和 OPTLIST 分片，均附行情 session。
# stk.rpt / opt.rpt: QMT -> 引擎
#   {"t":"READY", "profile":"stk", "ver":11}
#   ACCOUNT_STATUS 携带账户校验值、状态、来源、采样时间、回调时间和登录代次。
#   ORDER 必须携带 permit、epoch 和 permit_until，CANCEL / QUERY 不需要授权。
#   {"t":"ORDER_ACK", "oid":"..."}
#     ACK 表示 passorder 正常返回，券商状态由 ORDER_ST / DEAL 确认。
#   {"t":"ORDER_ERR", "oid":"...", "msg":"...", "not_sent":true}
#     passorder 抛异常时不带 not_sent，委托进入 UNKNOWN 并按原委托查询。
#   {"t":"ORDER_ST",  "oid":"...", "broker_id":"...", "code":"...",
#                     "status":56, "filled":14, "broker_qty":14, "source":"query"|"callback"}
#   {"t":"ORDER_QUERY_ERR", "oid":"...", "msg":"...", "missing":true}
#   {"t":"ORDER_LOOKUP", "oid":"...", "request_id":"...", "absent":true|false, "found":true|false}
#   拥塞重放的 QUERY、ORDER_ST、DEAL 和 ORDER_REPLAY_DONE 使用同一个 replay_id。
#   {"t":"ORDER_REPLAY_DONE", "oid":"...", "replay_id":"..."}
#   {"t":"CANCEL_RESULT", "oid":"...", "broker_id":"...", "accepted":true, "msg":"..."}
#   {"t":"DEAL",      "oid":"...", "broker_id":"...", "deal_id":"...", "code":"...",
#                     "qty":14, "price":6700.0, "ts":"..."}
#   {"t":"POSITION",  "items":[...], "request_id":"...", "snapshot":"...", "part":0, "total":1}
#     stk 持仓使用 direction。opt 持仓使用 side_flag：0 权利、1 义务、2 备兑、null 未知。
#   {"t":"OPEN_ORDERS", "items":[...], "request_id":"...", "snapshot":"...", "part":0, "total":1}
#   旧备注的委托和成交附带 legacy_tag=true，归属由引擎按完整本地订单号核对。
#   {"t":"OPEN_ORDERS", "request_id":"...", "error":"..."}
#   {"t":"ACCOUNT",   "balance":.., "available":.., "market_value":..}
#   {"t":"PONG",      "ts":..}
