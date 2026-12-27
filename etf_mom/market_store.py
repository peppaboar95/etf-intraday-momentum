"""SQLite 行情缓存。行情可回补，交易状态仍使用独立的持久化流程。"""

from dataclasses import dataclass
from datetime import date, time as wall_time, timedelta
from math import isfinite
from pathlib import Path
from queue import SimpleQueue
import sqlite3
import threading


SOURCE = "tqsdk"
MINUTE_ENDS = tuple(
    f"{minute // 60:02d}{minute % 60:02d}"
    for start, stop in ((571, 690), (781, 900))
    for minute in range(start, stop + 1)
)
TAILS = ("1130", "1500")
SERIAL_LIMIT = 10_000
# 滚动序列还需容纳当日及 history_ranges 的两根余量。
MAX_MINUTE_DAYS = (SERIAL_LIMIT - 2) // len(MINUTE_ENDS) - 1


@dataclass(frozen=True)
class Bar:
    code: str
    period: int
    end: str
    values: tuple
    quality: int  # 0 形成中，1 旧缓存，2 TqSdk 定稿
    received: float = 0.0

    @property
    def key(self):
        return self.code, self.period, self.end

    @property
    def day(self):
        return self.end[:8]

    @property
    def version(self):
        return self.quality, self.received


def parse_bar(code, period, row, quality, received=0.0):
    if not isinstance(row, (list, tuple)) or len(row) not in ((6,) if period == 60 else (3, 6)):
        return None
    stamp, *values = row
    if (not isinstance(stamp, str) or len(stamp) != (12 if period == 60 else 8)
            or period not in (60, 86400)):
        return None
    try:
        date.fromisoformat(stamp[:8])
        values = tuple(map(float, values))
    except (TypeError, ValueError, OverflowError):
        return None
    if period == 60 and stamp[8:] not in MINUTE_ENDS:
        return None
    if any(not isfinite(p) or p <= 0 for p in (values[:-1] if len(values) == 5 else values)):
        return None
    if len(values) == 5 and (not isfinite(values[-1]) or values[-1] < 0):
        return None
    if len(values) == 2:
        values = (values[0], None, None, values[1], None)
    return Bar(code, period, stamp if period == 60 else stamp + "1500", values, quality, received)


def retention_limits(config):
    for key in ("lookback_days", "min_hist_days"):
        value = config.get(key)
        if type(value) is not int or not 1 <= value <= MAX_MINUTE_DAYS:
            raise ValueError(f"{key} 必须为 1 至 {MAX_MINUTE_DAYS} 的整数（分钟线滚动窗口上限 {SERIAL_LIMIT} 根）")
    return {60: max(config["lookback_days"], config["min_hist_days"]),
            86400: max(config["stop_rate_n"], 20)}


def retention_floor(recent, effective, limit):
    """近期交易日内存在缺口时，仍保留已有的较早有效样本。"""
    effective = sorted(set(effective))
    if len(effective) < limit:
        return ""
    recent = sorted(set(recent))
    return min(effective[-limit], recent[-limit]) if len(recent) >= limit else effective[-limit]


def cleanup_day(now, trading_days, latest_closed):
    """收盘后清理；漏跑时在下次非交易时段补做。"""
    day = now.strftime("%Y%m%d")
    clock = now.time()
    possible_trade = day in trading_days or (day > max(trading_days, default="") and now.weekday() < 5)
    if possible_trade and (wall_time(9, 15) <= clock < wall_time(11, 30)
                           or wall_time(13) <= clock < wall_time(15, 30)):
        return ""
    closed = sorted(d for d in trading_days if d < day or d == day and clock >= wall_time(15, 30))
    return max(closed[-1], latest_closed) if closed else latest_closed


def history_ranges(now, codes, limits, calendar, minutes, daily, floors=None):
    """压缩缺口为每序列一个范围，滚动窗口长度由缺口距当前的交易日数决定。"""
    today = now.strftime("%Y%m%d")
    upper = (now - timedelta(seconds=120)).strftime("%Y%m%d%H%M")
    cutoff = now.strftime("%H%M")
    known = sorted(set(day for day in calendar if day < today))
    floors = floors or {}
    ranges = []
    for code in codes:
        observed = minutes.get(code, {})
        today_trading = today in calendar or today in observed
        for period, limit in limits.items():
            dates = known or sorted(d for d in (observed if period == 60 else daily.get(code, {})) if d < today)
            target = dates[-limit:]
            missing = []
            if period == 60:
                for day in target + ([today] if today_trading or not calendar else []):
                    if day == today and upper[:8] != day:
                        continue
                    stamps = {r[0] for r in observed.get(day, ())}
                    missing.extend(day + end for end in MINUTE_ENDS if day + end <= upper
                                   and (day != today or end not in TAILS or today_trading
                                        and cutoff >= ("1132" if end == "1130" else "1530"))
                                   and day + end not in stamps)
            else:
                candidates = target + ([today] if today_trading and cutoff >= "1530" else [])
                missing.extend(day for day in candidates if day not in daily.get(code, {}))
            if len(target) < limit:
                fallback = (now.date() - timedelta(days=2 * limit + 15)).strftime("%Y%m%d")
                missing.append(fallback + ("0931" if period == 60 else ""))
            floor = floors.get((code, period), "")
            missing = [stamp for stamp in missing if stamp[:8] >= floor]
            if not missing:
                continue
            first = min(missing)
            distance = sum(d >= first[:8] for d in dates)
            if len(target) < limit or not known:
                distance = max(distance, limit + 5) if first[:8] not in dates else distance
            count = (distance + 1) * (240 if period == 60 else 1) + 2
            if period == 60 and first[:8] == today:
                count = min(count, 512)
            end = max(missing)
            if len(target) < limit:
                end = upper if period == 60 else max(end, (now.date() - timedelta(days=1)).strftime("%Y%m%d"))
            ranges.append([code, period, first, end, min(count, SERIAL_LIMIT)])
    return ranges


_UPSERT = """
    INSERT INTO bars VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(source, code, period, end_time) DO UPDATE SET
        open=excluded.open, high=coalesce(excluded.high, bars.high),
        low=coalesce(excluded.low, bars.low), close=excluded.close,
        volume=coalesce(excluded.volume, bars.volume), quality=excluded.quality,
        received=excluded.received
    WHERE excluded.quality > bars.quality OR
        (excluded.quality = bars.quality AND excluded.received > bars.received) OR
        (excluded.quality = bars.quality AND excluded.received = bars.received AND
         (excluded.open, coalesce(excluded.high, bars.high), coalesce(excluded.low, bars.low),
          excluded.close, coalesce(excluded.volume, bars.volume))
         IS NOT (bars.open, bars.high, bars.low, bars.close, bars.volume))
"""


class Store:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=0.15)
        try:
            db.execute("PRAGMA auto_vacuum=INCREMENTAL")
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS bars(
                    source TEXT, code TEXT, period INTEGER, end_time TEXT,
                    open REAL NOT NULL, high REAL, low REAL, close REAL NOT NULL, volume REAL,
                    quality INTEGER NOT NULL, received REAL NOT NULL,
                    PRIMARY KEY (source, code, period, end_time)
                ) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS coverage(
                    code TEXT, period INTEGER, day TEXT, bars INTEGER,
                    PRIMARY KEY (code, period, day)
                ) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS calendar(day TEXT PRIMARY KEY);
                CREATE TABLE IF NOT EXISTS floors(code TEXT, period INTEGER, day TEXT,
                    PRIMARY KEY(code, period)) WITHOUT ROWID;
                CREATE VIEW IF NOT EXISTS candles AS
                    SELECT source, code, period, end_time, open, high, low, close, volume,
                           CASE WHEN quality=0 THEN 'forming' ELSE 'final' END AS status,
                           received
                    FROM bars;
            """)
            return db
        except Exception:
            db.close()
            raise

    def write(self, db, bars=(), calendar=(), import_legacy=False):
        floors = {(c, p): d for c, p, d in db.execute("SELECT code, period, day FROM floors")}
        rows = [b for b in bars if b.day >= floors.get((b.code, b.period), "")]
        with db:
            db.executemany(_UPSERT, [(SOURCE, *b.key, *b.values, b.quality, b.received) for b in rows])
            db.executemany("INSERT OR IGNORE INTO calendar VALUES(?)", ((d,) for d in calendar))
            for code, period, day in {(b.code, b.period, b.day) for b in rows if b.quality}:
                db.execute("""
                    INSERT INTO coverage
                    SELECT ?, ?, ?, count(*) FROM bars
                    WHERE source=? AND code=? AND period=? AND end_time BETWEEN ? AND ? AND quality>0
                    ON CONFLICT(code, period, day) DO UPDATE SET bars=excluded.bars
                """, (code, period, day, SOURCE, code, period, day, day + "9999"))
            if import_legacy:
                db.execute("INSERT OR REPLACE INTO meta VALUES('legacy_imported', '1')")

    @staticmethod
    def load(db, codes):
        bars = (Bar(c, p, end, tuple(values), quality, received) for c, p, end, quality, received, *values
                in db.execute("""SELECT code, period, end_time, quality, received, open, high, low, close, volume
                                  FROM bars WHERE source=? AND quality>0 ORDER BY end_time""", (SOURCE,)))
        return ([b for b in bars if b.code in codes],
                [d for d, in db.execute("SELECT day FROM calendar ORDER BY day")],
                dict(db.execute("SELECT key, value FROM meta")))

    def prune(self, db, day, floors):
        previous = db.execute("SELECT value FROM meta WHERE key='cleanup_day'").fetchone()
        if previous and previous[0] >= day:
            return None
        removed = 0
        for (code, period), floor in floors.items():
            if not floor:
                continue
            with db:
                db.execute("INSERT OR REPLACE INTO floors VALUES(?,?,?)", (code, period, floor))
            while True:
                with db:
                    count = db.execute("""
                        DELETE FROM bars WHERE source=? AND code=? AND period=? AND end_time IN (
                          SELECT end_time FROM bars WHERE source=? AND code=? AND period=?
                          AND end_time<? LIMIT 512)
                    """, (SOURCE, code, period, SOURCE, code, period, floor)).rowcount
                    db.execute("DELETE FROM coverage WHERE code=? AND period=? AND day<?", (code, period, floor))
                removed += count
                if count < 512:
                    break
        with db:
            db.execute("INSERT OR REPLACE INTO meta VALUES('cleanup_day', ?)", (day,))
        return removed

    @staticmethod
    def set_limits(db, limits):
        with db:
            for period, limit in limits.items():
                key = "keep_" + str(period)
                previous = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
                if previous and int(previous[0]) != limit:
                    db.execute("DELETE FROM meta WHERE key='cleanup_day'")
                    if int(previous[0]) < limit:
                        db.execute("DELETE FROM floors WHERE period=?", (period,))
                db.execute("INSERT OR REPLACE INTO meta VALUES(?,?)", (key, str(limit)))
        return {(c, p): d for c, p, d in db.execute("SELECT code, period, day FROM floors")}

    def reclaim(self, db):
        try:
            db.execute("PRAGMA busy_timeout=0")
            _, pages, copied = db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
            if copied < pages:
                return False
            db.execute("PRAGMA incremental_vacuum(256)").fetchall()
            busy, _, _ = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            return not busy and db.execute("PRAGMA freelist_count").fetchone()[0] == 0
        finally:
            db.execute("PRAGMA busy_timeout=150")

    def sizes(self):
        return tuple(p.stat().st_size if p.exists() else 0
                     for p in (self.path, Path(str(self.path) + "-wal")))


class Writer:
    """单连接、单写线程。形成中行在等待区按键合并。"""

    def __init__(self, store, interval=1.0):
        self.store = store
        self.interval = interval
        self.condition = threading.Condition()
        self.pending = {}
        self.jobs = []
        self.results = SimpleQueue()
        self.closing = False
        self.thread = threading.Thread(target=self._run, name="sqlite-market", daemon=True)
        self.thread.start()

    def put(self, bar):
        with self.condition:
            previous = self.pending.get(bar.key)
            if previous is None and len(self.pending) >= 2048:
                return False
            if previous is None or bar.version >= previous.version:
                self.pending[bar.key] = bar
            return True

    def submit(self, kind, payload):
        with self.condition:
            if len(self.jobs) >= 4:
                return False
            self.jobs.append((kind, payload))
            self.condition.notify()
            return True

    def close(self, timeout=5.0):
        self.stop()
        self.thread.join(timeout)
        return not self.thread.is_alive()

    def stop(self):
        with self.condition:
            self.closing = True
            self.condition.notify()

    def _run(self):
        db = None
        try:
            while True:
                with self.condition:
                    self.condition.wait_for(lambda: self.jobs or self.closing, self.interval)
                    if not self.jobs and not self.pending:
                        if not self.closing:
                            continue
                        return
                    job = self.jobs.pop(0) if self.jobs else None
                    rows, self.pending = tuple(self.pending.values()), {}
                try:
                    if db is None:
                        db = self.store.connect()
                    if rows:
                        self.store.write(db, rows)
                    if job:
                        kind, payload = job
                        if kind == "history":
                            token, bars, calendar = payload
                            self.store.write(db, bars, calendar)
                            self.results.put(("history", token, bars, calendar))
                        elif kind == "prune":
                            day, floors = payload
                            removed = self.store.prune(db, day, floors)
                            reclaimed = self.store.reclaim(db)
                            count = db.execute("SELECT count(*) FROM bars").fetchone()[0]
                            self.results.put(("pruned", day, removed, reclaimed, count, self.store.sizes(), floors))
                except (OSError, sqlite3.Error) as exc:
                    self.results.put(("failed", job, str(exc), rows))
                    if db is not None:
                        db.close()
                        db = None
        finally:
            if db is not None:
                db.close()
