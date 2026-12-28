"""ArcticDB-backed time series cache that records what its source has answered.

Beside a symbol's rows, in the metadata of the same ArcticDB version, sits
``covered``: the closed time spans, bar to bar, that the source has answered
for.  A read serves what is covered and asks the source for the rest.  Nothing
is inferred from the rows, so a missing one is never mistaken for a hole, nor
two distant ones for neighbours.
"""

import datetime
import logging
import threading
import time
from collections.abc import Callable, Iterable
from typing import Any

import pandas as pd

log = logging.getLogger(__name__)

# One write in flight per process, whatever the symbol or library.  A store
# behind an RPC client serves calls one at a time and counts each timeout from
# its submission, so a burst submitted at once expires in the queue.
_WRITE_LOCK = threading.Lock()


# ── spans: closed [lo, hi] pairs of epoch nanoseconds ─────────────


def _merge(spans: Iterable[list[int]]) -> list[list[int]]:
    """*spans* sorted, with those that overlap or adjoin joined."""
    merged: list[list[int]] = []
    for lo, hi in sorted(spans):
        if merged and lo <= merged[-1][1] + 1:
            merged[-1][1] = max(merged[-1][1], hi)
        else:
            merged.append([lo, hi])
    return merged


def _gaps(lo: int, hi: int, covered: list[list[int]]) -> list[tuple[int, int]]:
    """What [*lo*, *hi*] holds outside *covered*, which must be merged.

    A gap includes the covered bars it touches, so the answer to it joins what
    is already there and can revise the bar it starts from.
    """
    gaps = []
    for a, b in covered:
        if b < lo:
            continue
        if a > hi:
            break
        if a > lo:
            gaps.append((lo, a))
        if b >= hi:
            return gaps
        lo = b
    gaps.append((lo, hi))
    return gaps


# ── frames ────────────────────────────────────────────────────────


def _normalize(df: pd.DataFrame, tz: datetime.tzinfo) -> pd.DataFrame:
    """Convert to *tz*, deduplicate (keep last), sort.

    Anything but a tz-aware ``DatetimeIndex`` raises.
    """
    if df.empty:
        return df
    if not isinstance(df.index, pd.DatetimeIndex) or df.index.tz is None:
        raise ValueError(
            f"expected a tz-aware DatetimeIndex, got {type(df.index).__name__}"
            f"[{df.index.dtype}]"
        )
    df = df.set_axis(df.index.tz_convert(tz).as_unit("ns"))
    return df.loc[~df.index.duplicated(keep="last")].sort_index()


def _splice(held: pd.DataFrame, new: pd.DataFrame) -> pd.DataFrame:
    """*new* over *held*, exactly as ArcticDB's ``update`` will store it: the
    whole span of *new* is replaced."""
    if held.empty:
        return new
    before, after = held.index < new.index[0], held.index > new.index[-1]
    return pd.concat([held.loc[before], new, held.loc[after]])


def _known(rows: pd.DataFrame, held: pd.DataFrame, covered: list[list[int]]) -> bool:
    """Whether the store already holds *rows*, unchanged and answered for."""
    if held.empty or _gaps(rows.index[0].value, rows.index[-1].value, covered):
        return False
    return rows.astype(object).equals(held.reindex(rows.index).astype(object))


# ── cache ─────────────────────────────────────────────────────────


class IncrCache:
    """Read-through cache of time series over one ArcticDB library.

    Args:
        library: ArcticDB library, or anything that forwards to one.
        fetch: ``fetch(symbol, start, end) -> DataFrame``: every bar the source
            has from *start* through *end*, both included, on a tz-aware index.
            Bars outside the range are ignored.  Raise when the source fails:
            what lies between the first and last bar returned is taken as
            answered.  What lies outside them is not, so an answer cut short at
            either end heals by itself.
        get_tz: ``get_tz(symbol) -> tzinfo``, the market timezone frames are
            stored and returned in.
        bar_minutes: Bar width in minutes (1440 = daily, stamped at midnight).
        writable: Whether this process may store right now, asked before each
            write.  ArcticDB has no concurrent writers per symbol, so at most
            one process may answer True.
    """

    # An absence older than this is the source's last word; a younger one may
    # only be late.
    SETTLED = pd.Timedelta(days=3)
    # Seconds an absence is remembered for.  In memory only: a source that
    # answered "nothing" by mistake must not be believed for good.
    ABSENT_TTL = 3600
    # Every update adds a segment, and a read opens each segment in its range.
    COMPACT_EVERY = 32

    def __init__(
        self,
        library: Any,
        fetch: Callable[[str, pd.Timestamp, pd.Timestamp], pd.DataFrame],
        *,
        get_tz: Callable[[str], datetime.tzinfo],
        bar_minutes: int = 1440,
        writable: Callable[[], bool] = lambda: True,
    ):
        if bar_minutes <= 0:
            raise ValueError("bar_minutes must be > 0")
        self._lib = library
        self._fetch = fetch
        self._get_tz = get_tz
        self._bar_minutes = bar_minutes
        self._writable = writable
        # symbol -> [(lo, hi, expiry)]: spans the source had nothing for
        self._absent: dict[str, list[tuple[int, int, float]]] = {}

    def get(
        self,
        symbol: str,
        start: datetime.date | datetime.datetime,
        end: datetime.date | datetime.datetime | None = None,
    ) -> pd.DataFrame:
        """Every bar of *symbol* from *start* through *end*, both included.

        A ``date`` means that whole day in the market timezone, a naive
        ``datetime`` is local time, and no *end* means now.  A bar that may
        still be forming is returned but not stored.
        """
        tz = self._get_tz(symbol)
        lo = self._instant(start, tz, datetime.time.min).value
        hi = self._instant(end, tz, datetime.time.max).value
        if lo > hi:
            raise ValueError(f"start {start} is after end {end}")
        # Read before the source is asked: a bar the answer caught half-done stays
        # unfinished, however late the answer lands.
        forming = self._forming(tz)
        try:
            frame, covered = self._read(symbol, lo, hi, tz)
        except Exception:
            log.warning("read error %s, asking the source", symbol, exc_info=True)
            return self._ask(symbol, lo, hi, tz)

        for gap in _gaps(lo, hi, _merge([*covered, *self._absences(symbol)])):
            new = self._ask(symbol, *gap, tz)
            if new.empty:
                continue  # proves nothing: a source can fail quietly
            self._note_absence(symbol, *gap, new)
            final = new.loc[new.index < forming]
            if not final.empty and not _known(final, frame, covered):
                self._store(symbol, final)
            frame = _splice(frame, new)
        return frame

    # ── time ──────────────────────────────────────────────────────

    def _instant(
        self,
        value: datetime.date | datetime.datetime | None,
        tz: datetime.tzinfo,
        clock: datetime.time,
    ) -> pd.Timestamp:
        """*value* in *tz*: a plain date at *clock*, a daily bar at midnight."""
        if value is None:
            ts = pd.Timestamp.now(tz)
        elif isinstance(value, datetime.datetime):
            value = pd.Timestamp(value).to_pydatetime()
            ts = pd.Timestamp(value.astimezone(tz))
        else:
            ts = pd.Timestamp(datetime.datetime.combine(value, clock)).tz_localize(tz)
        return ts.normalize() if self._bar_minutes >= 1440 else ts

    def _forming(self, tz: datetime.tzinfo) -> pd.Timestamp:
        """Bars stamped at or after this may still change."""
        now = pd.Timestamp.now(tz)
        if self._bar_minutes >= 1440:
            return now.normalize()
        return now - pd.Timedelta(minutes=self._bar_minutes)

    # ── source ────────────────────────────────────────────────────

    def _ask(self, symbol: str, lo: int, hi: int, tz: datetime.tzinfo) -> pd.DataFrame:
        start, end = pd.Timestamp(lo, tz=tz), pd.Timestamp(hi, tz=tz)
        log.info("fetch %s %s..%s", symbol, start, end)
        df = _normalize(self._fetch(symbol, start, end), tz)
        return df if df.empty else df.loc[start:end]

    def _note_absence(self, symbol: str, lo: int, hi: int, new: pd.DataFrame) -> None:
        """Remember the ends of [*lo*, *hi*] that *new* does not reach, and forget
        any absence it disproves or that has expired."""
        first, last = new.index[0].value, new.index[-1].value
        now = time.monotonic()
        absent = [
            (a, b, expiry)
            for a, b, expiry in self._absent.get(symbol, ())
            if expiry > now and (b < first or a > last)
        ]
        settled = (pd.Timestamp.now("UTC") - self.SETTLED).value
        for a, b in ((lo, first - 1), (last + 1, hi)):
            if a <= (b := min(b, settled)):
                absent.append((a, b, now + self.ABSENT_TTL))
        self._absent[symbol] = absent

    def _absences(self, symbol: str) -> list[list[int]]:
        now = time.monotonic()
        return [[a, b] for a, b, expiry in self._absent.get(symbol, ()) if expiry > now]

    # ── store ─────────────────────────────────────────────────────

    def _read(
        self, symbol: str, lo: int, hi: int, tz: datetime.tzinfo
    ) -> tuple[pd.DataFrame, list[list[int]]]:
        if not self._lib.has_symbol(symbol):
            return pd.DataFrame(), []
        item = self._lib.read(
            symbol, date_range=(pd.Timestamp(lo, tz=tz), pd.Timestamp(hi, tz=tz))
        )
        return _normalize(item.data, tz), self._covered(item)

    @staticmethod
    def _covered(item: Any) -> list[list[int]]:
        """Rows without the record are nobody's answer, so they cover nothing."""
        return (item.metadata or {}).get("covered", [])

    def _store(self, symbol: str, rows: pd.DataFrame) -> None:
        """Write *rows* and the span they answer for, in the background."""
        if not self._writable():
            return
        span = [rows.index[0].value, rows.index[-1].value]

        def write() -> None:
            try:
                with _WRITE_LOCK:
                    version, covered = 0, []
                    if self._lib.has_symbol(symbol):
                        item = self._lib.read_metadata(symbol)
                        version, covered = item.version, self._covered(item)
                    self._lib.update(
                        symbol,
                        rows,
                        metadata={"covered": _merge([*covered, span])},
                        upsert=True,
                        prune_previous_versions=True,
                    )
                    if version and version % self.COMPACT_EVERY == 0:
                        self._lib.compact_data(symbol, prune_previous_versions=True)
                log.info(
                    "stored %s %s..%s (%d rows)",
                    symbol,
                    rows.index[0],
                    rows.index[-1],
                    len(rows),
                )
            except Exception:
                log.exception("write error %s", symbol)

        threading.Thread(target=write, daemon=True).start()
