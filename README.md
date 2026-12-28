# arctic-incr-cache

A read-through cache of time series over [ArcticDB](https://arcticdb.io), for a
data source worth asking only once.

Beside each symbol's rows it records which time spans the source has already
**answered**. A read serves what is covered and asks the source for the rest,
and only the rest. Nothing is inferred from the rows themselves, so a missing
bar is never mistaken for a hole, nor two distant bars for neighbours.

## Install

```bash
uv add arctic-incr-cache
```

## Use

```python
import datetime
from zoneinfo import ZoneInfo

import arcticdb
from arctic_incr_cache import IncrCache

library = arcticdb.Arctic("lmdb://data").get_library("ohlcv-1d", create_if_missing=True)

cache = IncrCache(
    library,
    fetch=lambda symbol, start, end: api.daily_bars(symbol, start, end),
    get_tz=lambda symbol: ZoneInfo("America/New_York"),
)

df = cache.get("AAPL", datetime.date(2024, 1, 1), datetime.date(2024, 6, 28))
```

`get(symbol, start, end)` returns every bar from `start` through `end`, both
included, on an index in the symbol's timezone. A `date` means that whole day in
that timezone, a naive `datetime` is local time, and no `end` means now. For
intraday bars pass `bar_minutes`, and give `end` as the last bar's timestamp.

Daily bars are stamped at midnight, so a market whose clock changes at midnight
(Santiago, Havana) raises on those days.

## What `fetch` owes

`fetch(symbol, start, end)` returns every bar the source has in that range, on a
tz-aware index. Extra bars are ignored. **Raise when the source fails.**

What lies between the first and last bar of an answer counts as answered, and is
recorded for good: a gap in there is the source's truth, and is not asked about
again. What lies outside them does not, so an answer cut short at either end
heals by itself.

## What is remembered

| | Kept | Why |
|---|---|---|
| Spans between answered bars | in the store, with the rows | the source said so |
| Nothing there beyond an answer's bars, over 3 days old | in memory, for an hour | a recent listing has no older bars, but a source can also be wrong once |
| Nothing there, younger | not at all | the source may only be late |
| An answer without a single bar | not at all | it cannot be told from a quiet failure |
| A bar still forming | not at all; it is returned | stored, it would shadow the finished one |

Rows without a record, from another writer or an older version of this library,
are covered by nothing: they are asked about on first read and overwritten by
the answer. They still serve if the source has none.

## Writing

Writes run in a daemon thread, one at a time per process. A failed write is
logged and costs a fetch on the next read. A store that cannot be read costs a
fetch too, never the answer.

ArcticDB has no concurrent writers per symbol, so at most one process may store.
Say which with `writable`, a callable asked before each write:

```python
IncrCache(library, fetch, get_tz=..., writable=holds_the_writer_lock)
```

Every `update` adds a segment, so the writer also compacts its own symbol every
32 versions. No maintenance job is needed.

Under gevent, call `monkey.patch_all()` before importing this library; its
thread and lock are then greenlet-aware.

## Forcing a refetch

The store holds nothing the source cannot give again. To drop what is known
about a symbol, delete it: `library.delete("AAPL")`.

## License

MIT
