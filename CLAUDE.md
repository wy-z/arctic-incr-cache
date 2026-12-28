# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What This Is

A read-through time series cache over ArcticDB, for daily and intraday bars.
README.md is the contract; this file is why it is that way.

## Commands

```bash
uv sync --group dev
uv run pytest                                # real ArcticDB on a temp LMDB, ~7s
uv run pytest tests/test_cache.py::TestWhatIsAsked
uv run ruff check src tests && uv run ruff format --check src tests
uv run pyright --level error .
```

## Architecture

One module, `src/arctic_incr_cache/cache.py`, one public class, `IncrCache`.
`get()` is the whole flow: read rows and `covered` in one call → `_gaps` →
ask the source for each gap → `_splice` it in → `_store` it in the background.

- **`covered` is the only truth about completeness.** It lives in the metadata
  of the ArcticDB version that holds the rows, so the two cannot disagree.
  Versions before 0.2 inferred it (bar counts, density, a floor with a TTL
  ladder, an `is_holey` calendar hook) and served 44 missing trading days as
  adjacent bars. Do not add a heuristic back beside it.
- **Only spans between returned bars are recorded.** Truncation happens at the
  ends of an answer (paging, a session leg that failed), and the ends are never
  vouched for. Absence at an end is remembered in memory for an hour, and only
  once it is three days old. An answer with no bar at all proves nothing: a
  throttled source can answer empty, and remembering that once would serve the
  last three days as the whole history.
- **`_splice` mirrors `update`**, which replaces the whole span of the frame it
  is given. What a caller sees is what the store will hold.
- **Writes re-read `covered` under the lock** and add only the span they wrote,
  each a complete answer, so overlapping reads cannot erase each other's record.
- **An `update` without metadata wipes `covered`.** Harmless by design: no record
  means ask again.
- **The writer compacts.** It is the only process that may, since ArcticDB has no
  concurrent writers. It is also all the upkeep a store needs, so no
  separate maintenance job has to run beside it.

Validating prices is not this library's business, and neither is a source that
rebases its history: keep such a series out, or give it one share basis first.
