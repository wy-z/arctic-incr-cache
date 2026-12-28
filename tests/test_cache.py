"""The cache against a real ArcticDB (LMDB) store and a scripted source."""

import datetime
import random
import zoneinfo

import arcticdb
import pandas as pd
import pytest

from arctic_incr_cache import IncrCache
from arctic_incr_cache import cache as cache_mod

NY = zoneinfo.ZoneInfo("America/New_York")
D = datetime.date


class Source:
    """Serves what *index* holds in the asked range, and records every ask."""

    def __init__(self, index: pd.DatetimeIndex):
        self.bars = pd.DataFrame(
            {"c": range(len(index))}, index=index.rename("t"), dtype=float
        )
        self.asks: list[tuple[pd.Timestamp, pd.Timestamp]] = []

    def __call__(self, symbol, start, end):  # noqa: ARG002
        self.asks.append((start, end))
        return self.bars.loc[start:end]

    def asked(self):
        """The asks since the last call, as date pairs."""
        asks, self.asks = self.asks, []
        return [(a.date(), b.date()) for a, b in asks]


def days(start, end) -> pd.DatetimeIndex:
    return pd.bdate_range(start, end, tz=NY)


def freeze(monkeypatch, now: str) -> None:
    class Frozen(pd.Timestamp):
        @classmethod
        def now(cls, tz=None):
            return pd.Timestamp(now, tz=NY).tz_convert(tz)

    monkeypatch.setattr(cache_mod.pd, "Timestamp", Frozen)


@pytest.fixture(autouse=True)
def writes_inline(monkeypatch):
    class Inline:
        def __init__(self, target, daemon):
            assert daemon
            self.start = target

    monkeypatch.setattr(cache_mod.threading, "Thread", Inline)


@pytest.fixture
def lib(tmp_path):
    return arcticdb.Arctic(f"lmdb://{tmp_path}").get_library(
        "bars", create_if_missing=True
    )


@pytest.fixture
def make(lib):
    def _make(source, **kw):
        return IncrCache(lib, source, get_tz=lambda _symbol: NY, **kw)

    return _make


class TestWhatIsAsked:
    def test_a_first_read_asks_once_and_a_repeat_asks_nothing(self, make):
        source = Source(days("2024-01-01", "2024-06-28"))
        cache = make(source)

        first = cache.get("S", D(2024, 3, 1), D(2024, 3, 29))
        again = cache.get("S", D(2024, 3, 1), D(2024, 3, 29))

        assert source.asked() == [(D(2024, 3, 1), D(2024, 3, 29))]
        pd.testing.assert_frame_equal(first, again, check_freq=False)
        assert first.index[0].date() == D(2024, 3, 1) and len(first) == 21

    def test_a_later_end_asks_only_for_the_tail(self, make):
        source = Source(days("2024-01-01", "2024-06-28"))
        cache = make(source)
        cache.get("S", D(2024, 3, 1), D(2024, 3, 29))
        source.asked()

        got = cache.get("S", D(2024, 3, 1), D(2024, 4, 5))

        assert source.asked() == [(D(2024, 3, 29), D(2024, 4, 5))]
        assert len(got) == 26

    def test_a_read_far_from_the_tail_leaves_no_silent_gap(self, make):
        """A one-day read used to be stored as if it adjoined the old tail."""
        source = Source(days("2024-01-01", "2024-12-31"))
        cache = make(source)
        cache.get("S", D(2024, 1, 1), D(2024, 6, 28))
        cache.get("S", D(2024, 8, 30), D(2024, 8, 30))
        source.asked()

        got = cache.get("S", D(2024, 1, 1), D(2024, 8, 30))

        assert source.asked() == [(D(2024, 6, 28), D(2024, 8, 30))]
        assert list(got.index) == list(days("2024-01-01", "2024-08-30"))

    def test_a_start_before_the_first_bar_is_not_asked_again_at_once(self, make):
        """A recent listing: the source has nothing older, however often asked."""
        source = Source(days("2024-05-01", "2024-06-28"))
        cache = make(source)

        cache.get("S", D(2023, 1, 2), D(2024, 6, 28))
        cache.get("S", D(2023, 1, 2), D(2024, 6, 28))
        got = cache.get("S", D(2023, 1, 2), D(2024, 6, 28))

        assert len(source.asked()) == 1
        assert got.index[0].date() == D(2024, 5, 1)

    def test_an_answer_without_a_single_bar_proves_nothing(self, make):
        """A source that fails quietly must not leave a stub behind: the next
        read would get the last days only and take them for the history."""
        source = Source(days("2024-01-01", "2024-06-28"))
        full, source.bars = source.bars, source.bars.iloc[:0]
        cache = make(source)
        assert cache.get("S", D(2024, 1, 1), D(2024, 6, 28)).empty
        source.bars = full

        assert len(cache.get("S", D(2024, 1, 1), D(2024, 6, 28))) == len(full)

    def test_a_bare_empty_frame_is_an_empty_answer(self, make, lib):
        """What an adapter returns for a holiday: no columns, no DatetimeIndex."""
        cache = make(lambda *_: pd.DataFrame())
        assert cache.get("S", D(2024, 7, 4), D(2024, 7, 4)).empty

        lib.write("S", Source(days("2024-07-01", "2024-07-03")).bars)
        assert len(cache.get("S", D(2024, 7, 1), D(2024, 7, 5))) == 3

    def test_a_bar_that_turns_up_ends_its_absence(self, make):
        """Whether or not it could be stored."""
        source = Source(days("2024-03-04", "2024-03-08"))
        full, source.bars = source.bars, source.bars.iloc[:1]
        cache = make(source, writable=lambda: False)
        cache.get("S", D(2024, 3, 4), D(2024, 3, 5))
        source.bars = full

        assert len(cache.get("S", D(2024, 3, 4), D(2024, 3, 8))) == 5
        assert len(cache.get("S", D(2024, 3, 5), D(2024, 3, 5))) == 1

    def test_old_absence_is_asked_again_once_it_expires(self, make, monkeypatch):
        """Absence is remembered, never recorded: the source may have hiccuped."""
        source = Source(days("2024-05-01", "2024-06-28"))
        cache = make(source)
        cache.get("S", D(2024, 1, 1), D(2024, 6, 28))
        source.asked()
        source.bars = Source(days("2024-01-01", "2024-06-28")).bars

        clock = cache_mod.time.monotonic() + IncrCache.ABSENT_TTL + 1
        monkeypatch.setattr(cache_mod.time, "monotonic", lambda: clock)
        got = cache.get("S", D(2024, 1, 1), D(2024, 6, 28))

        assert source.asked() == [(D(2024, 1, 1), D(2024, 5, 1))]
        assert list(got.index) == list(days("2024-01-01", "2024-06-28"))

    def test_a_recent_absence_is_asked_every_time(self, make, monkeypatch):
        """The source is late with yesterday's bar; it must land once it exists."""
        freeze(monkeypatch, "2024-06-28 00:05")
        source = Source(days("2024-06-03", "2024-06-26"))
        cache = make(source)
        cache.get("S", D(2024, 6, 3), D(2024, 6, 27))
        source.bars = Source(days("2024-06-03", "2024-06-27")).bars

        got = cache.get("S", D(2024, 6, 3), D(2024, 6, 27))

        assert got.index[-1].date() == D(2024, 6, 27)

    def test_a_hole_inside_an_answer_is_the_sources_truth(self, make):
        """No refetch loop: what lies between two answered bars was answered."""
        source = Source(
            days("2011-01-03", "2011-03-01").union(days("2021-01-04", "2021-03-01"))
        )
        cache = make(source)
        cache.get("S", D(2011, 1, 3), D(2021, 3, 1))
        cache.get("S", D(2011, 1, 3), D(2021, 3, 1))

        assert len(source.asked()) == 1

    def test_rows_nobody_vouches_for_are_asked_about(self, make, lib):
        """Another writer's rows, or a store from before coverage was recorded."""
        source = Source(days("2024-03-01", "2024-03-29"))
        lib.write("S", source.bars.iloc[::2] + 100)
        cache = make(source)

        got = cache.get("S", D(2024, 3, 1), D(2024, 3, 29))
        cache.get("S", D(2024, 3, 1), D(2024, 3, 29))

        assert len(source.asked()) == 1
        pd.testing.assert_frame_equal(got, source.bars, check_freq=False)

    @pytest.mark.parametrize("seed", range(6))
    def test_any_order_of_reads_answers_like_the_source(self, make, seed):
        rng = random.Random(seed)
        every = days("2024-01-01", "2024-12-31")
        source = Source(pd.DatetimeIndex([day for day in every if rng.random() > 0.1]))
        cache = make(source)

        for _ in range(25):
            a, b = sorted(rng.sample(range(366), 2))
            start = D(2024, 1, 1) + datetime.timedelta(days=a)
            end = D(2024, 1, 1) + datetime.timedelta(days=b)
            got = cache.get("S", start, end)
            want = source.bars.loc[str(start) : str(end)]
            assert list(got.index) == list(want.index)
            assert list(got.get("c", [])) == list(want["c"])


class TestWhatIsStored:
    def test_a_bar_still_forming_is_served_and_not_stored(self, make, lib, monkeypatch):
        freeze(monkeypatch, "2024-06-28 11:00")
        source = Source(days("2024-06-03", "2024-06-28"))

        got = make(source).get("S", D(2024, 6, 3))

        assert got.index[-1].date() == D(2024, 6, 28)
        assert lib.read("S").data.index[-1].date() == D(2024, 6, 27)

    def test_the_last_minute_is_forming_until_its_width_has_passed(
        self, make, lib, monkeypatch
    ):
        freeze(monkeypatch, "2024-06-28 10:00:30")
        source = Source(
            pd.date_range("2024-06-28 09:30", "2024-06-28 10:00", freq="min", tz=NY)
        )

        got = make(source, bar_minutes=1).get("S", D(2024, 6, 28))

        assert got.index[-1] == pd.Timestamp("2024-06-28 10:00", tz=NY)
        assert lib.read("S").data.index[-1] == pd.Timestamp("2024-06-28 09:59", tz=NY)

    def test_a_bar_that_finishes_while_the_source_answers_is_not_stored(
        self, make, lib, monkeypatch
    ):
        """The answer caught it half-done, however late the answer lands."""
        freeze(monkeypatch, "2024-06-28 10:00:30")
        source = Source(
            pd.date_range("2024-06-28 09:30", "2024-06-28 10:00", freq="min", tz=NY)
        )

        def slow(symbol, start, end):
            answer = source(symbol, start, end)
            freeze(monkeypatch, "2024-06-28 10:01:01")
            return answer

        make(slow, bar_minutes=1).get("S", D(2024, 6, 28))

        assert lib.read("S").data.index[-1] == pd.Timestamp("2024-06-28 09:59", tz=NY)

    def test_the_last_answer_of_one_read_is_the_one_stored(self, make, lib):
        """Two gaps share a covered bar, and the source revises it in between."""
        source = Source(days("2024-03-04", "2024-03-06"))
        cache = make(source)
        cache.get("S", D(2024, 3, 5), D(2024, 3, 5))
        prices = iter([110.0, 100.0])

        def revising(symbol, start, end):
            source.bars.loc["2024-03-05", "c"] = next(prices)
            return source(symbol, start, min(end, pd.Timestamp("2024-03-05", tz=NY)))

        source.bars.loc["2024-03-05", "c"] = 100.0
        lib.update(
            "S",
            source.bars.loc["2024-03-05":"2024-03-05"],
            metadata=lib.read_metadata("S").metadata,
        )
        cache._fetch = revising
        got = cache.get("S", D(2024, 3, 4), D(2024, 3, 6))

        assert got.loc["2024-03-05", "c"].item() == 100.0
        assert lib.read("S").data.loc["2024-03-05", "c"].item() == 100.0

    def test_a_revised_tail_bar_replaces_the_stored_one(self, make, lib):
        source = Source(days("2024-03-01", "2024-03-29"))
        cache = make(source)
        cache.get("S", D(2024, 3, 1), D(2024, 3, 15))
        source.bars.loc["2024-03-15", "c"] = -1.0

        got = cache.get("S", D(2024, 3, 1), D(2024, 3, 29))

        assert got.loc["2024-03-15", "c"].item() == -1.0
        assert lib.read("S").data.loc["2024-03-15", "c"].item() == -1.0

    def test_an_answer_with_nothing_new_writes_nothing(self, make, lib, monkeypatch):
        """A weekend poll re-asks past Friday and gets Friday back."""
        freeze(monkeypatch, "2024-06-30 12:00")
        source = Source(days("2024-06-03", "2024-06-28"))
        cache = make(source)
        cache.get("S", D(2024, 6, 3))
        version = lib.read_metadata("S").version

        cache.get("S", D(2024, 6, 3))

        assert lib.read_metadata("S").version == version

    def test_an_empty_answer_leaves_the_stored_rows_serving(self, make, lib):
        source = Source(days("2024-03-01", "2024-03-29"))
        lib.write("S", source.bars)
        source.bars = source.bars.iloc[:0]

        assert len(make(source).get("S", D(2024, 3, 1), D(2024, 3, 29))) == 21

    def test_a_process_that_may_not_write_serves_and_stores_nothing(self, make, lib):
        source = Source(days("2024-03-01", "2024-03-29"))
        cache = make(source, writable=lambda: False)

        assert len(cache.get("S", D(2024, 3, 1), D(2024, 3, 29))) == 21
        assert not lib.has_symbol("S")

    def test_what_was_not_stored_is_asked_again_in_full(self, make):
        """Remembered absence must never stand in for rows that were not kept."""
        source = Source(days("2024-03-04", "2024-03-29"))
        cache = make(source, writable=lambda: False)
        cache.get("S", D(2024, 2, 1), D(2024, 3, 29))

        assert len(cache.get("S", D(2024, 2, 1), D(2024, 3, 4))) == 1
        assert len(cache.get("S", D(2024, 2, 1), D(2024, 3, 29))) == 20

    def test_the_writer_keeps_its_own_symbol_compact(self, make, lib, monkeypatch):
        monkeypatch.setattr(IncrCache, "COMPACT_EVERY", 8)
        source = Source(days("2024-01-01", "2024-03-29"))
        cache = make(source)
        for day in source.bars.index:
            cache.get("S", D(2024, 1, 1), day)

        assert lib.compact_data_explain_plan("S").num_row_slices_before <= 8
        source.asked()
        cache.get("S", D(2024, 1, 1), D(2024, 3, 29))
        assert source.asked() == []  # compaction kept the coverage


class TestFailures:
    def test_a_source_error_reaches_the_caller(self, make, lib):
        def broken(*_):
            raise TimeoutError("source")

        with pytest.raises(TimeoutError):
            make(broken).get("S", D(2024, 3, 1), D(2024, 3, 29))
        assert not lib.has_symbol("S")

    def test_an_unreadable_store_costs_a_fetch_not_the_answer(self, make, lib):
        source = Source(days("2024-03-01", "2024-03-29"))
        cache = make(source)

        class Dead:
            def __getattr__(self, name):
                raise RuntimeError(f"store down: {name}")

        cache._lib = Dead()

        assert len(cache.get("S", D(2024, 3, 1), D(2024, 3, 29))) == 21
        assert not lib.has_symbol("S")

    def test_a_failed_write_is_asked_again(self, make, lib, monkeypatch):
        source = Source(days("2024-03-01", "2024-03-29"))
        cache = make(source)
        with monkeypatch.context() as m:
            m.setattr(type(lib), "update", lambda *_a, **_k: 1 / 0)
            assert len(cache.get("S", D(2024, 3, 1), D(2024, 3, 29))) == 21

        cache.get("S", D(2024, 3, 1), D(2024, 3, 29))

        assert len(source.asked()) == 2

    def test_a_start_past_the_end_raises(self, make):
        with pytest.raises(ValueError, match="after"):
            make(Source(days("2024-03-01", "2024-03-29"))).get(
                "S", D(2024, 3, 29), D(2024, 3, 1)
            )

    @pytest.mark.parametrize(
        "index", [pd.RangeIndex(3), pd.date_range("2024-03-01", periods=3)]
    )
    def test_a_frame_without_an_aware_index_raises(self, make, index):
        with pytest.raises(ValueError, match="tz-aware"):
            make(lambda *_: pd.DataFrame({"c": [1.0, 2.0, 3.0]}, index=index)).get(
                "S", D(2024, 3, 1), D(2024, 3, 29)
            )


class TestTime:
    def test_a_frame_in_another_zone_is_converted_sorted_and_deduplicated(
        self, make, lib
    ):
        index = days("2024-03-01", "2024-03-06").tz_convert("UTC")[[2, 0, 1, 1]]
        frame = pd.DataFrame({"c": [3.0, 1.0, 9.0, 2.0]}, index=index.rename("t"))

        got = make(lambda *_: frame).get("S", D(2024, 3, 1), D(2024, 3, 5))

        assert list(got["c"]) == [1.0, 2.0, 3.0]
        assert str(got.index.tz) == str(lib.read("S").data.index.tz) == str(NY)

    def test_an_intraday_date_end_reaches_the_end_of_that_day(self, make):
        index = pd.date_range("2024-03-01", "2024-03-03", freq="5min", tz=NY)

        got = make(Source(index), bar_minutes=5).get("S", D(2024, 3, 1), D(2024, 3, 1))

        assert got.index[0] == index[0]
        assert got.index[-1] == pd.Timestamp("2024-03-01 23:55", tz=NY)

    def test_a_naive_datetime_is_local_time(self, make):
        index = pd.date_range("2024-03-01", "2024-03-02", freq="5min", tz=NY)
        local = index[100].to_pydatetime().astimezone().replace(tzinfo=None)

        got = make(Source(index), bar_minutes=5).get("S", local, local)

        assert list(got.index) == [index[100]]

    def test_one_session_across_a_clock_change(self, make):
        """Spring forward: the session the consumers read is an hour shorter."""
        index = pd.date_range("2024-03-09 20:00", "2024-03-10 19:59", freq="min", tz=NY)
        source = Source(index)
        cache = make(source, bar_minutes=1)

        cache.get("S", index[0], index[-1])
        got = cache.get("S", index[0], index[-1])

        assert len(got) == 23 * 60 and len(source.asked()) == 1
