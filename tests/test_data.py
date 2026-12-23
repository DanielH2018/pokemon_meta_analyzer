"""Tests for src/data.py."""

from datetime import datetime

import pandas as pd

from src import data


def test_a_week_is_cached_only_after_its_last_day_ends(monkeypatch, tmp_path):
    """A week is fetched on every run until its last day is over."""
    fetches = []

    def stub_fetch(deck_list, start_date, end_date):
        fetches.append((start_date, end_date))
        return pd.DataFrame({"fetch": [len(fetches)]})

    monkeypatch.setattr(data, "fetch_matchup_data", stub_fetch)

    week_start = datetime(2025, 11, 29)
    runs = [
        datetime(2025, 12, 2, 10),  # mid-week
        datetime(2025, 12, 5, 10),  # last day
        datetime(2025, 12, 6, 10),  # after the week
        datetime(2025, 12, 7, 10),  # after the week
    ]

    fetch_numbers = []
    for now in runs:
        start, end, is_current = next(
            data.generate_weekly_slices(week_start, now)
        )
        df = data.get_time_slice_data(start, end, is_current, [], tmp_path)
        fetch_numbers.append(int(df["fetch"].iloc[0]))

    assert fetch_numbers == [1, 2, 3, 3]
