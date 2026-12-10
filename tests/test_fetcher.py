"""Unit tests for the ingestion fetcher."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from ingestion.fetcher import make_id, match_tickers


def test_make_id_is_stable():
    assert make_id("Apple hits record high") == make_id("Apple hits record high")


def test_make_id_case_insensitive():
    assert make_id("APPLE News") == make_id("apple news")


def test_make_id_differs_for_different_titles():
    assert make_id("headline one") != make_id("headline two")


def test_match_tickers_finds_apple():
    assert "AAPL" in match_tickers("Apple releases new iPhone")


def test_match_tickers_multiple():
    tickers = match_tickers("Apple and Tesla lead market rally")
    assert "AAPL" in tickers and "TSLA" in tickers


def test_match_tickers_no_match():
    assert match_tickers("Local bakery wins award") == []


def test_match_tickers_case_insensitive():
    assert "NVDA" in match_tickers("NVIDIA announces new GPU")

def test_match_tickers_needs_whole_words():
    """Regression: substring matching sent these to AMZN, AAPL and GOOGL."""
    for title in [
        "New tax laws hit retailers",
        "Pineapple exports rise",
        "Primetime TV ratings fall",
        "Subprime loans climb",
        "Banks raise prime rate",
        "Gemini crypto exchange files for IPO",
    ]:
        assert match_tickers(title) == [], title


def test_match_tickers_possessive_and_plural():
    assert match_tickers("Apple's margins improve") == ["AAPL"]
    assert match_tickers("Demand for GPUs stays high") == ["NVDA"]
    assert match_tickers("AWS outage hits airlines") == ["AMZN"]
