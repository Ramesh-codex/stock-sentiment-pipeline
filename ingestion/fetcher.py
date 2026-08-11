"""Fetches financial news headlines from free RSS feeds."""

import time
import hashlib

import feedparser

# Free financial news RSS feeds - no API keys needed
FEEDS = {
    "yahoo_finance": "https://finance.yahoo.com/news/rssindex",
    "cnbc_markets": "https://www.cnbc.com/id/20910258/device/rss/rss.html",
    "marketwatch": "https://feeds.content.dowjones.io/public/rss/mw_topstories",
}

# Tickers we track and keywords that map headlines to them
TICKER_KEYWORDS = {
    "AAPL": ["apple", "iphone", "tim cook"],
    "TSLA": ["tesla", "elon musk", "cybertruck"],
    "NVDA": ["nvidia", "jensen huang", "gpu"],
    "MSFT": ["microsoft", "azure", "copilot"],
    "GOOGL": ["google", "alphabet", "gemini"],
    "AMZN": ["amazon", "aws", "prime"],
}


def make_id(title: str) -> str:
    """Stable ID so the same headline isn't processed twice."""
    return hashlib.sha256(title.lower().encode()).hexdigest()[:16]


def match_tickers(title: str) -> list[str]:
    """Return tickers whose keywords appear in the headline."""
    lower = title.lower()
    return [
        ticker
        for ticker, words in TICKER_KEYWORDS.items()
        if any(w in lower for w in words)
    ]


def fetch_headlines() -> list[dict]:
    """Fetch all feeds, return headlines tagged with tickers."""
    items = []
    for source, url in FEEDS.items():
        parsed = feedparser.parse(url)
        for entry in parsed.entries:
            title = entry.get("title", "").strip()
            if not title:
                continue
            tickers = match_tickers(title)
            if not tickers:
                continue  # skip headlines about companies we don't track
            items.append({
                "id": make_id(title),
                "title": title,
                "source": source,
                "tickers": tickers,
                "fetched_at": time.time(),
            })
    return items


if __name__ == "__main__":
    headlines = fetch_headlines()
    print(f"Fetched {len(headlines)} relevant headlines")
    for h in headlines[:10]:
        print(f"  [{','.join(h['tickers'])}] {h['title']}")