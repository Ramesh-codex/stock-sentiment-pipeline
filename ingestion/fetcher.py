"""Fetches financial news headlines from free RSS feeds."""

import hashlib
import re
import time

import feedparser

# Free financial news RSS feeds - no API keys needed
FEEDS = {
    "yahoo_finance": "https://finance.yahoo.com/news/rssindex",
    "cnbc_markets": "https://www.cnbc.com/id/20910258/device/rss/rss.html",
    "marketwatch": "https://feeds.content.dowjones.io/public/rss/mw_topstories",
}

# Tickers we track and keywords that map headlines to them. Matched as whole
# words, so "laws" is not AWS. Avoid words that are ambiguous on their own
# ("prime" rate, "gemini" the crypto exchange): the company name covers those.
TICKER_KEYWORDS = {
    "AAPL": ["apple", "iphone", "iphones", "tim cook"],
    "TSLA": ["tesla", "elon musk", "cybertruck", "cybertrucks"],
    "NVDA": ["nvidia", "jensen huang", "gpu", "gpus"],
    "MSFT": ["microsoft", "azure", "copilot"],
    "GOOGL": ["google", "alphabet"],
    "AMZN": ["amazon", "aws"],
}

TICKER_PATTERNS = {
    ticker: re.compile(r"\b(?:" + "|".join(map(re.escape, words)) + r")\b", re.IGNORECASE)
    for ticker, words in TICKER_KEYWORDS.items()
}


def make_id(title: str) -> str:
    """Stable ID so the same headline isn't processed twice."""
    return hashlib.sha256(title.lower().encode()).hexdigest()[:16]


def match_tickers(title: str) -> list[str]:
    """Return tickers whose keywords appear in the headline as whole words."""
    return [t for t, pattern in TICKER_PATTERNS.items() if pattern.search(title)]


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
