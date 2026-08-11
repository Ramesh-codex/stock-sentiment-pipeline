"""FastAPI service exposing sentiment scores and Prometheus metrics."""

import json
import statistics
import os 
import redis
from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse

app = FastAPI(title="Stock Sentiment API")
import os

r = redis.Redis(
    host=os.getenv("REDIS_HOST", "localhost"), port=6379, decode_responses=True
)

TRACKED = ["AAPL", "TSLA", "NVDA", "MSFT", "GOOGL", "AMZN"]


@app.get("/health")
def health():
    try:
        r.ping()
        return {"status": "ok", "redis": "connected"}
    except redis.ConnectionError:
        raise HTTPException(status_code=503, detail="Redis unavailable")


@app.get("/sentiment/{ticker}")
def sentiment(ticker: str, limit: int = 10):
    ticker = ticker.upper()
    if ticker not in TRACKED:
        raise HTTPException(status_code=404, detail=f"Ticker {ticker} not tracked")
    raw = r.zrevrange(f"sentiment:{ticker}", 0, limit - 1)
    items = [json.loads(x) for x in raw]
    if not items:
        return {"ticker": ticker, "headline_count": 0, "aggregate": None, "items": []}
    score = sum(
        (1 if i["label"] == "positive" else -1 if i["label"] == "negative" else 0)
        * i["confidence"]
        for i in items
    ) / len(items)
    return {
        "ticker": ticker,
        "headline_count": len(items),
        "aggregate": round(score, 3),  # -1 (bearish) .. +1 (bullish)
        "items": items,
    }

def get_lag(r: redis.Redis) -> int:
    """True unprocessed count: stream entries not yet delivered+acked by our group."""
    try:
        for g in r.xinfo_groups("headlines"):
            if g["name"] == "sentiment-workers":
                return g.get("lag") or 0
    except redis.ResponseError:
        pass  # stream doesn't exist yet
    return 0
@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    """Prometheus-format metrics."""
    samples = [float(x) for x in r.lrange("metrics:inference_ms", 0, -1)]
    lines = [
        "# HELP sentiment_queue_depth Unprocessed headlines in stream",
        "# TYPE sentiment_queue_depth gauge",
        f"sentiment_queue_depth {get_lag(r)}",
    ]
    if samples:
        qs = statistics.quantiles(samples, n=100)
        lines += [
            "# HELP inference_latency_ms FinBERT inference latency",
            "# TYPE inference_latency_ms summary",
            f'inference_latency_ms{{quantile="0.5"}} {qs[49]:.1f}',
            f'inference_latency_ms{{quantile="0.95"}} {qs[94]:.1f}',
            f'inference_latency_ms{{quantile="0.99"}} {qs[98]:.1f}',
            f"inference_latency_ms_count {len(samples)}",
        ]
    return "\n".join(lines)