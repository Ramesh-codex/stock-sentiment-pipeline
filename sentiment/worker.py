"""Consumes headlines from Redis and scores them with FinBERT."""

import json
import time
import os
import redis
from transformers import pipeline

STREAM = "headlines"
GROUP = "sentiment-workers"
CONSUMER = "worker-1"
RESULTS_KEY = "sentiment:results"  # sorted set per ticker below
LATENCY_KEY = "metrics:inference_ms"



def get_client() -> redis.Redis:
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"), port=6379, decode_responses=True
    )


def ensure_group(r: redis.Redis):
    """Create the consumer group if it doesn't exist yet."""
    try:
        r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise  # group already exists is fine; anything else is not


def load_model():
    print("Loading FinBERT model (first run downloads ~440 MB)...")
    clf = pipeline(
        "text-classification",
        model="ProsusAI/finbert",
        device=-1,  # CPU
    )
    print("Model loaded.")
    return clf


def score_headline(clf, item: dict) -> dict:
    start = time.perf_counter()
    result = clf(item["title"])[0]  # {'label': 'positive', 'score': 0.93}
    elapsed_ms = (time.perf_counter() - start) * 1000
    return {
        "id": item["id"],
        "title": item["title"],
        "tickers": item["tickers"],
        "label": result["label"],
        "confidence": round(result["score"], 4),
        "inference_ms": round(elapsed_ms, 1),
        "scored_at": time.time(),
    }


def store_result(r: redis.Redis, scored: dict):
    payload = json.dumps(scored)
    for ticker in scored["tickers"]:
        # newest results first, per ticker
        r.zadd(f"sentiment:{ticker}", {payload: scored["scored_at"]})
    r.lpush(LATENCY_KEY, scored["inference_ms"])
    r.ltrim(LATENCY_KEY, 0, 999)  # keep last 1000 latency samples


def main():
    r = get_client()
    ensure_group(r)
    clf = load_model()
    print("Worker started. Waiting for headlines. Ctrl+C to stop.")
    while True:
        resp = r.xreadgroup(GROUP, CONSUMER, {STREAM: ">"}, count=1, block=5000)
        if not resp:
            continue  # nothing new in the last 5s, poll again
        _, messages = resp[0]
        for msg_id, fields in messages:
            item = json.loads(fields["data"])
            scored = score_headline(clf, item)
            store_result(r, scored)
            r.xack(STREAM, GROUP, msg_id)
            print(
                f"[{scored['label']:>8} {scored['confidence']:.2f}] "
                f"({scored['inference_ms']:.0f}ms) {scored['title'][:70]}"
            )


if __name__ == "__main__":
    main()