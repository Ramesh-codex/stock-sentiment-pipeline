"""Consumes headlines from Redis and scores them with FinBERT."""

import json
import os
import socket
import time

import redis

STREAM = "headlines"
GROUP = "sentiment-workers"
CONSUMER = os.getenv("CONSUMER_NAME", socket.gethostname())  # unique per replica
DEAD_STREAM = "headlines:dead"
CLAIM_IDLE_MS = 60_000  # a message unacked this long belongs to a crashed worker
MAX_DELIVERIES = 3  # then it goes to DEAD_STREAM instead of crash-looping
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
    from transformers import pipeline  # heavy import; not needed by the tests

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


def store_result(r: redis.Redis, scored: dict, msg_id: str):
    """Save the result and ack in one transaction, so a crash cannot split them."""
    payload = json.dumps(scored)
    tx = r.pipeline(transaction=True)
    for ticker in scored["tickers"]:
        # newest results first, per ticker
        tx.zadd(f"sentiment:{ticker}", {payload: scored["scored_at"]})
    tx.lpush(LATENCY_KEY, scored["inference_ms"])
    tx.ltrim(LATENCY_KEY, 0, 999)  # keep last 1000 latency samples
    tx.xack(STREAM, GROUP, msg_id)
    tx.execute()


def bury(r: redis.Redis, msg_id: str, fields: dict, reason: str):
    """Move a message we cannot process to the dead-letter stream."""
    tx = r.pipeline(transaction=True)
    tx.xadd(DEAD_STREAM, {"data": fields.get("data", ""), "reason": reason, "source_id": msg_id})
    tx.xack(STREAM, GROUP, msg_id)
    tx.execute()
    print(f"[    dead] {msg_id}: {reason}")


def process(r: redis.Redis, clf, msg_id: str, fields: dict):
    try:
        item = json.loads(fields["data"])
        scored = score_headline(clf, item)
    except (KeyError, TypeError, ValueError) as e:
        bury(r, msg_id, fields, f"{type(e).__name__}: {e}")
        return
    store_result(r, scored, msg_id)
    print(
        f"[{scored['label']:>8} {scored['confidence']:.2f}] "
        f"({scored['inference_ms']:.0f}ms) {scored['title'][:70]}"
    )


def recover(r: redis.Redis, clf) -> int:
    """Take over messages a crashed worker read but never acked.

    XREADGROUP with ">" only returns new messages, so without this a headline
    being scored during a crash would stay pending forever.
    """
    recovered = 0
    while True:
        # One at a time: claiming resets the idle clock, so a slow batch could
        # otherwise be claimed again by another worker.
        claimed = r.xautoclaim(STREAM, GROUP, CONSUMER, CLAIM_IDLE_MS, "0-0", count=1)[1]
        if not claimed:
            return recovered
        msg_id, fields = claimed[0]
        info = r.xpending_range(STREAM, GROUP, msg_id, msg_id, 1)
        if info and info[0]["times_delivered"] > MAX_DELIVERIES:
            bury(r, msg_id, fields, f"gave up after {MAX_DELIVERIES} deliveries")
        else:
            process(r, clf, msg_id, fields)
        recovered += 1


def main():
    r = get_client()
    ensure_group(r)
    clf = load_model()
    print(f"Worker {CONSUMER} started. Waiting for headlines. Ctrl+C to stop.")
    last_recover = float("-inf")
    while True:
        if time.monotonic() - last_recover >= CLAIM_IDLE_MS / 1000:
            recover(r, clf)
            last_recover = time.monotonic()
        resp = r.xreadgroup(GROUP, CONSUMER, {STREAM: ">"}, count=1, block=5000)
        if not resp:
            continue  # nothing new in the last 5s, poll again
        for msg_id, fields in resp[0][1]:
            process(r, clf, msg_id, fields)


if __name__ == "__main__":
    main()
