"""Pushes fetched headlines into a Redis stream for the sentiment worker."""

import json
import time

import os
import redis

try:
    from ingestion.fetcher import fetch_headlines
except ImportError:
    from fetcher import fetch_headlines

STREAM = "headlines"
SEEN_SET = "headlines:seen"
POLL_INTERVAL = 300  # seconds between fetches (5 min)



def get_client() -> redis.Redis:
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"), port=6379, decode_responses=True
    )


def push_new(r: redis.Redis) -> int:
    """Fetch headlines and push only ones we haven't seen before."""
    pushed = 0
    for item in fetch_headlines():
        # SADD returns 1 if the id was new, 0 if already seen
        if r.sadd(SEEN_SET, item["id"]):
            r.xadd(STREAM, {"data": json.dumps(item)})
            pushed += 1
    return pushed


def main():
    r = get_client()
    print(f"Producer started. Polling every {POLL_INTERVAL}s. Ctrl+C to stop.")
    while True:
        count = push_new(r)
        total = r.xlen(STREAM)
        print(f"Pushed {count} new headlines (stream length: {total})")
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()