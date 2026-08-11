"""Pushes synthetic headlines into the stream to benchmark the pipeline."""

import argparse
import json
import random
import time
import uuid

import redis

STREAM = "headlines"

TEMPLATES = [
    "{co} shares surge after record quarterly earnings beat expectations",
    "{co} stock plunges as regulators announce antitrust investigation",
    "{co} announces new AI partnership, analysts remain cautious",
    "{co} misses revenue targets, cuts full-year guidance",
    "{co} unveils breakthrough product at annual developer conference",
    "{co} faces supply chain disruptions amid tariff uncertainty",
    "{co} board approves $10 billion share buyback program",
    "{co} CEO warns of challenging quarters ahead despite strong demand",
    "Analysts upgrade {co} citing improving margins and market share gains",
    "{co} layoffs signal broader tech industry cost-cutting wave",
]

COMPANIES = {
    "Apple": "AAPL", "Tesla": "TSLA", "Nvidia": "NVDA",
    "Microsoft": "MSFT", "Google": "GOOGL", "Amazon": "AMZN",
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--count", type=int, default=300)
    ap.add_argument("--rate", type=float, default=0, help="headlines/sec, 0 = as fast as possible")
    args = ap.parse_args()

    r = redis.Redis(host="localhost", port=6379, decode_responses=True)
    start = time.perf_counter()
    for i in range(args.count):
        name, ticker = random.choice(list(COMPANIES.items()))
        title = random.choice(TEMPLATES).format(co=name)
        item = {
            "id": uuid.uuid4().hex[:16],  # unique -> bypasses dedup on purpose
            "title": title,
            "source": "loadgen",
            "tickers": [ticker],
            "fetched_at": time.time(),
        }
        r.xadd(STREAM, {"data": json.dumps(item)})
        if args.rate > 0:
            time.sleep(1 / args.rate)
    elapsed = time.perf_counter() - start
    print(f"Pushed {args.count} synthetic headlines in {elapsed:.1f}s")
    print("Watch the worker logs chew through them, then check /metrics")


if __name__ == "__main__":
    main()