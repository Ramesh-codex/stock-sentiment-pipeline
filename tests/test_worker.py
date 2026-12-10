"""Crash-recovery tests against a real Redis server (no model download)."""

import json
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest
import redis

sys.path.insert(0, str(Path(__file__).parent.parent))

from api import server
from sentiment import worker as w

pytestmark = pytest.mark.skipif(not shutil.which("redis-server"), reason="needs redis-server")


@pytest.fixture(scope="module")
def redis_server():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    p = subprocess.Popen(["redis-server", "--port", str(port), "--save", ""], stdout=subprocess.DEVNULL)
    client = redis.Redis(port=port, decode_responses=True)
    for _ in range(50):
        try:
            client.ping()
            break
        except redis.ConnectionError:
            time.sleep(0.1)
    yield client
    p.terminate()
    p.wait()


@pytest.fixture
def r(redis_server, monkeypatch):
    redis_server.flushall()
    monkeypatch.setattr(w, "CLAIM_IDLE_MS", 20)
    w.ensure_group(redis_server)
    return redis_server


def clf(title):
    return [{"label": "positive", "score": 0.9}]


def push(r, n):
    return r.xadd(w.STREAM, {"data": json.dumps({"id": str(n), "title": f"Apple {n}", "tickers": ["AAPL"]})})


def read_then_crash(r):
    r.xreadgroup(w.GROUP, "crashed-worker", {w.STREAM: ">"}, count=1)


def pending(r):
    return r.xpending(w.STREAM, w.GROUP)["pending"]


def test_headline_survives_a_worker_crash(r):
    push(r, 1)
    read_then_crash(r)
    time.sleep(0.05)
    assert w.recover(r, clf) == 1
    assert pending(r) == 0
    assert r.zcard("sentiment:AAPL") == 1


def test_recover_leaves_a_busy_workers_message_alone(r, monkeypatch):
    monkeypatch.setattr(w, "CLAIM_IDLE_MS", 60_000)
    push(r, 1)
    read_then_crash(r)
    assert w.recover(r, clf) == 0
    assert pending(r) == 1


def test_malformed_message_goes_to_dead_letters(r):
    msg_id = r.xadd(w.STREAM, {"data": "not json"})
    read_then_crash(r)
    w.process(r, clf, msg_id, {"data": "not json"})
    assert pending(r) == 0
    assert r.xlen(w.DEAD_STREAM) == 1


def test_message_that_keeps_crashing_is_given_up(r):
    push(r, 1)
    read_then_crash(r)

    def crash(title):
        raise RuntimeError("model crashed")

    crashes = 0
    for _ in range(10):
        time.sleep(0.05)
        try:
            w.recover(r, crash)
            break
        except RuntimeError:
            crashes += 1
    assert crashes == w.MAX_DELIVERIES - 1  # the first delivery was the crash above
    assert pending(r) == 0
    assert r.xlen(w.DEAD_STREAM) == 1


def test_queue_depth_counts_in_flight_messages(r):
    push(r, 1)
    push(r, 2)
    read_then_crash(r)
    assert server.get_lag(r) == 2


def test_metrics_with_a_single_sample(r, monkeypatch):
    """Regression: /metrics returned a 500 after the first headline."""
    monkeypatch.setattr(server, "r", r)
    r.lpush(w.LATENCY_KEY, 46.0)
    assert "sentiment_queue_depth" in server.metrics()
