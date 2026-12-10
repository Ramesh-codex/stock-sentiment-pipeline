# Stock Sentiment Pipeline

Real-time financial news sentiment analysis pipeline: RSS ingestion → Redis Streams → FinBERT inference → FastAPI + Prometheus/Grafana observability. Fully containerized with Docker Compose.

## Architecture

```
RSS feeds ──> Producer ──> Redis Stream ──> FinBERT Worker ──> Redis (results)
 (Yahoo,      (dedup via    (headlines)     (consumer group,        │
  CNBC, MW)    SADD)                         ProsusAI/finbert)      │
                                                                    ▼
              Grafana <── Prometheus <── FastAPI /metrics <────────┘
```

- **Ingestion**: polls free financial RSS feeds, tags headlines to tickers (AAPL, TSLA, NVDA, MSFT, GOOGL, AMZN) by whole-word keyword, deduplicates atomically via Redis `SADD`
- **Queue**: Redis Streams with a consumer group — at-least-once delivery: result and `XACK` are written in one transaction, messages left by a crashed worker are reclaimed after 60 s, and bad messages go to `headlines:dead`
- **Sentiment**: FinBERT (finance-tuned BERT) text classification on CPU
- **API**: FastAPI serving per-ticker aggregate sentiment (-1 bearish … +1 bullish) and Prometheus metrics
- **Observability**: Prometheus scrapes every 5s; Grafana dashboards for queue depth and latency percentiles

## Quick start

```bash
docker compose up -d --build
```

Then:
- API: http://localhost:8000/docs
- Sentiment: http://localhost:8000/sentiment/MSFT
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin)

Load test with synthetic headlines:

```bash
python tests/loadgen.py --count 300
```

## Measured performance (CPU, 306-sample run)

| Metric | Value |
|---|---|
| Inference latency p50 | 45.9 ms |
| Inference latency p95 | 64.7 ms |
| Inference latency p99 | 167.2 ms |
| Sustained throughput | ~8–10 headlines/sec |
| Queue ingest burst | 300 headlines in 0.2 s (~1,500/s) |
| Docker image size | 1.6 GB (reduced from 11.7 GB) |

The queue absorbs bursts ~150x faster than the model drains them — which is the reason the queue exists.

![Dashboard: queue spike and drain](docs/dashboard-drain.png)

## Engineering notes & findings

**1. `XLEN` is not queue depth.** The first version of the `/metrics` endpoint reported `XLEN` as unprocessed work. Redis Streams retain entries after consumption, so the gauge read 5 with an empty queue. Fixed by reading the consumer group's `lag` from `XINFO GROUPS`. Lesson: a service can start clean and still have lying instrumentation.

**2. Rolling-window percentiles can mix incomparable eras.** p99 read a flat 600 ms after several deploys — the last-1000-sample window still contained native-Windows runs and model warm-up spikes alongside containerized samples. A fresh 300-headline load flushed the window and p99 fell to ~250 ms. Percentiles over rolling windows silently blend measurement regimes across restarts.

**3. CPU-only wheels cut the image 86%.** On Linux, `pip install torch` pulls the CUDA build (~dozen `nvidia-*` packages). Pinning the CPU wheel index (`--index-url https://download.pytorch.org/whl/cpu`) dropped the image from 11.7 GB to 1.6 GB and the build from 1325 s to 174 s.

**4. Containerized inference ran ~2x faster than native Windows** (p50 90 ms → 46 ms, same hardware) — Linux PyTorch wheels ship better-optimized CPU kernels.

**5. Warm-up matters.** First inference: 242 ms; steady state: ~46 ms. Production ML services should send warm-up requests before joining a load balancer.

**6. A consumer group alone is not crash recovery.** `XREADGROUP` with `>` only returns new messages, so a headline being scored when the worker died stayed pending forever: 3 sent, 2 processed after a restart. The queue gauge hid it, because `lag` excludes delivered-but-unacked entries. Fixed with `XAUTOCLAIM`, a limit of 3 deliveries, and lag + pending in the gauge. Covered by `tests/test_worker.py` against a real Redis.

**7. Substring matching tagged the wrong companies.** "Tax **laws**" matched AMZN (via "aws") and "Pine**apple**" matched AAPL. Keywords now match whole words, and ambiguous ones ("prime", "gemini") were removed, which can miss headlines that never name the company.

## CI

GitHub Actions on every push: unit and crash-recovery tests (real Redis, lightweight deps only — no torch), then Docker image build + compose validation, gated on tests passing.

## Stack

Python 3.12 · FastAPI · Redis Streams · Hugging Face Transformers (FinBERT) · PyTorch (CPU) · Prometheus · Grafana · Docker Compose · GitHub Actions · pytest