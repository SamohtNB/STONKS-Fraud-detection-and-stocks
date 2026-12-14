# Fraud detection on the clickstream — use case and storage choices

## What we are building

We take the clickstream from the simulator and try to catch fraud in real time.
The simulator already sends us the fraud: every 45 seconds, one user makes 5
purchases in a few seconds, with amounts between 900 and 2500 €. Normal
purchases are 15–1999 € and much rarer. So our job is mostly to notice the burst
fast enough and not drown the risk team in false positives.

## Who uses it

- The risk / anti-fraud team gets alerts on Kafka (topic `alerts`) and a dashboard.
  They need the alert in under a minute, because the next burst comes 45 s later.
- Customer support uses a small API `GET /risk/{user_id}` that answers in under
  5 s. It reads a score from Redis, not from Delta, so it stays fast.
- Management looks at a KPI dashboard refreshed every 10–30 s.

## What counts as fraud (our rules)

We keep it simple because the simulator only gives us two real signals:

1. Velocity: a user with 3 or more purchases in a 1-minute sliding window. The
   burst has 5, so 3 leaves a small margin.
2. Amount: a purchase above 900 €. The burst is 900–2500 €, normal catalog is
   lower and rarely doubles.

We can add a blacklist join (cards/users in `blacklist.csv`) and a country
inconsistency rule later, but rules 1 and 2 are enough to demo the pipeline.

## Data quality we have to handle

The simulator is dirty on purpose, so we handle it on purpose:

- 3 % duplicates → we dedup on `event_id` before any aggregation.
- 3 % late events, up to 240 s late → watermark of 5 minutes on `event_time`.
- 1 malformed message every 100 → we send it to a DLQ, we never crash the job.
- `event_time` is UTC milliseconds → we window on event time, not processing time.

## Where each stage stores its data

| Stage | Store | Format | Partitioned by | Kept for | Why |
|---|---|---|---|---|---|
| Bronze | Delta | Delta | `date(event_time)` | 7 days | Raw copy of `clicks`, malformed included, so we can audit and replay |
| Silver | Delta | Delta | `date(event_time)` | 30 days | Parsed, deduped, watermark 5 min, enriched with cards/merchants |
| Gold | Delta + Postgres | Delta aggregates + Postgres KPI table | `window_start` | 90 days Delta / 30 days Postgres | `purchases_per_user_1min`, `amount_sum_per_user_1min`, `fraud_score` |
| Alerts | Kafka topic `alerts` | JSON | key `user_id` | 7 days | Decouples detection from the consumers |
| API cache | Redis | key-value | key `risk:{user_id}` | TTL 60 s | API answers in < 5 s without scanning Delta |
| DLQ | Delta or Kafka `clicks-dlq` | raw JSON | by date | 7 days | Malformed messages |
| Checkpoints | local volume | — | per job | — | Restart without losing or duplicating |

## Why these choices (the lab 3 part)

We measured this in lab 3, so we are not guessing:

- Parquet/Delta instead of JSON: about 12× smaller (340 MB JSON → 29 MB Parquet)
  and 4–8× faster on a column query, because only the needed columns are read
  and each column compresses well. Delta adds ACID and time travel on top.
- Partition by day: in lab 3, `partitionBy("day")` gave 7 folders and Spark read
  only one of them for a one-day filter (`PartitionFilters` in `explain()`).
  We never partition by `user_id` or `event_id`, that would create tiny files.
- Small files: a 10 s trigger with 4 output partitions writes 34,560 files a day,
  and lab 3 showed 400 small files are 4–5× slower than 4 files on the same rows.
  So we use a longer trigger, `coalesce` on output, and a compaction job
  (`OPTIMIZE` with Delta) on Bronze/Silver.
- Cache: we only cache a DataFrame we reuse at least 3–4 times. Lab 3 showed the
  first action after `cache()` is slower (it fills the cache), and each reuse
  saves about 2 s. A DataFrame used once is not cached.
- Postgres for Gold: the dashboard and the API read pre-aggregated KPIs, they do
  not scan Delta. Redis in front of the API keeps the 5 s budget.

## Pipeline

simulator -> Kafka (clicks) -> Spark Bronze -> Delta Bronze
|
v
Spark Silver (parse, dedup, watermark, join)
|
v
Delta Silver -> Spark Gold -> Delta Gold + Postgres KPI
| |
| +-> Dashboard
| +-> API + Redis
v
Kafka (alerts) <- Alert consumer

## Three consumers

1. Alert consumer: reads Gold, publishes to Kafka `alerts` when velocity ≥ 3 or
   amount > 900.
2. Dashboard: reads Postgres KPI table, refreshes every 10–30 s.
3. Scoring API: `GET /risk/{user_id}`, reads Redis, falls back to Postgres.

## What I tell the teacher in 30 seconds

"We detect the simulator's fraud burst in real time: 5 purchases of 900–2500 €
per user every 45 s. We flag velocity ≥ 3 purchases per minute and amount > 900 €,
with `event_id` dedup, a 5-minute watermark, and malformed events to a DLQ.
Bronze is raw Delta, Silver is cleaned and enriched Delta, Gold is Delta plus a
Postgres KPI table, alerts go to Kafka, and Redis caches the API score. Three
consumers: alert consumer, dashboard, scoring API."