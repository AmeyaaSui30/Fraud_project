# Design: Scala Rewrite of the SOMSAT Payment Pipeline

Status: Phase 1 (design only). No code yet. Nothing here has been measured.

## 1. Goal

A local payment event pipeline, running on synthetic data, where a retried or
duplicated payment is **never counted twice**, even with bad input, restarts or a
database outage.

## 2. What changes from the Python version, and why

| Python version | Problem | Scala version |
|---|---|---|
| `velocity_1h`, `location_delta_km` come precomputed from the CSV | The app never computes them | App computes both from per-user state |
| `enable_auto_commit=True` | Offsets can be committed before the DB write, so a crash loses messages | Kafka Streams with `exactly_once_v2`; the sink commits offsets only after the DB commit |
| SQLite `INSERT` with no unique key | A redelivery is stored twice | PostgreSQL `PRIMARY KEY (transaction_id)` + `ON CONFLICT DO NOTHING` |
| Producer makes new random IDs on later loops | IDs are not stable, so dedup is impossible | Deterministic IDs; duplicates are injected deliberately and counted |
| Isolation Forest (Python pickle) | Cannot run on the JVM without extra tooling; scores are hard to explain | Rule-based scoring with reason codes, thresholds in config |
| Latency = consumer clock minus producer clock, ignoring DB | Leaves out the commit and storage path | Two clearly named latencies (section 9) |

The ML model is **dropped** in this rewrite. This is a deliberate scope cut, not an improvement.

## 3. Architecture

```
 LoadGenerator (Scala)                       Kafka (Docker, 1 broker, KRaft)
 - synthetic users, lat/lon                  ┌───────────────────────────────┐
 - injects duplicates + bad records ───────► │ payments.raw   key=user_id    │
                                             └──────────────┬────────────────┘
                                                            │
             ┌──────────────── Streams app (exactly_once_v2) ┴──────────────────┐
             │ 1. parse + validate ── invalid ──► payments.dlq (reason)         │
             │ 2. dedup by transaction_id   [store: dedup-store, TTL]           │
             │ 3. features: velocity_1h, distance_km, speed_kmh                 │
             │                              [store: user-history-store]         │
             │ 4. rule scoring ──► payments.decisions  key=transaction_id       │
             └──────────────────────────────────────────────────────────────────┘
                                                            │ read_committed
                                             ┌──────────────▼────────────────┐
                                             │ PostgresSink (Scala)          │
                                             │ batch INSERT ... ON CONFLICT  │
                                             │ DO NOTHING; retry w/ backoff; │
                                             │ commit offsets AFTER DB commit│
                                             └──────────────┬────────────────┘
                                                            ▼
                                     PostgreSQL ◄──── Streamlit dashboard (Python)
```

Two JVM processes: the Streams app and the sink. They are split so that a
database outage never stops stream processing, and Kafka buffers in between.

## 4. Event contract (`payments.raw`, JSON, key = `user_id`)

```json
{ "transaction_id": "T-000123", "user_id": "U-0042", "amount": 1250.00,
  "currency": "INR", "merchant_category": "grocery", "channel": "UPI",
  "device_trust_score": 0.91, "old_balance": 20000.0, "new_balance": 18750.0,
  "event_time": 1765180800000, "lat": 19.07, "lon": 72.87,
  "sent_at": 1765180800003 }
```

`event_time` = when the payment happened (milliseconds since the epoch).
`sent_at` = when the generator sent it (for latency only).

## 5. Validation → dead-letter topic

Parsing returns `Either[Rejection, Payment]`. Reason codes:
`MALFORMED_JSON`, `MISSING_FIELD:<name>`, `NON_POSITIVE_AMOUNT`,
`LAT_OUT_OF_RANGE`, `LON_OUT_OF_RANGE`, `TRUST_OUT_OF_RANGE`,
`KEY_MISMATCH` (record key ≠ `user_id`), `TOO_LATE` (see 7).
The DLQ record keeps the original bytes and the topic, partition and offset,
so it can be inspected or replayed.

## 6. Deduplication

- Store `dedup-store`: persistent key-value store, `transaction_id → first-seen stream time`, backed by a changelog topic.
- If the ID is present, drop the event and count it in a metric. If not, store it and continue.
- A punctuator (wall-clock, every 60 s) deletes entries older than `dedup.ttl` (default 24 h) by stream time.
- **Known gap:** the input is keyed by `user_id`, so dedup works within a user's partition. A duplicate that arrives with a *different* `user_id` would reach a different task and not be caught here. The PostgreSQL primary key still catches it (section 8). The alternative is to repartition by `transaction_id`, which costs an extra topic and a second network hop. That trade-off is written down, not hidden.
- A duplicate arriving after the TTL also passes this stage and is caught by PostgreSQL.

## 7. Features (computed in the app)

- Store `user-history-store`: `user_id → events in the last hour (event_time, lat, lon)`, sorted by event time.
- `velocity_1h` = number of stored events with `event_time` in `(t − 1h, t]`, including this one.
- `distance_km` = haversine distance to the stored event with the greatest `event_time < t`. `speed_kmh` = distance divided by the time gap.
- **Out-of-order events:** the late event gets correct features relative to what is already stored. Decisions already made for later events are **not revised**; decisions are final. This limitation is written down.
- Events older than `max(event_time seen for this user) − allowed.lateness` (default 1 h) go to the DLQ as `TOO_LATE`, because their history has already been deleted.

## 8. Scoring (config: `application.conf`)

| Code | Rule (default thresholds) | Weight |
|---|---|---|
| `HIGH_VELOCITY` | velocity_1h ≥ 6 | 30 |
| `IMPOSSIBLE_TRAVEL` | speed_kmh > 900 and distance_km > 100 | 40 |
| `UNTRUSTED_DEVICE` | device_trust_score < 0.35 | 25 |
| `ACCOUNT_DRAIN` | (old−new)/old > 0.85 and amount > 10000 | 30 |
| `HIGH_RISK_MERCHANT` | category in list and amount > 25000 | 15 |

score = sum of weights. Score ≥ 60 → `DECLINE`, ≥ 30 → `REVIEW`, else `APPROVE`.
Thresholds are carried over from `speed_consumer.py` (except speed, which is new); they are not tuned.

## 9. Exactly-once: where it holds and where it ends

1. **Generator → `payments.raw`**: the idempotent producer prevents duplicates from the producer's *internal* retries. A retry by the *application* (send again) creates a real duplicate. This is the case the pipeline must handle.
2. **Inside Kafka Streams (`exactly_once_v2`)**: reading input, updating state stores (their changelogs), writing output and committing offsets all happen in one Kafka transaction. After a crash, uncommitted work is aborted and redone. **Exactly-once holds only here.**
3. **`payments.decisions` → PostgreSQL**: PostgreSQL is not part of the Kafka transaction. The sink is **at-least-once**: it writes, commits the database transaction, and *then* commits Kafka offsets. A crash between the two causes a redelivery, which `ON CONFLICT (transaction_id) DO NOTHING` turns into a no-op. Result: each transaction is stored effectively once, not delivered exactly once.
4. **Dashboard**: reads committed rows only.

The sink's DB retry: exponential backoff (200 ms → 10 s cap), retries without limit. While the DB is down, the sink stops polling new data, so Kafka buffers it.

## 10. PostgreSQL schema

```sql
CREATE TABLE decisions (
  transaction_id TEXT PRIMARY KEY, user_id TEXT NOT NULL,
  amount NUMERIC(14,2) NOT NULL, merchant_category TEXT, channel TEXT,
  velocity_1h INT NOT NULL, distance_km DOUBLE PRECISION, speed_kmh DOUBLE PRECISION,
  score INT NOT NULL, decision TEXT NOT NULL, reason_codes TEXT[] NOT NULL,
  event_time TIMESTAMPTZ NOT NULL, sent_at TIMESTAMPTZ NOT NULL,
  decided_at TIMESTAMPTZ NOT NULL, stored_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE dead_letters (
  src_topic TEXT, src_partition INT, src_offset BIGINT, reason TEXT NOT NULL,
  payload TEXT, stored_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (src_topic, src_partition, src_offset));
```

Latency definitions:
- **decision latency** = `decided_at − sent_at` (stamped when the app processes the event)
- **ingest-to-stored latency** = `stored_at − sent_at` (includes the EOS commit interval of 100 ms and the sink)

The benchmark reports both.

## 11. Code layout (sbt, single module, Scala 2.13)

```
build.sbt, project/build.properties
src/main/resources/application.conf
src/main/scala/somsat/
  domain/     Payment, Decision, Rejection   (case classes)
  json/       Codecs (circe), Validation
  features/   Geo (haversine), UserHistory
  scoring/    Rules, RuleConfig
  streams/    Topology, DedupProcessor, FeatureProcessor, StreamsApp (main)
  sink/       PostgresSink (main), Retry
  gen/        LoadGenerator (main)
src/test/scala/somsat/...      ScalaTest
bench/run_benchmark.sh, bench/results/
dashboard.py                   (rewritten to read PostgreSQL)
```

Libraries: kafka-streams + kafka-streams-test-utils 3.7.x (Java API), circe,
Typesafe Config, PostgreSQL JDBC (plain JDBC, no ORM), logback, ScalaTest,
testcontainers-scala (Kafka, PostgreSQL).

## 12. Test plan

| Requirement | Test | Tool |
|---|---|---|
| Rules | each rule's boundary values, score → decision | ScalaTest unit |
| Duplicates | same ID twice / 5×, same ID after TTL | TopologyTestDriver |
| Bad input | each rejection reason lands in DLQ | TopologyTestDriver |
| Out-of-order | late event gets correct velocity/distance; too-late → DLQ | TopologyTestDriver |
| DB outage | pause the Postgres container mid-stream, resume; 0 lost, 0 duplicated | Testcontainers |
| Restart recovery | stop the app, wipe local state, restart, resend duplicates; dedup restored from changelog | Testcontainers |
| End-to-end | generator → Kafka → app → sink → Postgres; check counts | Testcontainers |

## 13. Benchmark (`bench/run_benchmark.sh`)

Inputs: N events, duplicate rate, bad-record rate, seed. Outputs JSON + Markdown:
events sent, duplicates injected, bad injected, rows stored, duplicates stored
(rows minus distinct IDs = 0 by construction because of the primary key, so the
script also counts **duplicate decisions on the Kafka topic**, which tests
the Streams dedup by itself), events lost (expected valid IDs not in DB),
throughput, p50/p95/p99 for both latencies, machine specs (`sysctl`, `sw_vers`,
Docker resources), and the git commit.

## 14. Limitations (known before writing code)

- One broker, replication factor 1: this tests logic, not fault tolerance of Kafka itself.
- Synthetic data; the rules are not validated against real fraud.
- Dedup per user partition (section 6); decisions are not revised for late events (section 7).
- The sink uses one thread, so throughput is limited by it.
- A new or reset dedup store starts empty. Observed in the Phase 3 live run: payments decided by
  the Phase 2 build (no dedup store) were decided again when the same IDs were re-sent to the
  Phase 3 build. Only the PostgreSQL primary key protects against this.
