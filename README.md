# SOMSAT: Duplicate-Safe Payment Fraud Pipeline (Scala + Kafka Streams)

A local payment-event pipeline where a **retried or duplicated payment is never counted twice**,
even with bad input, restarts or a database outage. It validates each payment, removes duplicates,
computes velocity and travel speed per user, scores the payment with explainable rules, and stores
the decision in PostgreSQL. A Streamlit dashboard shows the results.

> **Scope, stated honestly.** This is a personal project that runs on one machine with **synthetic
> data**. It has no real users, no production deployment and no real fraud labels. Every number
> in this README comes from a command you can re-run; the command is written next to it.
> Anything not measured yet is marked **not measured**.

Stack: Scala 2.13, sbt, Kafka Streams 3.7 (Java API), PostgreSQL 16, Docker Compose, ScalaTest,
Testcontainers, Streamlit (Python, dashboard only).

---

## Contents
1. [Screenshots](#1-screenshots)
2. [Architecture](#2-architecture)
3. [How a payment flows through the system](#3-how-a-payment-flows-through-the-system)
4. [Exactly-once: where it holds and where it ends](#4-exactly-once-where-it-holds-and-where-it-ends)
5. [Run it](#5-run-it)
6. [Tests and verified results](#6-tests-and-verified-results)
7. [Trade-offs](#7-trade-offs)
8. [Limitations](#8-limitations)
9. [The project in STAR format](#9-the-project-in-star-format)
10. [Resume bullets (XYZ format)](#10-resume-bullets-xyz-format)
11. [Code layout](#11-code-layout)

---

## 1. Screenshots

**Dashboard with the built-in test scenarios.** Each button sends real events through Kafka;
the table compares the expected outcome with what is actually in PostgreSQL.

![Dashboard overview with scenario results](docs/images/dashboard-overview.png)

**Latest decisions, colored by verdict** (green APPROVE, amber REVIEW, red DECLINE), with the
computed features (`velocity_1h`, `distance_km`, `speed_kmh`), score and reason codes.

![Decisions table colored by verdict](docs/images/decisions-table.png)

The latency table in this screenshot covers only 26 rows from the test scenarios. It is **not**
a benchmark result.

---

## 2. Architecture

```mermaid
flowchart LR
    G[LoadGenerator<br/>synthetic payments<br/>+ duplicates + bad records] -->|key = user_id| RAW[(payments.raw)]
    subgraph S[Kafka Streams app &mdash; exactly_once_v2]
        V[validate] --> D[dedup<br/>by transaction_id]
        D --> E[enrich<br/>velocity_1h, distance, speed]
        E --> R[score<br/>rules + reason codes]
        DS[(dedup-store)] -.- D
        HS[(user-history-store)] -.- E
    end
    RAW --> V
    V -->|invalid| DLQ[(payments.dlq)]
    E -->|TOO_LATE| DLQ
    R -->|key = transaction_id| DEC[(payments.decisions)]
    DEC -->|read_committed| K[PostgresSink<br/>at-least-once]
    DLQ --> K
    K -->|INSERT ... ON CONFLICT DO NOTHING| PG[(PostgreSQL)]
    PG --> UI[Streamlit dashboard]
```

Plain-text version:

```
LoadGenerator ──► payments.raw (key = user_id)
                        │
        ┌───── Kafka Streams app (exactly_once_v2) ─────────────────┐
        │ validate ──invalid──────────────────────────► payments.dlq │
        │    │                                                        │
        │ dedup  [dedup-store: transaction_id → first seen, 24 h TTL] │
        │    │                                                        │
        │ enrich [user-history-store: last hour per user] ─TOO_LATE─► payments.dlq
        │    │                                                        │
        │ score (rules from application.conf) ──► payments.decisions  │
        └────────────────────────────────────────────────────────────┘
                        │ read_committed
                  PostgresSink: write batch → DB commit → THEN Kafka offset commit
                        │ INSERT ... ON CONFLICT (transaction_id) DO NOTHING
                   PostgreSQL ◄── Streamlit dashboard
```

**Why two processes (Streams app and sink)?** If PostgreSQL goes down, stream processing
continues and Kafka holds the backlog. The sink catches up when the database returns.

The full design, written before any code, is in [docs/design.md](docs/design.md).

---

## 3. How a payment flows through the system

| Step | What happens | Where |
|---|---|---|
| 1. Produce | Payment JSON sent to `payments.raw`, keyed by `user_id`, so all of a user's payments go to one partition, in order | [LoadGenerator.scala](src/main/scala/somsat/gen/LoadGenerator.scala) |
| 2. Validate | Bytes → `Either[Rejection, Payment]`. One reason code per bad record (`MALFORMED_JSON`, `MISSING_FIELD:amount`, `LAT_OUT_OF_RANGE`, `KEY_MISMATCH`, …). Rejects go to the DLQ with source topic, partition and offset | [Validation.scala](src/main/scala/somsat/json/Validation.scala), [ValidateProcessor.scala](src/main/scala/somsat/streams/ValidateProcessor.scala) |
| 3. Deduplicate | State store `transaction_id → first-seen time`. Seen within 24 h → dropped. Runs **before** features, so a retry never inflates velocity | [DedupProcessor.scala](src/main/scala/somsat/streams/DedupProcessor.scala) |
| 4. Enrich | Per-user history of the last hour. `velocity_1h` = payments in `(t−1h, t]`; distance (haversine) and speed from the previous payment **by event time**. Events more than 1 h older than the user's newest → DLQ `TOO_LATE` | [UserHistory.scala](src/main/scala/somsat/features/UserHistory.scala) |
| 5. Score | Weighted rules → score → APPROVE (<30), REVIEW (30–59), DECLINE (≥60), with reason codes | [Rules.scala](src/main/scala/somsat/scoring/Rules.scala), [application.conf](src/main/resources/application.conf) |
| 6. Store | Sink writes to PostgreSQL with `ON CONFLICT DO NOTHING`, commits, then commits Kafka offsets. Retries with backoff while the DB is down | [PostgresSink.scala](src/main/scala/somsat/sink/PostgresSink.scala), [Db.scala](src/main/scala/somsat/sink/Db.scala) |

### Rules (thresholds live in `application.conf`; none are tuned)

| Code | Fires when | Weight |
|---|---|---|
| `HIGH_VELOCITY` | `velocity_1h ≥ 6` | 30 |
| `IMPOSSIBLE_TRAVEL` | `speed_kmh > 900` **and** `distance_km > 100` | 40 |
| `UNTRUSTED_DEVICE` | `device_trust_score < 0.35` | 25 |
| `ACCOUNT_DRAIN` | `(old − new) / old > 0.85` **and** `amount > 10000` | 30 |
| `HIGH_RISK_MERCHANT` | category in list **and** `amount > 25000` | 15 |

---

## 4. Exactly-once: where it holds and where it ends

| Hop | Guarantee | Mechanism |
|---|---|---|
| Producer → `payments.raw` | No duplicates from the producer's **own** retries | Idempotent producer. A client re-sending the same payment **is** a real duplicate; that is what dedup handles |
| Inside Kafka Streams | **Exactly-once** | `exactly_once_v2`: reading input, updating state stores (via changelog topics), writing output and committing offsets are one Kafka transaction. A crash aborts and redoes the open transaction |
| `payments.decisions` → PostgreSQL | **At-least-once delivery, effectively-once storage** | PostgreSQL cannot join a Kafka transaction. The sink commits the DB first and Kafka offsets second; a crash between them re-delivers the batch, and the primary key on `transaction_id` with `ON CONFLICT DO NOTHING` turns the re-delivery into a no-op |

**Two layers of protection against double counting:**
1. The Streams dedup store, which is fast but time-limited (24 h) and per partition.
2. The PostgreSQL primary key, which is permanent and global. It catches what layer 1 misses:
   - a retry after the 24 h limit
   - the same ID sent under a different `user_id`
   - a dedup store that was reset

---

## 5. Run it

Requirements: Docker, JDK 17+ (tested on JDK 23), sbt, Python 3 for the dashboard.

```bash
docker compose up -d                                   # Kafka :9092, PostgreSQL :5433, Kafka UI :8080
sbt "runMain somsat.streams.StreamsApp"                # terminal 1: the Streams app
sbt "runMain somsat.sink.PostgresSink"                 # terminal 2: the sink
sbt "runMain somsat.gen.LoadGenerator --events 2000 --dup-rate 0.05 --bad-rate 0.02 --seed 42"
pip install -r requirements.txt && streamlit run dashboard.py   # http://localhost:8501
```

PostgreSQL is mapped to host port **5433** so it does not clash with a local PostgreSQL on 5432.

Generator options: `--events N`, `--dup-rate`, `--bad-rate`, `--users`, `--fraud-rate`,
`--seed` (IDs are `T-<seed>-<n>`, so the same seed replays the same IDs), `--rate` (events/s,
0 = as fast as possible), `--manifest <file>` (writes the list of valid IDs sent).

Where to look while it runs:
- **Streams app terminal:** `state -> RUNNING`
- **Kafka UI** (http://localhost:8080): topic message counts and consumer lag
- **Dashboard:** decisions and test scenarios
- **SQL:** `docker exec somsat-postgres psql -U somsat -d somsat -c "select decision, count(*) from decisions group by 1"`

---

## 6. Tests and verified results

### Automated tests

| Suite | Covers | Status |
|---|---|---|
| `RulesSpec` (7) | each rule on both sides of its threshold; weights → verdict | pass |
| `ValidationSpec` (4) | every rejection reason, key mismatch, inclusive limits | pass |
| `UserHistorySpec` (8) | velocity window boundary, haversine, **out-of-order** events, `TOO_LATE`, long gaps, same-millisecond events, memory bound | pass |
| `TopologySpec` (2), `StatefulTopologySpec` (6) | full topology in memory: DLQ with source offset, 5× duplicate → 1 decision, duplicates don't inflate velocity, TTL expiry and purge, impossible travel, out-of-order with no revision of earlier decisions | pass |
| `BackoffSpec` (1) | retry delays double and cap | pass |
| `PipelineIntegrationSpec` (4) | Testcontainers: end-to-end, cross-partition duplicate, **DB outage**, **restart recovery** with deleted local state | **written, not yet run to completion** |

Command: `sbt -batch test`. The 28 tests above (7 + 4 + 8 + 2 + 6 + 1, everything except the
integration suite) passed on the last full run. The integration suite was added afterwards and
its first run was interrupted, so its result is unknown.

### Manual runs (small, one machine, synthetic data)

| What was checked | Result | How it was produced |
|---|---|---|
| Re-delivery of decisions to PostgreSQL | Topic had **3,834** decision messages (most IDs twice); PostgreSQL stored **1,867 rows / 1,867 distinct IDs**; sink logged `duplicates_skipped=1967` | `sbt "runMain somsat.sink.PostgresSink"`, then `select count(*), count(distinct transaction_id) from decisions` |
| Streams dedup alone (2,000 events, 100 injected duplicates, seed 42) | **1,867** decisions for **1,867** distinct IDs, **0** IDs decided twice | `LoadGenerator --events 2000 --seed 42`, then read `payments.decisions` with `kafka-console-consumer --isolation-level read_committed` |
| PostgreSQL outage | DB paused ~30 s while 1,000 events (seed 7) were sent: **937** valid sent, **937** stored, **937** distinct, so **0 lost, 0 duplicated**. Sink retried with backoff and recovered | `docker pause somsat-postgres` / `docker unpause somsat-postgres`, same SQL count |
| Bad input | 13 bad records injected → dead letters went from 66 to **79** | same run, `select count(*) from dead_letters` |
| Dashboard scenarios | **6 / 6 PASS** (normal, impossible travel, account drain, velocity burst, duplicate ×3, bad record) in a real browser | "Run all scenarios" button; also Streamlit `AppTest` with `DASH_AUTOREFRESH=0` |

### Not measured yet
- **Throughput** (events per second): not measured.
- **Latency p50/p95/p99** from ingest to decision: not measured. A repeatable benchmark script
  (`bench/run_benchmark.sh`) is planned and not yet written.
- **Fraud detection quality:** not measurable. The data is synthetic and the rules are untuned.

---

## 7. Trade-offs

| Decision | Why | Cost |
|---|---|---|
| Rules instead of the old Isolation Forest model | Explainable reason codes; runs on the JVM; deterministic tests | No learned patterns; thresholds are hand-picked |
| Dedup inside the user's partition (input keyed by `user_id`) | No extra repartition topic or network hop; velocity needs `user_id` keying anyway | Same ID under two users is missed here (the DB key catches it) |
| Dedup TTL on Kafka record time, not `event_time` | Retries happen in send time; `event_time` comes from the client and may be wrong | A retry delayed > 24 h passes this layer |
| Decisions are final for out-of-order events | Simple and predictable; no retractions downstream | An earlier decision is not revised when a late event lands in its hour |
| Separate sink process with plain JDBC | DB outage does not stop processing; every SQL statement is visible | One more process; single-threaded sink |
| Values read as raw bytes | Bad records reach our validation code and get a reason, not a deserializer crash | Parsing is done by hand |
| `stored_at` = `clock_timestamp()` | Per-row time; `now()` would give a whole batch the same time | — |

---

## 8. Limitations

- **One Kafka broker, replication factor 1.** This tests the pipeline logic, not Kafka's own
  fault tolerance.
- **Synthetic data, untuned rules.** No claim about real fraud-detection accuracy.
- **Dedup gaps covered only by the DB key:**
  - the same ID sent under two users
  - a retry after 24 h
  - a reset dedup store. Seen in a live run: when the build without a dedup store was replaced
    by the build with one, re-sent IDs were decided a second time in Kafka, and PostgreSQL
    stored them once.
- **Dedup purge scans the whole store** every 60 s of stream time, which is slow for very large
  stores.
- **Late events:** an event more than 1 h older than the user's newest goes to the DLQ
  (`TOO_LATE`), and earlier decisions are never revised.
- **Per-user history is capped at 500 points.**
- **Single-threaded sink**, which bounds throughput (not yet measured).
- **Latency includes waiting time.** The dashboard's latency counts time spent waiting in Kafka
  (backlog, outages).

---

## 9. The project in STAR format

*(About 1.5 minutes spoken.)*

**Situation.** I had a Python fraud-detection demo for a university course: Kafka, a
scikit-learn model and a Streamlit dashboard. When I reviewed it, I found it could count the
same payment twice:
- The consumer auto-committed offsets, and SQLite had no unique key, so a redelivered message
  was stored again.
- The "velocity" feature was copied from the CSV, not computed.
- The latency figures in the README had never been measured properly.

**Task.** Rebuild it in Scala so that a retried or duplicated payment is never counted twice,
even with bad data, restarts or a database outage. I also had to be able to say exactly where
the exactly-once guarantee stops.

**Action.**
- I wrote the design first, then built a Kafka Streams app with `exactly_once_v2`.
- Invalid records go to a dead-letter topic with a reason code and their source offset.
- A changelog-backed state store drops repeated transaction IDs, before velocity is computed
  so retries can't inflate it.
- The app computes velocity and haversine travel speed itself, from per-user history ordered by
  event time.
- Scoring uses config-driven rules that emit reason codes.
- Because PostgreSQL can't join a Kafka transaction, the sink is at-least-once: it commits the
  database first, then Kafka offsets. A primary key with `ON CONFLICT DO NOTHING` makes
  redelivery harmless.
- I tested rules, bad input, out-of-order events, duplicates and a database outage, and added
  one-click test scenarios to the dashboard.

**Result.**
- 28 automated tests pass.
- When PostgreSQL was paused for about 30 seconds, all 937 payments sent during that window
  were stored exactly once: none lost, none duplicated.
- Replaying 3,834 decision messages produced 1,867 rows for 1,867 IDs.
- One run also showed the limit of the in-memory layer: a reset dedup store let IDs be decided
  twice in Kafka, and only the database key saved it. That is why there are two layers.
- Throughput and latency are not benchmarked yet, and it all runs locally on synthetic data.

---

## 10. Resume bullets (XYZ format)

*"Accomplished X, as measured by Y, by doing Z."* Every number comes from section 6.

- Stored 937 of 937 synthetic payments exactly once during a ~30 s PostgreSQL outage (0 lost,
  0 duplicated) by pairing Kafka Streams `exactly_once_v2` with an idempotent, retrying JDBC sink.
- Prevented double-counting of retried payments, turning 3,834 replayed decision messages into
  1,867 rows for 1,867 IDs, via a changelog-backed dedup store plus a PostgreSQL unique key.
- Built an explainable Scala fraud-scoring pipeline verified by 28 automated tests and 6/6
  end-to-end UI scenarios, computing velocity and travel speed in-app with config-driven rules.

---

## 11. Code layout

```
build.sbt, project/build.properties
docker-compose.yml                 Kafka (KRaft), PostgreSQL 16, Kafka UI
src/main/resources/
  application.conf                 topics, EOS, dedup TTL, feature windows, rule thresholds
  schema.sql                       decisions + dead_letters tables
src/main/scala/somsat/
  domain/Model.scala               Payment, Features, Decision, DeadLetter
  json/                            Validation, Codecs, HistorySerde
  features/                        Geo (haversine), UserHistory (pure feature logic)
  scoring/Rules.scala              rules + RuleConfig
  streams/                         FraudTopology, Validate/Dedup/Enrich processors, StreamsApp
  sink/                            PostgresSink, Db, SinkConfig + Backoff
  gen/LoadGenerator.scala          synthetic payments, duplicates, bad records
src/test/scala/somsat/             unit, topology and Testcontainers tests
dashboard.py                       Streamlit dashboard (reads PostgreSQL)
docs/design.md                     design written before the code
docs/images/                       screenshots
```

The original Python version (`producer.py`, `speed_consumer.py`, `batch_train.py`, `models/`)
is still in the repository for comparison. It is not used by the Scala pipeline.
