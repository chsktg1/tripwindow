# TripWindow

Flight price tracking and deal alert service with an event-driven core, built
for the KAYAK (Booking Holdings) Software Engineer, Ads (Backend) job
description themes: backend systems, system design, distributed systems,
event-driven architecture, and observability of a price stream.

## Design

```
POST /events ──► validate ──► append-only EventLog (seq 0..n)
                                     │
                                     ▼
                              Projector (consumer)
                              · offset = next seq to process
                              · per route+date stats: min, median, last, count
                              · alert rules evaluated per event
                                     │
                                     ▼
                              Outbox (alerts, deduped)
```

- **Event log** (`src/tripwindow.js`, `EventLog`): append-only, each fare
  observation (`route`, `date`, `airline`, `price`, `cabin`, event timestamp)
  gets a monotonically increasing `seq`. Optionally mirrors to a JSON-lines
  file; a file-backed log is re-projected on startup.
- **Projector**: a log consumer with an explicit **offset**. It maintains
  per `route+date` price history — sorted prices, so min and median are exact,
  plus `last`, which follows **event timestamp, not arrival order**, so an
  out-of-order (older) event updates min/median/count but never rewinds `last`.
- **Alert rules** (evaluated against the state *before* the event):
  1. `PRICE_DROP` — price at least `dropPercentThreshold` (default 20%) below
     the rolling median of prior observations, once at least 3 prior samples
     exist.
  2. `ALL_TIME_LOW` — price below the previous all-time minimum.
  3. `TARGET_PRICE` — price at or below a configured target for that
     route+date (`targetPrices` option or `setTarget()`).
- **Outbox + dedupe**: alerts are appended to an outbox. The same
  rule+route+date fires **at most once per 24h window of event time** (not
  wall-clock time), so bursts and out-of-order replays cannot spam duplicates.
- **Replay**: `POST /replay` (or `service.replay()`) resets the projector to
  offset 0 and reprocesses the whole log. Replay is deterministic and
  reproduces **identical stats and identical alerts** (including alert ids) —
  verified by test.

## API (`node:http`, no frameworks)

| Method | Route | Notes |
|---|---|---|
| POST | `/events` | Body: `{route:"JFK-LAX", date:"2026-06-15", airline, price, cabin, timestamp}` → 201 `{event, alerts}` |
| GET | `/routes/:route/stats?date=YYYY-MM-DD` | One route+date, or all dates for the route if `date` is omitted |
| GET | `/alerts?route=&type=` | Outbox contents, optional filters |
| POST | `/replay` | Rebuild state from the log → `{replayed, offset, stats, alerts}` |
| GET | `/health` | `{ok:true}` |

## Run

```sh
npm start          # PORT env, default 3000
npm test           # node --test — 8 tests
```

## Tests (8, all passing)

Median/min math (odd and even counts), price-drop alert fires exactly at the
threshold and not below it, all-time low fires once per 24h dedupe window and
again after it, replay reproduces stats and alerts exactly, out-of-order event
handled by event timestamp, target-price rule fires (and dedupes), input
validation, and a full REST API round trip.

## Honest limits

- **Single process, in-memory by default.** The event log lives in memory
  (optional JSON-lines file mirror). There is no partitioning, replication,
  cross-process consumer group, or exactly-once delivery across processes —
  the offset/replay mechanics model those concepts, they don't implement a
  real distributed log (no Kafka, no database).
- **No real fare data feed.** Events are whatever callers POST; there is no
  GDS/airline/KAYAK feed integration, scraping, or scheduling.
- **Median is exact, not approximate**: all prices per route+date are kept in
  a sorted array in memory, which would not scale to high-volume routes the
  way a streaming quantile sketch (e.g. t-digest) would.
- **Rules are synchronous and in-process**; the "outbox" is an in-memory list,
  not a transactional outbox with a downstream publisher, retries, or DLQ.
- **Java-comparable backend, implemented in Node**: the target JD is a Java
  (or comparable backend language) role; this is a comparable-backend
  implementation in plain Node.js (v24, standard library only, `node:test`),
  not a JVM service — no Spring, no JVM concurrency model.
- No auth, no rate limiting, no persistence guarantees beyond the optional
  file mirror; timestamps are trusted as supplied by the caller.
