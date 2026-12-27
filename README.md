# Kafka Event Test Harness

[![CI](https://github.com/fahadh10796/kafka-event-test-harness/actions/workflows/ci.yml/badge.svg)](https://github.com/fahadh10796/kafka-event-test-harness/actions/workflows/ci.yml)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**A runnable test harness for an event-driven flow: publish → consume →
schema-validate → store → assert in DB → enquiry API check**, with bad events
routed to an error store together with the rejection reason.

It runs **out of the box with no broker and no dependencies** (Python 3.10+
standard library only, in-memory mode), and the same code can be pointed at a
real Kafka broker via Docker Compose.

## Results (verified run, 2026-12-26)

| Check | Command | Result |
|---|---|---|
| Demo (3 valid + 1 invalid event) | `python3 main.py` | **PASS — `stored=3  errors=1`**, exit `0` |
| Enquiry API | (in demo) | search → `200`, 2 events; get → `200`; unknown id → `404` |
| Unit tests | `python3 -m unittest discover -s tests` | **13 tests, OK** |
| Robot Framework suite | `robot tests/robot/event_flow.robot` | **Not executed** — Robot Framework not installed in the verification environment; the keyword library it drives is covered by the unit tests |
| Real Kafka (Docker) | `docker compose up -d` | **Not run** in the verification environment — provided as an optional mode |

![Terminal demo — sample in-memory run](docs/demo.svg)

*Sample run captured from `python3 main.py`; event IDs are random per run and
all data is generic/synthetic. This is a sanitised portfolio project, not
production code from any employer.*

## Quickstart

```bash
python3 main.py
```

That is the whole setup — no installs, no broker. (`python3 -m harness` is
equivalent.)

> Suggested GitHub topics: `kafka` `event-driven` `sdet` `test-automation`
> `python` `robot-framework` `qa-automation`

## Architecture

```mermaid
flowchart LR
    T[Test / demo] -->|publish event| P[Producer]
    P --> B[(Topic: customer-events<br/>in-memory queue or Kafka)]
    B --> C[Consumer thread]
    C --> V{Schema valid?}
    V -->|yes| DB[(Event store<br/>sqlite)]
    V -->|no| ERR[(Error store<br/>event + reason)]
    T -->|poll by unique event_id| DB
    T -->|search / get| API[Enquiry API<br/>mock, in-process]
    API --> DB
```

| Piece | File | Role |
|---|---|---|
| Producer / consumer interfaces + in-memory & Kafka adapters | `harness/bus.py` | The only part that changes between in-memory and real Kafka |
| Schema validation | `harness/schema.py` | Required fields, event types, amount, currency, ISO-8601 timestamp |
| Event + error store | `harness/store.py` | sqlite (in-memory by default); duplicate `event_id` is idempotent |
| Enquiry API | `harness/enquiry.py` | Mock REST-shaped search/get (`200`/`404`) over the store |
| Pipeline + polling assertions | `harness/pipeline.py` | Consumer thread, `wait_for_event`, `wait_for_error`, `assert_event_fields` |
| Robot Framework keywords | `harness/robot_keywords.py` | Same flow as Robot keywords |
| Demo | `main.py` | Publishes 3 valid + 1 invalid event and verifies everything |

## Features

- **Poll, never sleep** — verification polls for the unique `event_id` with a
  timeout; failures report stored/error counts.
- **Error store with reasons** — invalid events are kept with a human-readable
  rejection reason, and tests assert on that too.
- **Idempotent store** — re-delivery of the same `event_id` is ignored (first
  copy wins), matching at-least-once delivery.
- **Enquiry API check** — verified the way a support user sees it, not only by
  peeking at the database.
- **Robot Framework keywords** over the identical pipeline.
- **Real-Kafka swap** — only producer/consumer construction changes.

## Why

Testing event pipelines is where flaky tests are born: publish an event, then
`sleep(5)` and hope it landed. This harness shows the reliable pattern instead:

- Every test event carries a **unique `event_id`**.
- Verification **polls with a timeout** until that exact event appears — no
  fixed sleeps, no guessing.
- Assertions are **field-level** and report every mismatch at once.
- Invalid events are not silently dropped: they land in an error store with a
  human-readable reason.
- The flow is verified through an **enquiry (search) API**, not only the DB.

### Event shape

```json
{
  "event_id": "evt-bb4c2b24ff70",
  "customer_id": "cust-1001",
  "event_type": "balance_adjustment",
  "amount": 250.00,
  "currency": "INR",
  "occurred_at": "2026-12-26T10:00:00+00:00"
}
```

`event_type` is one of `balance_adjustment`, `payment_received`,
`refund_issued`; `currency` is a 3-letter uppercase code; `amount` is a
non-zero number; `occurred_at` is ISO-8601.

## Demo output (real run)

```text
Kafka Event Test Harness -- in-memory demo
====================================================
[publish] evt-3404c17456bf  balance_adjustment cust-1001  250.00 INR
[publish] evt-68510b93a5c1  payment_received   cust-1001  999.50 INR
[publish] evt-b0468a3f74a5  refund_issued      cust-2002  120.00 USD
[publish] evt-8fda416314a1  balance_adjustment cust-3003  250.00 rupees  (invalid on purpose)
[stored ] evt-3404c17456bf  fields match published event
[stored ] evt-68510b93a5c1  fields match published event
[stored ] evt-b0468a3f74a5  fields match published event
[enquiry] search customer_id=cust-1001 -> 200, 2 events
[enquiry] get by event_id -> 200; unknown id -> 404
[error  ] evt-8fda416314a1  rejected: currency must be a 3-letter uppercase code, got 'rupees'
----------------------------------------------------
stored=3  errors=1
PASS: publish -> consume -> validate -> store -> assert -> enquiry
```

### Unit tests

```bash
python3 -m unittest discover -s tests -v
```

13 tests covering the valid flow end to end, enquiry filtering and `404`,
duplicate delivery (idempotency), bad events landing in the error store with
reasons, polling timeout behaviour, field-level assertion messages, and schema
rules. CI (GitHub Actions) runs the tests plus the demo on Python 3.10 and
3.12 for every push and pull request.

### Robot Framework tests

```bash
pip install robotframework
robot tests/robot/event_flow.robot
```

`tests/robot/event_flow.robot` drives the identical pipeline through the
keyword library in `harness/robot_keywords.py` (`Publish Valid Event`,
`Event Should Be Stored`, `Enquiry Should Return Event`,
`Bad Event Should Be In Error Store`). Still in-memory — no broker needed.
Honest status: the keyword library is exercised by the unit tests, but the
`.robot` suite itself has **not been executed** yet (Robot Framework was not
installed in the verification environment).

### Real Kafka mode (optional, not yet run)

```bash
docker compose up -d                 # single-broker Kafka, KRaft mode
pip install -r requirements-kafka.txt
```

`docker-compose.yml` runs `apache/kafka:3.9.0` as a single broker+controller
(KRaft, no ZooKeeper) on `localhost:9092`. Only the producer/consumer
construction changes — validation, store, enquiry API and assertions are
untouched, because the pipeline depends on the small `Producer`/`Consumer`
interfaces in `harness/bus.py`:

```python
from harness.bus import KafkaConsumerAdapter, KafkaProducerAdapter
from harness.pipeline import EventPipeline, make_event, wait_for_event

pipeline = EventPipeline(
    producer=KafkaProducerAdapter("localhost:9092"),
    consumer=KafkaConsumerAdapter("customer-events", "localhost:9092"),
).start()

event = make_event(customer_id="cust-1001", amount=250.00)
pipeline.publish(event)
stored = wait_for_event(pipeline.store, event["event_id"], timeout=15.0)
pipeline.stop()
```

Stop the broker with `docker compose down`. This mode is provided but was
**not run** in the verification environment, so treat it as untested until you
run it.

## What this proves

- Reliable async verification: unique correlation IDs + bounded polling
  instead of sleeps — the core anti-flakiness pattern for event pipelines.
- Negative-path testing as a first-class citizen: bad events, rejection
  reasons, duplicates and `404`s are asserted, not ignored.
- Testability by design: small producer/consumer interfaces make in-memory CI
  runs and real-broker runs share every line of assertion logic.

## Design decisions

- **In-memory by default, real broker by swap.** Fast, deterministic CI runs
  with zero setup; the adapter interface keeps the real-Kafka path honest
  instead of theoretical.
- **Poll, never sleep.** `wait_for_event` polls for the unique `event_id` with
  a timeout and fails with stored/error counts, so a failure tells you whether
  the event was rejected, delayed, or never arrived.
- **JSON round-trip in the in-memory producer.** Non-serialisable payloads fail
  at publish time, like they would on a real wire.
- **Explicit schema validation, all errors at once.** A bad event reports every
  problem in one reason string — easier to assert on and to debug than
  fail-fast or a generic "invalid" from a schema library.
- **Idempotent store.** `event_id` is the primary key and re-delivery is
  ignored (first copy wins), matching at-least-once delivery semantics.
- **Enquiry API as a mock with REST shape.** Tests read like API tests
  (`status` + `body`) without needing an HTTP server; swapping in a real HTTP
  client later changes only that class.
- **Stdlib only.** `queue`, `sqlite3`, `threading`, `unittest` — nothing to
  install, nothing to break. Kafka and Robot Framework are optional extras.

## What I learned

- The error path needs the same assertion quality as the happy path — a
  rejection reason you can assert on is what separates "dropped" from
  "rejected for a known reason".
- Idempotency belongs in the test design from day one: at-least-once delivery
  means duplicates are normal traffic, not an edge case.
- A tiny interface seam (`Producer`/`Consumer`) buys both fast CI and an
  honest path to a real broker — no mocking framework required.

## Caveats and limits (honest)

- **Default mode is in-memory**: an in-process queue, sqlite store and mock
  enquiry API. No broker, network or API key is involved; all data is generic
  and synthetic.
- **Real-Kafka Docker mode is provided but not yet run** in the verification
  environment.
- **The `.robot` suite is not yet executed** (Robot Framework not installed
  there); its keyword library is covered by the unit tests.
- Hand-written schema validation, single topic, no partitioning/offset
  management — see Roadmap for the production version.

## Roadmap

What a production version of this pattern adds, and this demo deliberately
leaves out:

- **Schema registry** (e.g. Avro/JSON Schema with compatibility checks) instead
  of hand-written validation; consumer rejects or quarantines incompatible
  versions.
- **Dead-letter topic** instead of (or in addition to) an error table, with
  replay tooling for fixed events.
- **Offset management & exactly-once**: manual offset commits after the DB
  write, transactional producer/outbox pattern where the stakes justify it.
- **Partitioning by key** (`customer_id` here) for per-customer ordering, plus
  consumer-group scaling and lag monitoring.
- **Retention/TTL and partitioning of the store** by date/customer, indexes for
  the enquiry queries, and auth/rate-limiting on the enquiry API.
- **Observability**: consumer lag, validation-failure rate, and end-to-end
  latency (publish → enquiry-visible) as metrics/alerts, with the unique
  `event_id` as the correlation id in logs and traces.
- **Contract tests** between producers and consumers, and chaos/failover tests
  (broker restart, rebalance mid-flow) on top of the same polling assertions.
- Execute the Robot suite and the Docker/Kafka mode in CI.

## Project layout

```text
.
├── main.py                     # demo entry point
├── docker-compose.yml          # optional real Kafka (KRaft, 1 broker)
├── requirements.txt            # (empty: stdlib only)
├── requirements-kafka.txt      # optional kafka-python
├── docs/demo.svg               # terminal image from a real sample run
├── harness/
│   ├── bus.py                  # producer/consumer interfaces + adapters
│   ├── schema.py               # event validation
│   ├── store.py                # sqlite event + error store
│   ├── enquiry.py              # mock enquiry API
│   ├── pipeline.py             # pipeline + polling assertions
│   └── robot_keywords.py       # Robot Framework keyword library
└── tests/
    ├── test_harness.py         # unittest suite (in-memory)
    └── robot/event_flow.robot  # Robot Framework suite
```

## Built with

Python 3.10+ standard library (`queue`, `sqlite3`, `threading`, `unittest`) ·
GitHub Actions CI · Mermaid diagrams. Optional: Robot Framework, Kafka
(Docker Compose, KRaft) + `kafka-python`.

## Contributing and changelog

See [CONTRIBUTING.md](CONTRIBUTING.md) and [CHANGELOG.md](CHANGELOG.md).

## Author

Jasim Fahadh — Senior SDET / QA Automation Engineer (8+ years), Chennai.
Python, Robot Framework, Kafka, Kubernetes, telecom BSS, MCP-based agents.

## License

MIT — see [LICENSE](LICENSE). Copyright (c) 2026 Jasim Fahadh.
