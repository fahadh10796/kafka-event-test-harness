# Changelog

All notable changes to this project are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versioning follows [Semantic Versioning](https://semver.org/).

## [0.1.0] - 2026-12-26

### Added

- In-memory publish → consume → schema-validate → store → assert → enquiry
  pipeline (stdlib only), demo: `stored=3 errors=1`.
- Schema validation with all-errors-at-once reasons; invalid events routed to
  an error store; idempotent store keyed by unique `event_id`.
- Polling verification helpers (`wait_for_event`, `wait_for_error`) and
  field-level assertions — no fixed sleeps.
- Robot Framework keyword library and `.robot` suite (keyword library tested;
  the `.robot` suite itself not yet executed — Robot Framework not installed
  in the verification environment).
- Optional real-Kafka mode via Docker Compose (KRaft) — provided, not yet run
  in the verification environment.
- 13 unit tests, GitHub Actions CI and terminal demo image (`docs/demo.svg`).
