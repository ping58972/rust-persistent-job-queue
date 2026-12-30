# Persistent Rust Job Queue

A loopback HTTP service that runs bounded background jobs and recovers interrupted work from SQLite.

## Measured results

A process-kill test completed 4/4 jobs after restart, retried the two interrupted jobs, and returned HTTP 429 when the queue was full.

Two jobs were running and two were queued at the kill point. Attempt counts [2, 2, 1, 1] and results [1, 4, 9, 16] were verified via HTTP after the restart.

![Measured results from the reproducible run](docs/results.png)

The raw outputs are available as [`results.txt`](docs/results.txt).

## Demo

[Watch the 15-second silent demo](docs/demo.mp4). The video uses the recorded results and shows how to run the project.

```bash
git clone https://github.com/ping58972/rust-persistent-job-queue.git
cd rust-persistent-job-queue
cargo build --locked --release
python3 scripts/restart_demo.py target/release/rust-persistent-job-queue
```

## Design

![Flow through the project's main components](docs/architecture.png)

Run `cargo run --locked -- --db jobs.db --port 7878 --workers 2 --capacity 100`. Submit with `curl -H 'Content-Type: application/json' -d '{"value":7,"delay_ms":50}' http://127.0.0.1:7878/jobs`. The prototype squares a signed 32-bit integer after the requested delay. Recovery can execute a job again, so its square workload is replay-safe. The service binds to loopback and keeps completed jobs in the database.

## Skills demonstrated

| Skill | How the project applies it | Evidence |
| --- | --- | --- |
| REST API | Axum exposes POST /jobs and GET /jobs/{id}. Serde handles JSON. Capacity exhaustion returns HTTP 429, and an unknown ID returns HTTP 404. | [`src/main.rs`](src/main.rs) |
| Bounded concurrency | A fixed Tokio worker pool polls atomic SQL claims. SQLite calls use spawn_blocking and a shared mutex. The active-job capacity counts both queued and running jobs. | [`src/lib.rs`](src/lib.rs) |
| Persistence and recovery | SQLite uses WAL and FULL synchronous mode. Startup requeues running jobs. A sidecar advisory lock enforces one cooperating service per database path. | [`src/lib.rs`](src/lib.rs) |
| Process testing | A Python standard-library script submits jobs over HTTP, kills the service with work in flight, restarts it using the same database, and verifies persisted results and retries. | [`scripts/restart_demo.py`](scripts/restart_demo.py) |

**Stack** · Rust · Tokio · Axum · SQLite · REST API · Concurrency · Recovery Testing · Cargo · rustfmt · Clippy · Git

## Verification

```bash
cargo fmt --all -- --check
cargo test --all-targets --locked
cargo clippy --all-targets --locked -- -D warnings
```

2 Rust tests passed locally with Rust 1.101.0 on macOS 26.7.3 (Apple M4). The demo output and [machine-readable skills and evidence index](docs/evidence.json) are available in the repository.

## Project context

This portfolio prototype was developed with AI assistance. The source, tests, public demo inputs, and captured output document the implementation.
