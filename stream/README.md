# GamePulse LiveOps stream

Kafka game.events.v1 -> Flink Java DataStream -> PostgreSQL live tables.

From the repository root in PowerShell, with Docker Desktop running:

    .\scripts\flink-smoke.ps1

The test uses fresh named volumes and stops only its own containers. It verifies 12
cohorts, first-start cohorts and out-of-order arrivals, a replayed completion,
an alert after two affected cohorts, the insufficient-sample guard, late event
deduplication, and completed checkpoint metadata. The input is synthetic.

## Run the project
1. Run `docker compose up -d --wait kafka postgres`.
2. Apply the migration (PowerShell):
   `Get-Content -Raw db/live.sql | docker compose exec -T postgres psql -U gamepulse -d gamepulse -v ON_ERROR_STOP=1`
3. Create the topic with the Python sender, e.g. `docker compose run --rm worker send`.
4. Start Flink: `docker compose -f compose.yaml -f compose.flink.yaml up -d --build flink-jobmanager flink-taskmanager`.
5. Query `live.tutorial_cohorts`, `live.release_alerts`, and `live.late_tutorial_events`.
   Use the isolated smoke for a reproducible multi-cohort fixture, not a populated topic.

## Semantics and limits
- Session ID is the Kafka key. First tutorial start establishes UTC minute and
  device/version. One completion per session is counted in the two-minute
  event-time observation window; duplicate event IDs within active sessions
  cannot increase counts. Conflicting duplicates in an active session fail fast.
- A cohort closes at minute end + 2 minutes. The watermark trails the latest
  observed event timestamp by 15 seconds. An idle partition cannot stall active
  peers; if all input is idle, timers wait for more data. The synthetic fixture
  uses a non-tutorial session event to advance the watermark, not a wall timer.
- Completed session state is cleared; a ten-minute event-time tombstone handles
  near-term arrivals for closed sessions. Very old arrivals without session
  state are classified using the latest possible owning cohort. Event identity
  across unrelated session IDs belongs in the raw quality/reconciliation layer.
- Database writes are keyed, idempotent upserts, not end-to-end exactly-once.
  Checkpoint metadata is on a named local volume. Savepoint/restore and killing
  a TaskManager mid-stream are separate recovery tests. The JDBC sink commits
  per row, with no production throughput claim. No Airflow or official replay
  publishing is included here.
- The version-pair comparison is explicit (2.0.0 vs 1.9.4): both groups need
  100+ sessions; >=30 percentage points in two adjacent cohorts triggers an alert.

