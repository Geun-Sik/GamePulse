-- Safe to run on an existing database; the raw and official schemas are untouched.
CREATE SCHEMA IF NOT EXISTS live;

CREATE TABLE IF NOT EXISTS live.tutorial_cohorts (
    cohort_minute_utc timestamptz NOT NULL,
    app_version text NOT NULL,
    device_family text NOT NULL,
    started bigint NOT NULL CHECK (started > 0),
    completed bigint NOT NULL CHECK (completed BETWEEN 0 AND started),
    PRIMARY KEY (cohort_minute_utc, app_version, device_family)
);

CREATE TABLE IF NOT EXISTS live.late_tutorial_events (
    event_id uuid PRIMARY KEY,
    event_ts timestamptz NOT NULL,
    session_id uuid NOT NULL,
    event_type text NOT NULL,
    seen_watermark timestamptz NOT NULL
);

CREATE OR REPLACE VIEW live.release_alerts AS
WITH compared AS (
    SELECT n.cohort_minute_utc, n.device_family, n.started AS new_started,
           n.completed AS new_completed, o.started AS old_started, o.completed AS old_completed,
           CASE WHEN n.started >= 100 AND o.started >= 100
                THEN (100.0 * o.completed / o.started) - (100.0 * n.completed / n.started)
                END AS gap_pp
    FROM live.tutorial_cohorts n
    LEFT JOIN live.tutorial_cohorts o
      ON o.cohort_minute_utc = n.cohort_minute_utc AND o.device_family = n.device_family
     AND o.app_version = '1.9.4'
    WHERE n.app_version = '2.0.0'
), previous AS (
    SELECT *, lag(cohort_minute_utc) OVER w AS previous_minute, lag(gap_pp) OVER w AS previous_gap
    FROM compared WINDOW w AS (PARTITION BY device_family ORDER BY cohort_minute_utc)
)
SELECT *, CASE WHEN gap_pp IS NULL THEN 'insufficient_sample'
               WHEN gap_pp >= 30 AND previous_gap >= 30
                AND cohort_minute_utc = previous_minute + interval '1 minute' THEN 'alert'
               WHEN gap_pp >= 30 THEN 'watch'
               ELSE 'normal' END AS status
FROM previous;
