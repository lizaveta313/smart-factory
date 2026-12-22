-- Stage 6 prepared query examples. The Stage 7 runtime SQL lives in backend/repository.py.
-- All time ranges use [from, to), with timezone-aware arguments.

-- $1 type or NULL, $2 previous device_id or NULL, $3 page size, $4 as_of.
PREPARE equipment_page (text, text, integer, timestamptz) AS
SELECT e.device_id, e.device_type, e.display_name, e.profile_version,
       l.event_id, l.event_time, l.published_at, l.first_persisted_at, l.readings, l.has_anomaly,
       CASE
           WHEN l.event_time IS NULL THEN 'no_data'
           WHEN l.event_time < $4 - interval '30 seconds' THEN 'inactive'
           WHEN l.has_anomaly THEN 'warning'
           ELSE 'normal'
       END AS status
FROM public.equipment AS e
LEFT JOIN public.equipment_latest AS l USING (device_id)
WHERE ($1 IS NULL OR e.device_type = $1) AND ($2 IS NULL OR e.device_id > $2)
ORDER BY e.device_id
LIMIT $3;

-- $1 device_id. Includes a device without telemetry.
PREPARE equipment_by_id (text) AS
SELECT e.device_id, e.device_type, e.display_name, e.profile_version,
       l.event_id, l.event_time, l.published_at, l.first_persisted_at, l.readings, l.has_anomaly
FROM public.equipment AS e
LEFT JOIN public.equipment_latest AS l USING (device_id)
WHERE e.device_id = $1;

-- $1 device_id, $2 tumbling_10s or sliding_60s_10s, $3 from, $4 to, $5 limit.
PREPARE equipment_history (text, text, timestamptz, timestamptz, integer) AS
SELECT device_id, window_kind, window_start, window_end, event_count, stats
FROM public.window_aggregates
WHERE device_id = $1 AND window_kind = $2 AND window_end >= $3 AND window_end < $4
ORDER BY window_end
LIMIT $5;

-- $1 from, $2 to, $3 limit.
PREPARE anomalies_by_period (timestamptz, timestamptz, integer) AS
SELECT device_id, event_id, sensor, event_time, value, threshold, direction, profile_version, detected_at
FROM public.anomalies
WHERE event_time >= $1 AND event_time < $2
ORDER BY event_time DESC, device_id, event_id, sensor
LIMIT $3;

-- $1 device_id, $2 limit.
PREPARE latest_anomalies_by_device (text, integer) AS
SELECT device_id, event_id, sensor, event_time, value, threshold, direction, profile_version, detected_at
FROM public.anomalies
WHERE device_id = $1
ORDER BY event_time DESC, event_id, sensor
LIMIT $2;

-- $1 from, $2 to, $3 as_of, $4 device_id or NULL, $5 device_type or NULL.
PREPARE overview (timestamptz, timestamptz, timestamptz, text, text) AS
WITH scope AS (
    SELECT device_id FROM public.equipment
    WHERE ($4 IS NULL OR device_id = $4) AND ($5 IS NULL OR device_type = $5)
)
SELECT
    (SELECT count(*) FROM scope) AS known_devices,
    (SELECT count(*) FROM scope JOIN public.equipment_latest AS l USING (device_id)
     WHERE l.event_time >= $3 - interval '30 seconds') AS active_devices,
    (SELECT coalesce(sum(w.event_count), 0) FROM scope JOIN public.window_aggregates AS w USING (device_id)
     WHERE w.window_kind = 'tumbling_10s' AND w.window_end >= $1 AND w.window_end < $2) AS finalized_events,
    (SELECT count(*) FROM scope JOIN public.anomalies AS a USING (device_id)
     WHERE a.event_time >= $1 AND a.event_time < $2) AS anomaly_count;

-- $1 sample start, $2 sample end. Publication time bounds isolate recent live observations.
PREPARE latest_write_sample (timestamptz, timestamptz) AS
WITH live AS (
    SELECT published_at, extract(epoch FROM first_persisted_at - published_at) * 1000 AS ms
    FROM public.equipment_latest
    WHERE first_persisted_at >= $1 AND first_persisted_at < $2
      AND published_at >= $1 AND published_at < $2
)
SELECT count(*) AS samples, min(published_at) AS from_ts, max(published_at) AS to_ts, min(ms) AS minimum_ms,
       avg(ms) AS average_ms,
       CASE WHEN min(ms) >= 0 THEN percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) END AS median_ms,
       CASE WHEN min(ms) >= 0 AND count(*) >= 20 THEN percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) END AS p95_ms,
       max(ms) AS maximum_ms, coalesce(bool_or(ms < 0), false) AS clock_skew
FROM live;
