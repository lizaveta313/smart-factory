SELECT (SELECT count(*) FROM public.equipment) AS equipment,
       (SELECT count(*) FROM public.equipment_latest) AS latest,
       (SELECT count(*) FROM public.window_aggregates WHERE window_kind = 'tumbling_10s') AS tumbling,
       (SELECT count(*) FROM public.window_aggregates WHERE window_kind = 'sliding_60s_10s') AS sliding,
       (SELECT count(*) FROM public.anomalies) AS anomalies,
       (SELECT count(*) FROM public.window_result_conflicts) AS conflicted_windows;

SELECT relname, pg_table_size(relid) AS table_bytes, pg_indexes_size(relid) AS index_bytes
FROM pg_stat_user_tables WHERE schemaname = 'public'
  AND relname IN ('equipment', 'equipment_latest', 'window_aggregates', 'anomalies', 'window_result_conflicts')
ORDER BY relname;

SELECT
    (SELECT clock_timestamp() - max(first_persisted_at) FROM public.equipment_latest) AS latest_write_age,
    (SELECT clock_timestamp() - max(computed_at) FROM public.window_aggregates) AS last_window_write_age,
    (SELECT clock_timestamp() - max(detected_at) FROM public.anomalies) AS last_detection_age,
    (SELECT clock_timestamp() - max(first_detected_at) FROM public.window_result_conflicts) AS last_conflict_age;

SELECT c.device_id, c.window_kind, c.window_start, w.window_end, w.event_count AS canonical_count,
       w.stats AS canonical_stats, w.computed_at, c.incoming_event_count, c.incoming_stats, c.first_detected_at
FROM public.window_result_conflicts AS c
JOIN public.window_aggregates AS w USING (device_id, window_kind, window_start)
ORDER BY c.first_detected_at DESC LIMIT 50;
