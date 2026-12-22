"""Prepared PostgreSQL statements for the analytical sinks."""

LATEST_SQL = """
    INSERT INTO public.equipment_latest AS current (
        device_id, event_id, event_time, published_at, readings, has_anomaly
    ) VALUES (?, ?::uuid, public.factory_timestamp_ms(?), public.factory_timestamp_ms(?), ?::jsonb, ?)
    ON CONFLICT (device_id) DO UPDATE SET
        event_id = EXCLUDED.event_id, event_time = EXCLUDED.event_time, published_at = EXCLUDED.published_at,
        readings = EXCLUDED.readings, has_anomaly = EXCLUDED.has_anomaly, first_persisted_at = clock_timestamp()
    WHERE (EXCLUDED.event_time, EXCLUDED.event_id) > (current.event_time, current.event_id)
"""

WINDOW_SQL = """
    CALL public.persist_final_window(?, ?, public.factory_timestamp_ms(?),
                                     public.factory_timestamp_ms(?), ?, ?::jsonb)
"""

ANOMALY_SQL = """
    INSERT INTO public.anomalies (
        device_id, event_id, sensor, event_time, value, threshold, direction, profile_version, detected_at
    ) VALUES (?, ?::uuid, ?, public.factory_timestamp_ms(?), ?, ?, ?, ?, public.factory_timestamp_ms(?))
    ON CONFLICT DO NOTHING
"""
