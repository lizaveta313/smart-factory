CREATE TABLE public.window_result_conflicts (
    device_id text NOT NULL,
    window_kind text NOT NULL,
    window_start timestamptz NOT NULL,
    incoming_event_count bigint NOT NULL CHECK (incoming_event_count > 0),
    incoming_stats jsonb NOT NULL CHECK (jsonb_typeof(incoming_stats) = 'object'),
    first_detected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (device_id, window_kind, window_start),
    FOREIGN KEY (device_id, window_kind, window_start)
        REFERENCES public.window_aggregates (device_id, window_kind, window_start) ON DELETE CASCADE
);

CREATE PROCEDURE public.persist_final_window(
    p_device text, p_kind text, p_start timestamptz, p_end timestamptz, p_count bigint, p_stats jsonb
)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    canonical public.window_aggregates%ROWTYPE;
BEGIN
    LOOP
        INSERT INTO public.window_aggregates (device_id, window_kind, window_start, window_end, event_count, stats)
        VALUES (p_device, p_kind, p_start, p_end, p_count, p_stats)
        ON CONFLICT (device_id, window_kind, window_start) DO NOTHING;
        IF FOUND THEN
            RETURN;
        END IF;

        -- Under READ COMMITTED this statement sees the winner of a concurrent insert.
        -- Hold its key until the conflict record commits. Retry if retention removed it.
        SELECT * INTO canonical FROM public.window_aggregates
        WHERE (device_id, window_kind, window_start) = (p_device, p_kind, p_start)
        FOR KEY SHARE;
        EXIT WHEN FOUND;
    END LOOP;

    IF (canonical.window_end, canonical.event_count, canonical.stats)
        IS DISTINCT FROM (p_end, p_count, p_stats) THEN
        INSERT INTO public.window_result_conflicts (
            device_id, window_kind, window_start, incoming_event_count, incoming_stats
        ) VALUES (p_device, p_kind, p_start, p_count, p_stats)
        ON CONFLICT (device_id, window_kind, window_start) DO NOTHING;
    END IF;
END;
$$;

REVOKE ALL ON PROCEDURE public.persist_final_window(text, text, timestamptz, timestamptz, bigint, jsonb) FROM PUBLIC;
