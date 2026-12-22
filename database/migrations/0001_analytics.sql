CREATE TABLE public.equipment (
    device_id text PRIMARY KEY,
    device_type text NOT NULL CHECK (device_type IN (
        'electric_motor', 'hydraulic_pump', 'compressor', 'conveyor', 'industrial_cooling_system'
    )),
    display_name text NOT NULL,
    profile_version integer NOT NULL CHECK (profile_version > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE public.equipment_latest (
    device_id text PRIMARY KEY REFERENCES public.equipment (device_id),
    event_id uuid NOT NULL,
    event_time timestamptz NOT NULL,
    published_at timestamptz NOT NULL,
    first_persisted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    readings jsonb NOT NULL CHECK (jsonb_typeof(readings) = 'object'),
    has_anomaly boolean NOT NULL
);

CREATE TABLE public.window_aggregates (
    device_id text NOT NULL REFERENCES public.equipment (device_id),
    window_kind text NOT NULL CHECK (window_kind IN ('tumbling_10s', 'sliding_60s_10s')),
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    event_count bigint NOT NULL CHECK (event_count > 0),
    stats jsonb NOT NULL CHECK (jsonb_typeof(stats) = 'object'),
    computed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (device_id, window_kind, window_start),
    CHECK (window_end > window_start),
    CHECK (window_end - window_start = CASE window_kind
        WHEN 'tumbling_10s' THEN interval '10 seconds' ELSE interval '60 seconds'
    END),
    CHECK (mod(extract(epoch FROM window_start), 10) = 0)
);

CREATE TABLE public.anomalies (
    device_id text NOT NULL REFERENCES public.equipment (device_id),
    event_id uuid NOT NULL,
    sensor text NOT NULL CHECK (sensor IN (
        'temperature_c', 'vibration_mm_s', 'pressure_bar', 'humidity_pct', 'power_kw'
    )),
    event_time timestamptz NOT NULL,
    value double precision NOT NULL CHECK (value > '-Infinity' AND value < 'Infinity'),
    threshold double precision NOT NULL CHECK (threshold > '-Infinity' AND threshold < 'Infinity'),
    direction text NOT NULL CHECK (
        (direction = 'below' AND value < threshold) OR (direction = 'above' AND value > threshold)
    ),
    profile_version integer NOT NULL CHECK (profile_version > 0),
    detected_at timestamptz NOT NULL,
    PRIMARY KEY (device_id, event_id, sensor)
);

CREATE INDEX equipment_type_id_idx ON public.equipment (device_type, device_id);
CREATE INDEX equipment_latest_time_idx ON public.equipment_latest (event_time);
CREATE INDEX windows_kind_end_device_idx ON public.window_aggregates (window_kind, window_end, device_id);
CREATE INDEX windows_device_kind_end_idx ON public.window_aggregates (device_id, window_kind, window_end);
CREATE INDEX windows_end_idx ON public.window_aggregates (window_end);
CREATE INDEX anomalies_time_key_idx ON public.anomalies (event_time DESC, device_id, event_id, sensor);
CREATE INDEX anomalies_device_time_idx ON public.anomalies (device_id, event_time DESC, event_id, sensor);

-- Splitting whole days from milliseconds avoids rounding a large microsecond interval.
CREATE FUNCTION public.factory_timestamp_ms(ms bigint)
RETURNS timestamptz
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN (timestamp '1970-01-01' + (ms / 86400000) * interval '1 day'
        + (ms % 86400000) * interval '1 millisecond') AT TIME ZONE 'UTC';
