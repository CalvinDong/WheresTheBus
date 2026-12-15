-- Serving database: the copy of Gold that the API reads.
-- Written by pipelines/wtb/serving.py, read by api/ (and its tests). Snowflake later.

CREATE TABLE meta (
    key   TEXT PRIMARY KEY,
    value TEXT
);

CREATE TABLE routes (
    route_id    TEXT PRIMARY KEY,
    short_name  TEXT,
    long_name   TEXT,
    route_type  INTEGER
);

CREATE TABLE segment_geometry (
    route_id        TEXT    NOT NULL,
    direction_id    INTEGER NOT NULL,
    from_stop_id    TEXT    NOT NULL,
    to_stop_id      TEXT    NOT NULL,
    from_stop_name  TEXT,
    to_stop_name    TEXT,
    coordinates     TEXT    NOT NULL,  -- JSON array of [lon, lat]
    length_m        REAL,
    PRIMARY KEY (route_id, direction_id, from_stop_id, to_stop_id)
);

CREATE TABLE segment_delay (
    route_id                  TEXT    NOT NULL,
    direction_id              INTEGER NOT NULL,
    from_stop_id              TEXT    NOT NULL,
    to_stop_id                TEXT    NOT NULL,
    day_type                  TEXT    NOT NULL,  -- weekday | saturday | sunday | all
    hour                      INTEGER,           -- 0-23 Sydney time; NULL = all hours
    samples                   INTEGER NOT NULL,
    trips                     INTEGER NOT NULL,
    median_delay_added        REAL,
    p90_delay_added           REAL,
    mean_delay_added          REAL,
    median_scheduled_seconds  REAL,
    median_actual_seconds     REAL,
    share_adding_over_60s     REAL,
    samples_both_passed       INTEGER NOT NULL,
    first_service_date        TEXT,
    last_service_date         TEXT
);

CREATE INDEX segment_delay_route ON segment_delay (route_id, day_type, hour);
CREATE INDEX segment_delay_rank ON segment_delay (day_type, hour, median_delay_added);
