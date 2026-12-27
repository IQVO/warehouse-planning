-- 0022_shift_projection.up.sql: the in-shift projection (docs/adr/0031).
-- Purely additive; all three tables stay empty while the feature is off.
--
-- shift_backlog_snapshots: the latest PathBacklogObserved per (site, the
-- producer's path id); path_id is its canonical join form.
-- shift_headcount_samples: the PathHeadcountSampled history per (site, path),
-- pruned on insert; counts only, never an associate.
-- shift_projection_states: the last evaluation, the last published snapshot and
-- the raised alerts per (site, path).
CREATE TABLE shift_backlog_snapshots (
    site_id         TEXT COLLATE "C" NOT NULL CHECK (site_id <> ''),
    source_path_id  TEXT COLLATE "C" NOT NULL CHECK (source_path_id <> ''),
    path_id         TEXT COLLATE "C" NOT NULL CHECK (path_id <> ''),
    observed_at     TIMESTAMPTZ      NOT NULL,
    version         BIGINT           NOT NULL CHECK (version >= 1),
    window_nanos    BIGINT           NOT NULL CHECK (window_nanos > 0),
    completed_units BIGINT           NOT NULL CHECK (completed_units >= 0),
    buckets         JSONB            NOT NULL,
    PRIMARY KEY (site_id, source_path_id)
);
CREATE INDEX shift_backlog_snapshots_path ON shift_backlog_snapshots (site_id, path_id);

CREATE TABLE shift_headcount_samples (
    site_id        TEXT COLLATE "C" NOT NULL CHECK (site_id <> ''),
    path_id        TEXT COLLATE "C" NOT NULL CHECK (path_id <> ''),
    version        BIGINT           NOT NULL CHECK (version >= 1),
    observed_at    TIMESTAMPTZ      NOT NULL,
    working_heads  BIGINT           NOT NULL CHECK (working_heads >= 0),
    on_break_heads BIGINT           NOT NULL CHECK (on_break_heads >= 0),
    PRIMARY KEY (site_id, path_id, version)
);
CREATE INDEX shift_headcount_samples_seen ON shift_headcount_samples (site_id, observed_at);

CREATE TABLE shift_projection_states (
    site_id    TEXT COLLATE "C" NOT NULL,
    path_id    TEXT COLLATE "C" NOT NULL,
    projection JSONB,
    published  JSONB,
    latches    JSONB,
    PRIMARY KEY (site_id, path_id)
);
