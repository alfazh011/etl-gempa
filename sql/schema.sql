CREATE TABLE IF NOT EXISTS event_reports (
    id              BIGSERIAL PRIMARY KEY,
    event_id        BIGINT,                      -- diisi nanti oleh tahap matching
    source          TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    time_utc        TIMESTAMPTZ NOT NULL,
    lat             DOUBLE PRECISION NOT NULL,
    lon             DOUBLE PRECISION NOT NULL,
    depth_km        DOUBLE PRECISION,
    magnitude       DOUBLE PRECISION,
    place           TEXT,
    severity        TEXT,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, source_event_id)             -- kunci idempotensi
);

CREATE TABLE IF NOT EXISTS news_articles (
    id           BIGSERIAL PRIMARY KEY,
    url          TEXT NOT NULL UNIQUE,           -- kunci idempotensi
    title        TEXT,
    summary      TEXT,
    published_at TIMESTAMPTZ,
    source_feed  TEXT,
    keywords     TEXT[],
    locations    TEXT[],
    ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);