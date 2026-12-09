CREATE TABLE IF NOT EXISTS revenue_per_minute (
    window_start TIMESTAMP        NOT NULL,
    window_end   TIMESTAMP        NOT NULL,
    category     TEXT             NOT NULL,
    revenue      DOUBLE PRECISION NOT NULL,
    orders       BIGINT           NOT NULL,
    PRIMARY KEY (window_start, category)
);
