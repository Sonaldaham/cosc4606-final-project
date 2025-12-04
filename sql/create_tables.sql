-- Fact table
CREATE TABLE IF NOT EXISTS cleaned_games (
    appid BIGINT,
    name TEXT,
    release_date TEXT,
    price DOUBLE PRECISION,
    positive BIGINT,
    negative BIGINT,
    score_rank DOUBLE PRECISION,
    avg_playtime_forever BIGINT,
    developers TEXT,
    publishers TEXT,
    genres TEXT,
    user_score DOUBLE PRECISION,
    ingest_timestamp TIMESTAMP
);

-- Summary tables
CREATE TABLE IF NOT EXISTS games_by_genre (
    genre TEXT,
    num_games BIGINT,
    avg_price DOUBLE PRECISION,
    avg_playtime DOUBLE PRECISION,
    avg_score_rank DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS developer_stats (
    developer TEXT,
    num_games BIGINT,
    avg_positive_reviews DOUBLE PRECISION,
    avg_negative_reviews DOUBLE PRECISION,
    avg_price DOUBLE PRECISION,
    avg_user_score DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS price_review_buckets (
    price_bucket TEXT,
    num_games BIGINT,
    avg_positive_ratio DOUBLE PRECISION,
    avg_playtime DOUBLE PRECISION
);