-- View 1: Top 10 genres by number of games
CREATE OR REPLACE VIEW v_top_genres AS
SELECT *
FROM games_by_genre
ORDER BY num_games DESC
LIMIT 10;

-- View 2: Top 10 developers by average user score (min 5 games)
CREATE OR REPLACE VIEW v_top_developers AS
SELECT *
FROM developer_stats
WHERE num_games >= 5
ORDER BY avg_user_score DESC
LIMIT 10;

-- View 3: Price bucket performance
CREATE OR REPLACE VIEW v_price_vs_positive_ratio AS
SELECT *
FROM price_review_buckets
ORDER BY price_bucket;
