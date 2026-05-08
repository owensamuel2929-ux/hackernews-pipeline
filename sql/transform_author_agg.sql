INSERT INTO fact_author_daily (author, fetched_date, story_count, total_score, best_rank)
SELECT
    author,
    fetched_date,
    COUNT(*)        AS story_count,
    SUM(score)      AS total_score,
    MIN(rank)       AS best_rank
FROM raw_stories
WHERE fetched_date = '{{ ds }}'
GROUP BY author, fetched_date
ON CONFLICT (author, fetched_date)
DO UPDATE SET
    story_count = EXCLUDED.story_count,
    total_score = EXCLUDED.total_score,
    best_rank   = EXCLUDED.best_rank;
