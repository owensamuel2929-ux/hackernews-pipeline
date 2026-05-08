INSERT INTO fact_domain_daily (domain, fetched_date, story_count, total_score, avg_score, total_comments)
SELECT
    domain,
    fetched_date,
    COUNT(*)                AS story_count,
    SUM(score)              AS total_score,
    ROUND(AVG(score), 2)    AS avg_score,
    SUM(comment_count)      AS total_comments
FROM raw_stories
WHERE fetched_date = '{{ ds }}'
GROUP BY domain, fetched_date
ON CONFLICT (domain, fetched_date)
DO UPDATE SET
    story_count    = EXCLUDED.story_count,
    total_score    = EXCLUDED.total_score,
    avg_score      = EXCLUDED.avg_score,
    total_comments = EXCLUDED.total_comments;
