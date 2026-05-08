INSERT INTO fact_story_daily (story_id, fetched_date, rank, score, comment_count)
SELECT
    id              AS story_id,
    fetched_date,
    rank,
    score,
    comment_count
FROM raw_stories
WHERE fetched_date = '{{ ds }}'
ON CONFLICT (story_id, fetched_date)
DO UPDATE SET
    rank          = EXCLUDED.rank,
    score         = EXCLUDED.score,
    comment_count = EXCLUDED.comment_count;
