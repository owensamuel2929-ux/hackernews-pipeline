CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_date        DATE PRIMARY KEY,
    completed_at    TIMESTAMP,
    stories_loaded  INT
);
