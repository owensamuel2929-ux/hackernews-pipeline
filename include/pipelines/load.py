import os
import psycopg2
from psycopg2.extras import execute_values


def get_connection():
    """
    Opens a connection to Supabase.
    Inside Airflow: reads credentials from the 'postgres_hackernews' Airflow connection.
    Outside Airflow (local testing): reads POSTGRES_CONN from .env file.
    """
    conn_str = os.getenv("POSTGRES_CONN")
    if conn_str:
        return psycopg2.connect(conn_str)

    # Running inside Airflow — use the registered connection
    from airflow.hooks.base import BaseHook
    c = BaseHook.get_connection("postgres_hackernews")
    return psycopg2.connect(
        host=c.host,
        port=c.port or 6543,
        dbname=c.schema,
        user=c.login,
        password=c.password,
    )


def load_raw_stories(stories: list[dict]) -> None:
    """
    Inserts all fetched stories into the raw_stories staging table.

    We use UPSERT (INSERT ... ON CONFLICT DO UPDATE) instead of plain INSERT.
    This means: if a story with the same (id, fetched_date) already exists,
    update it instead of throwing an error. Safe to re-run the pipeline.
    """
    if not stories:
        print("No stories to load.")
        return

    rows = [
        (
            s["id"],
            s["title"],
            s["score"],
            s["author"],
            s["posted_at"],
            s["url"],
            s["domain"],
            s["comment_count"],
            s["story_type"],
            s["rank"],
            s["fetched_date"],
            s["fetched_at"],
        )
        for s in stories
    ]

    sql = """
        INSERT INTO raw_stories (
            id, title, score, author, posted_at, url,
            domain, comment_count, story_type, rank,
            fetched_date, fetched_at
        )
        VALUES %s
        ON CONFLICT (id, fetched_date)
        DO UPDATE SET
            score         = EXCLUDED.score,
            rank          = EXCLUDED.rank,
            comment_count = EXCLUDED.comment_count,
            fetched_at    = EXCLUDED.fetched_at;
    """

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            execute_values(cur, sql, rows)
        conn.commit()
        print(f"Loaded {len(rows)} stories into raw_stories.")
    finally:
        conn.close()


if __name__ == "__main__":
    # Quick check: connect and count rows in raw_stories
    conn = get_connection()
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw_stories;")
        count = cur.fetchone()[0]
    conn.close()
    print(f"raw_stories currently has {count} rows.")
