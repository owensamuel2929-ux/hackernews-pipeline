from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "owen",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="hackernews_daily_pipeline",
    default_args=default_args,
    description="Fetch top 300 HackerNews stories daily and load into Supabase",
    schedule="0 0 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["hackernews", "portfolio"],
) as dag:

    # ── TASK 1: fetch_top_ids ────────────────────────────────────────────────
    # Calls our extract.py to get the top 300 story IDs.
    # Pushes them to XCom — Airflow's shared clipboard between tasks.
    def task_fetch_top_ids(**context):
        from include.pipelines.extract import fetch_top_ids
        ids = fetch_top_ids()
        context["ti"].xcom_push(key="story_ids", value=ids)
        print(f"Fetched {len(ids)} story IDs")

    fetch_ids = PythonOperator(
        task_id="fetch_top_ids",
        python_callable=task_fetch_top_ids,
    )

    # ── TASK 2: fetch_story_details ──────────────────────────────────────────
    # Reads IDs from XCom, fetches full story details from HN API.
    # ds = Airflow's built-in variable for today's date e.g. "2026-05-08"
    def task_fetch_story_details(**context):
        from datetime import date
        from include.pipelines.extract import fetch_story
        ids = context["ti"].xcom_pull(key="story_ids", task_ids="fetch_top_ids")
        fetched_date = context.get("ds") or str(date.today())

        stories = []
        for rank, story_id in enumerate(ids, start=1):
            story = fetch_story(story_id, rank, fetched_date)
            if story:
                stories.append(story)
            if rank % 50 == 0:
                print(f"Fetched {rank}/{len(ids)}...")

        context["ti"].xcom_push(key="stories", value=stories)
        print(f"Done. {len(stories)} valid stories fetched.")

    fetch_details = PythonOperator(
        task_id="fetch_story_details",
        python_callable=task_fetch_story_details,
    )

    # ── TASK 3: load_raw_stories ─────────────────────────────────────────────
    # Reads story list from XCom and upserts into Supabase raw_stories table.
    def task_load_raw_stories(**context):
        from include.pipelines.load import load_raw_stories
        stories = context["ti"].xcom_pull(key="stories", task_ids="fetch_story_details")
        load_raw_stories(stories)

    load_raw = PythonOperator(
        task_id="load_raw_stories",
        python_callable=task_load_raw_stories,
    )

    # ── TASKS 4, 5, 6: Transformations ───────────────────────────────────────
    # Run SQL directly via psycopg2 — no external provider needed.
    # Each reads from raw_stories for today's date and aggregates into fact tables.
    # {{ ds }} is replaced by Airflow with today's date string at runtime.
    def _run_sql(sql_path: str, ds: str):
        import os
        import psycopg2
        from airflow.hooks.base import BaseHook
        c = BaseHook.get_connection("postgres_hackernews")
        conn = psycopg2.connect(
            host=c.host, port=c.port or 6543,
            dbname=c.schema, user=c.login, password=c.password,
        )
        sql = open(f"/usr/local/airflow/{sql_path}").read().replace("{{ ds }}", ds)
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
        conn.close()
        print(f"Ran {sql_path} for {ds}")

    def task_transform_story_facts(**context):
        from datetime import date
        _run_sql("sql/transform_story_facts.sql", context.get("ds") or str(date.today()))

    def task_transform_domain_agg(**context):
        from datetime import date
        _run_sql("sql/transform_domain_agg.sql", context.get("ds") or str(date.today()))

    def task_transform_author_agg(**context):
        from datetime import date
        _run_sql("sql/transform_author_agg.sql", context.get("ds") or str(date.today()))

    transform_story_facts = PythonOperator(
        task_id="transform_story_facts",
        python_callable=task_transform_story_facts,
    )

    transform_domain_agg = PythonOperator(
        task_id="transform_domain_agg",
        python_callable=task_transform_domain_agg,
    )

    transform_author_agg = PythonOperator(
        task_id="transform_author_agg",
        python_callable=task_transform_author_agg,
    )

    # ── TASK 7: notify_pipeline_run ──────────────────────────────────────────
    # Writes a record to pipeline_runs once all transforms succeed.
    # The Streamlit dashboard reads this table to show "last updated" time.
    def task_notify_pipeline_run(**context):
        from datetime import date
        import psycopg2
        from airflow.hooks.base import BaseHook
        ds = context.get("ds") or str(date.today())
        stories = context["ti"].xcom_pull(key="stories", task_ids="fetch_story_details")
        stories_loaded = len(stories) if stories else 0

        c = BaseHook.get_connection("postgres_hackernews")
        conn = psycopg2.connect(
            host=c.host, port=c.port or 6543,
            dbname=c.schema, user=c.login, password=c.password,
        )
        sql = """
            INSERT INTO pipeline_runs (run_date, completed_at, stories_loaded)
            VALUES (%s, NOW(), %s)
            ON CONFLICT (run_date)
            DO UPDATE SET completed_at = NOW(), stories_loaded = EXCLUDED.stories_loaded;
        """
        with conn.cursor() as cur:
            cur.execute(sql, (ds, stories_loaded))
        conn.commit()
        conn.close()
        print(f"pipeline_runs updated: {ds}, {stories_loaded} stories")

    notify_run = PythonOperator(
        task_id="notify_pipeline_run",
        python_callable=task_notify_pipeline_run,
    )

    # ── TASK ORDER ───────────────────────────────────────────────────────────
    # fetch_ids → fetch_details → load_raw → [transform_* (parallel)] → notify_run
    fetch_ids >> fetch_details >> load_raw >> [
        transform_story_facts,
        transform_domain_agg,
        transform_author_agg,
    ] >> notify_run
