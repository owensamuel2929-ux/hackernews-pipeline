import os
import re
from collections import Counter

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

# Manually load .env from the parent directory (hackernews-pipeline/.env)
_env_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env")
if os.path.exists(_env_path):
    with open(_env_path) as _f:
        for _line in _f:
            _line = _line.strip()
            if _line and not _line.startswith("#") and "=" in _line:
                _k, _, _v = _line.partition("=")
                os.environ.setdefault(_k.strip(), _v.strip())

st.set_page_config(
    page_title="HackerNews Pipeline",
    page_icon="📰",
    layout="wide",
)

STOP_WORDS = {
    # articles / prepositions / conjunctions
    "a", "an", "the", "and", "or", "but", "in", "on", "at", "to", "for",
    "of", "with", "is", "are", "was", "were", "be", "been", "being",
    "have", "has", "had", "do", "does", "did", "will", "would", "could",
    "should", "may", "might", "shall", "can", "it", "its", "this", "that",
    "these", "those", "i", "you", "he", "she", "we", "they", "my", "your",
    "his", "her", "our", "their", "not", "no", "so", "if", "as", "by",
    "from", "up", "about", "into", "through", "how", "what", "why", "when",
    "who", "which", "all", "vs", "via", "per", "than", "then", "now",
    # generic verbs / filler
    "get", "use", "used", "using", "make", "made", "build", "built",
    "just", "also", "more", "still", "even", "ever", "much", "many",
    "one", "two", "first", "last", "over", "after", "before", "between",
    "while", "without", "within", "like", "well", "back", "work", "works",
    # HN-specific prefixes (Show HN, Ask HN, Tell HN)
    "show", "ask", "tell", "hn",
    # other low-signal words from titles
    "new", "text", "system", "fail", "fails", "failed", "here", "time",
    "way", "need", "want", "take", "give", "know", "think", "come", "let",
    "part", "case", "type", "side", "end", "next", "same", "good", "bad",
}


def _query(sql: str, params=None) -> pd.DataFrame:
    conn_str = os.getenv("POSTGRES_CONN") or st.secrets.get("POSTGRES_CONN")
    if not conn_str:
        st.error("POSTGRES_CONN not set. Add it to .env or Streamlit secrets.")
        st.stop()
    conn = psycopg2.connect(conn_str)
    try:
        return pd.read_sql(sql, conn, params=params)
    finally:
        conn.close()


@st.cache_data(ttl=3600)
def load_pipeline_runs() -> pd.DataFrame:
    return _query("SELECT * FROM pipeline_runs ORDER BY run_date DESC LIMIT 10")


@st.cache_data(ttl=3600)
def load_available_dates() -> list[str]:
    df = _query("SELECT DISTINCT fetched_date FROM raw_stories ORDER BY fetched_date DESC")
    return [str(d) for d in df["fetched_date"].tolist()]


@st.cache_data(ttl=3600)
def load_top_stories(date: str) -> pd.DataFrame:
    return _query(
        "SELECT rank, title, score, comment_count, author, domain, url, posted_at "
        "FROM raw_stories WHERE fetched_date = %s ORDER BY rank",
        params=(date,),
    )


@st.cache_data(ttl=3600)
def load_domain_agg(date: str) -> pd.DataFrame:
    return _query(
        "SELECT domain, story_count, total_score, avg_score, total_comments "
        "FROM fact_domain_daily WHERE fetched_date = %s ORDER BY story_count DESC",
        params=(date,),
    )


@st.cache_data(ttl=3600)
def load_author_agg(date: str) -> pd.DataFrame:
    return _query(
        "SELECT author, story_count, total_score, best_rank "
        "FROM fact_author_daily WHERE fetched_date = %s ORDER BY total_score DESC LIMIT 20",
        params=(date,),
    )


@st.cache_data(ttl=3600)
def load_post_times(date: str) -> pd.DataFrame:
    return _query(
        "SELECT EXTRACT(HOUR FROM posted_at)::int AS hour, "
        "COUNT(*) AS story_count, ROUND(AVG(score), 1) AS avg_score "
        "FROM raw_stories WHERE fetched_date = %s AND posted_at IS NOT NULL "
        "GROUP BY hour ORDER BY hour",
        params=(date,),
    )


# ── SIDEBAR ───────────────────────────────────────────────────────────────────
st.sidebar.title("📰 HackerNews Pipeline")
st.sidebar.caption("Daily batch · Airflow · Supabase")

if st.sidebar.button("🔄 Refresh data"):
    st.cache_data.clear()
    st.rerun()

dates = load_available_dates()
if not dates:
    st.error("No pipeline data found yet. Trigger the DAG first.")
    st.stop()

selected_date = st.sidebar.selectbox("Date", options=dates, index=0)

page = st.sidebar.radio(
    "Page",
    ["Overview", "Top Domains", "Trending Keywords", "Score vs Comments", "Best Time to Post"],
)

runs = load_pipeline_runs()
if not runs.empty:
    last = runs.iloc[0]
    completed = str(last["completed_at"])[:16]
    st.sidebar.markdown("---")
    st.sidebar.markdown(
        f"**Last pipeline run**  \n"
        f"{last['run_date']}  \n"
        f"`{completed} UTC`  \n"
        f"{last['stories_loaded']} stories loaded"
    )

st.sidebar.markdown("---")
st.sidebar.markdown(
    "Built with [Apache Airflow](https://airflow.apache.org) · "
    "[Supabase](https://supabase.com) · "
    "[Streamlit](https://streamlit.io)"
)


# ── OVERVIEW ──────────────────────────────────────────────────────────────────
if page == "Overview":
    st.title(f"HackerNews Top Stories — {selected_date}")

    stories = load_top_stories(selected_date)

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Stories", len(stories))
    c2.metric("Avg score", f"{stories['score'].mean():.0f}")
    c3.metric("Avg comments", f"{stories['comment_count'].mean():.0f}")
    c4.metric("Unique domains", stories["domain"].nunique())

    st.markdown("#### Top 50 Stories")
    display = stories[["rank", "title", "score", "comment_count", "domain", "author"]].copy()
    display.columns = ["Rank", "Title", "Score", "Comments", "Domain", "Author"]
    st.dataframe(display, use_container_width=True, hide_index=True)

    st.markdown("#### Score Distribution")
    fig = px.histogram(
        stories, x="score", nbins=30,
        color_discrete_sequence=["#f97316"],
        labels={"score": "Score", "count": "Stories"},
        title="Distribution of Story Scores",
    )
    st.plotly_chart(fig, use_container_width=True)


# ── TOP DOMAINS ───────────────────────────────────────────────────────────────
elif page == "Top Domains":
    st.title(f"Top Domains — {selected_date}")

    domains = load_domain_agg(selected_date)
    top_n = st.slider("Show top N domains", 5, 30, 15)
    domains = domains.head(top_n)

    tab1, tab2 = st.tabs(["Story Count", "Average Score"])

    with tab1:
        fig = px.bar(
            domains, x="domain", y="story_count",
            color="story_count", color_continuous_scale="Blues",
            labels={"domain": "Domain", "story_count": "Stories"},
            title="Number of Stories per Domain",
        )
        fig.update_layout(xaxis_tickangle=-35, coloraxis_showscale=False)
        st.plotly_chart(fig, use_container_width=True)

    with tab2:
        fig = px.bar(
            domains, x="domain", y="avg_score",
            color="avg_score", color_continuous_scale="Oranges",
            labels={"domain": "Domain", "avg_score": "Avg Score"},
            title="Average Score per Domain",
        )
        fig.update_layout(xaxis_tickangle=-35, coloraxis_showscale=False)
        st.plotly_chart(fig, use_container_width=True)

    st.markdown("#### Full Domain Table")
    st.dataframe(domains, use_container_width=True, hide_index=True)


# ── TRENDING KEYWORDS ─────────────────────────────────────────────────────────
elif page == "Trending Keywords":
    st.title(f"Trending Keywords — {selected_date}")
    st.caption("Extracted from story titles — common words filtered out")

    stories = load_top_stories(selected_date)

    words = []
    for title in stories["title"]:
        tokens = re.findall(r"[a-zA-Z]{3,}", str(title).lower())
        words.extend(t for t in tokens if t not in STOP_WORDS)

    freq = Counter(words).most_common(40)
    kw_df = pd.DataFrame(freq, columns=["Keyword", "Count"])

    fig = px.bar(
        kw_df.head(25), x="Count", y="Keyword",
        orientation="h",
        color="Count", color_continuous_scale="Teal",
        title="Top 25 Keywords in Story Titles",
    )
    fig.update_layout(
        yaxis={"categoryorder": "total ascending"},
        coloraxis_showscale=False,
    )
    st.plotly_chart(fig, use_container_width=True)

    with st.expander("Show all top 40 keywords"):
        st.dataframe(kw_df, use_container_width=True, hide_index=True)


# ── SCORE vs COMMENTS ─────────────────────────────────────────────────────────
elif page == "Score vs Comments":
    st.title(f"Score vs Comments — {selected_date}")

    stories = load_top_stories(selected_date)

    top_domains = stories["domain"].value_counts().head(8).index.tolist()
    stories["Domain"] = stories["domain"].apply(lambda d: d if d in top_domains else "other")

    fig = px.scatter(
        stories,
        x="score", y="comment_count",
        color="Domain",
        hover_data={"title": True, "rank": True, "Domain": False, "score": False, "comment_count": False},
        labels={"score": "Score", "comment_count": "Comments"},
        title="Story Score vs Comment Count",
        opacity=0.75,
    )
    fig.update_traces(marker=dict(size=9))
    st.plotly_chart(fig, use_container_width=True)

    corr = stories["score"].corr(stories["comment_count"])
    col1, col2 = st.columns(2)
    col1.metric("Pearson correlation (score ↔ comments)", f"{corr:.2f}")
    col2.metric(
        "Interpretation",
        "Strong" if abs(corr) > 0.6 else ("Moderate" if abs(corr) > 0.3 else "Weak"),
    )

    st.markdown("#### Top Authors Today")
    authors = load_author_agg(selected_date)
    authors.columns = ["Author", "Stories", "Total Score", "Best Rank"]
    st.dataframe(authors, use_container_width=True, hide_index=True)


# ── BEST TIME TO POST ─────────────────────────────────────────────────────────
elif page == "Best Time to Post":
    st.title(f"Best Time to Post — {selected_date}")
    st.caption("Based on when stories were originally posted to HackerNews (UTC)")

    time_df = load_post_times(selected_date)

    tab1, tab2 = st.tabs(["Stories by Hour", "Avg Score by Hour"])

    with tab1:
        fig = px.bar(
            time_df, x="hour", y="story_count",
            color="story_count", color_continuous_scale="Purples",
            labels={"hour": "Hour (UTC)", "story_count": "Stories"},
            title="Stories Posted per Hour",
        )
        fig.update_layout(
            xaxis=dict(tickmode="linear", dtick=1),
            coloraxis_showscale=False,
        )
        st.plotly_chart(fig, use_container_width=True)

    with tab2:
        fig = px.bar(
            time_df, x="hour", y="avg_score",
            color="avg_score", color_continuous_scale="Reds",
            labels={"hour": "Hour (UTC)", "avg_score": "Avg Score"},
            title="Average Score by Hour Posted",
        )
        fig.update_layout(
            xaxis=dict(tickmode="linear", dtick=1),
            coloraxis_showscale=False,
        )
        st.plotly_chart(fig, use_container_width=True)

    if not time_df.empty:
        best = time_df.loc[time_df["avg_score"].idxmax()]
        busiest = time_df.loc[time_df["story_count"].idxmax()]
        c1, c2 = st.columns(2)
        c1.success(
            f"**Best avg score:** {int(best['hour']):02d}:00 UTC — "
            f"avg {best['avg_score']:.1f} pts"
        )
        c2.info(
            f"**Most active:** {int(busiest['hour']):02d}:00 UTC — "
            f"{int(busiest['story_count'])} stories posted"
        )
