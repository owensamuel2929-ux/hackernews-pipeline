import requests
from datetime import datetime, timezone
from urllib.parse import urlparse

BASE_URL = "https://hacker-news.firebaseio.com/v0"
TOP_N = 300


def fetch_top_ids() -> list[int]:
    """
    Step 1: Ask HN API for the current top 500 story IDs.
    We only keep the first 300 (TOP_N).
    Returns a plain list of integers like [12345, 67890, ...]
    """
    response = requests.get(f"{BASE_URL}/topstories.json", timeout=10)
    response.raise_for_status()
    all_ids = response.json()
    return all_ids[:TOP_N]


def fetch_story(story_id: int, rank: int, fetched_date: str) -> dict | None:
    """
    Step 2: For each ID, fetch the full story details.
    rank = its position in the top list (1 = top story).
    Returns a dict with all the fields we care about, or None if fetch fails.
    """
    response = requests.get(f"{BASE_URL}/item/{story_id}.json", timeout=10)
    response.raise_for_status()
    item = response.json()

    if not item or item.get("type") != "story":
        return None

    url = item.get("url", "")
    return {
        "id":            item["id"],
        "title":         item.get("title", ""),
        "score":         item.get("score", 0),
        "author":        item.get("by", ""),
        "posted_at":     datetime.fromtimestamp(item["time"], tz=timezone.utc),
        "url":           url,
        "domain":        _extract_domain(url),
        "comment_count": item.get("descendants", 0),
        "story_type":    item.get("type", "story"),
        "rank":          rank,
        "fetched_date":  fetched_date,
        "fetched_at":    datetime.now(tz=timezone.utc),
    }


def _extract_domain(url: str) -> str:
    """
    Pull the domain out of a URL.
    e.g. "https://www.github.com/foo" → "github.com"
    Ask HN posts have no URL so we label them as ycombinator.com.
    """
    if not url:
        return "news.ycombinator.com"
    host = urlparse(url).netloc
    return host.replace("www.", "")


def fetch_all_stories(fetched_date: str) -> list[dict]:
    """
    Main function: ties Step 1 and Step 2 together.
    fetched_date = today's date string e.g. "2026-05-08"
    Returns a list of story dicts ready to be inserted into the DB.
    """
    print(f"Fetching top {TOP_N} story IDs...")
    ids = fetch_top_ids()
    print(f"Got {len(ids)} IDs. Fetching story details...")

    stories = []
    for rank, story_id in enumerate(ids, start=1):
        story = fetch_story(story_id, rank, fetched_date)
        if story:
            stories.append(story)
        if rank % 50 == 0:
            print(f"  Fetched {rank}/{TOP_N}...")

    print(f"Done. {len(stories)} valid stories fetched.")
    return stories


if __name__ == "__main__":
    # Run this file directly to test it without Airflow
    from datetime import date
    today = str(date.today())
    stories = fetch_all_stories(today)
    print(f"\nSample story:")
    print(stories[0])
