import asyncio
import aiohttp
from bs4 import BeautifulSoup
import feedparser
import pandas as pd
from datetime import datetime
from functools import partial
from itertools import chain

# -----------------------------
# 1️⃣ Async fetch function
# -----------------------------
async def fetch(session, url):
    try:
        async with session.get(url, timeout=10) as response:
            return await response.text()
    except Exception as e:
        print(f"Failed to fetch {url}: {e}")
        return None

# -----------------------------
# 2️⃣ Extract paragraphs (pure)
# -----------------------------
def extract_keyword_paragraphs(url, html, keyword, timestamp):
    if not html:
        return []
    soup = BeautifulSoup(html, "html.parser")
    paragraphs = map(lambda p: p.get_text(), soup.find_all("p"))
    filtered = filter(lambda p: keyword.lower() in p.lower(), paragraphs)
    return [{"source": url, "title": "News Article", "content": p, "date": timestamp} for p in filtered]

# -----------------------------
# 3️⃣ Collect news websites concurrently (FP-style)
# -----------------------------
async def collect_news(session, urls, keyword="Hyperloop", timestamp=None):
    tasks = map(partial(fetch, session), urls)
    pages = await asyncio.gather(*tasks)
    return list(chain.from_iterable(
        map(lambda args: extract_keyword_paragraphs(*args, keyword=keyword, timestamp=timestamp), zip(urls, pages))
    ))

# -----------------------------
# 4️⃣ Parse RSS feed function (pure)
# -----------------------------
def parse_rss_feed(feed_url, text, keyword, timestamp):
    if not text:
        return []
    feed = feedparser.parse(text)
    entries = filter(lambda e: keyword.lower() in e.get("summary", "").lower(), feed.entries)
    return [{"source": feed_url,
             "title": e.get("title", "No Title"),
             "content": e.get("summary", ""),
             "date": getattr(e, "published", timestamp)} for e in entries]

# -----------------------------
# 5️⃣ Collect RSS feeds concurrently (FP-style)
# -----------------------------
async def collect_rss(session, feed_urls, keyword="Hyperloop", timestamp=None):
    tasks = map(partial(fetch, session), feed_urls)
    fetch_results = await asyncio.gather(*tasks)
    return list(chain.from_iterable(
        map(lambda args: parse_rss_feed(*args, keyword=keyword, timestamp=timestamp), zip(feed_urls, fetch_results))
    ))

# -----------------------------
# 6️⃣ Parse Wikipedia search (pure)
# -----------------------------
def parse_wikipedia_search(data, timestamp):
    results = data.get("query", {}).get("search", [])
    return [{"source": "Wikipedia", "title": item['title'], "content": item['snippet'], "date": timestamp} for item in results]

# -----------------------------
# 7️⃣ Collect Wikipedia asynchronously (FP-style)
# -----------------------------
async def collect_wikipedia(session, query, limit=5, timestamp=None):
    url = "https://en.wikipedia.org/w/api.php"
    params = {"action": "query", "list": "search", "srsearch": query, "srlimit": limit, "format": "json"}
    try:
        async with session.get(url, params=params) as response:
            data = await response.json()
            return parse_wikipedia_search(data, timestamp)
    except Exception as e:
        print(f"Failed Wikipedia fetch: {e}")
        return []

# -----------------------------
# 8️⃣ Fully FP filter function using filter + list comprehension
# -----------------------------
def filter_by_year_and_keywords(data, min_year, keywords):
    def is_valid(item):
        pub_date = datetime.strptime(item["date"][:10], "%Y-%m-%d")
        return pub_date.year >= min_year and any(k.lower() in item["content"].lower() for k in keywords)
    return list(filter(is_valid, data))

# -----------------------------
# 9️⃣ Collect and filter all data asynchronously (fully FP, final version)
# -----------------------------
async def collect_and_filter():
    keywords = ["hyperloop", "maglev", "transport", "pod", "capsules",
                "propulsion", "levitation", "system", "control", "communication",
                "energy", "efficiency", "sustainability", "scientific", "project", "research", "vacuum"]
    min_year = 2025
    timestamp = datetime.now().strftime("%Y-%m-%d")  # single timestamp for purity

    async with aiohttp.ClientSession() as session:
        tasks = [
            collect_wikipedia(session, "Hyperloop", timestamp=timestamp),
            collect_rss(session, ["https://www.technologyreview.com/feed/",
                                  "https://www.theverge.com/rss/index.xml"], timestamp=timestamp),
            collect_news(session, ["https://www.technologyreview.com/",
                                   "https://www.theverge.com/transportation"], timestamp=timestamp)
        ]

        results_nested = await asyncio.gather(*tasks)

    # Flatten all results functionally using itertools.chain
    all_results = [item for item in chain.from_iterable(results_nested) if len(item["content"]) > 20]

    # Fully FP filtering
    return filter_by_year_and_keywords(all_results, min_year, keywords)

# -----------------------------
# 🔟 Save dataset (side-effect at edge)
# -----------------------------
def save_dataset(data, filename="hyperloop_global_async.csv"):
    df = pd.DataFrame(data)
    df.to_csv(filename, index=False)
    print(f"Saved {len(data)} entries to {filename}")

# -----------------------------
# Run async pipeline
# -----------------------------
if __name__ == "__main__":
    dataset = asyncio.run(collect_and_filter())
    save_dataset(dataset)
