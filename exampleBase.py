import asyncio
import aiohttp
from bs4 import BeautifulSoup
import feedparser
import pandas as pd
from datetime import datetime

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
# 2️⃣ Collect news websites concurrently
# -----------------------------
async def collect_news(session, urls, keyword="Hyperloop"):
    results = []
    tasks = [fetch(session, url) for url in urls]
    pages = await asyncio.gather(*tasks)
    for url, html in zip(urls, pages):
        if html:
            soup = BeautifulSoup(html, "html.parser")
            paragraphs = [p.get_text() for p in soup.find_all("p")]
            for p in paragraphs:
                if keyword.lower() in p.lower():
                    results.append({
                        "source": url,
                        "title": "News Article",
                        "content": p,
                        "date": datetime.now().strftime("%Y-%m-%d")
                    })
    return results

# -----------------------------
# 3️⃣ Collect RSS feeds asynchronously
# -----------------------------
async def collect_rss(session, feed_urls, keyword="Hyperloop"):
    results = []

    async def parse_feed(feed_url):
        try:
            text = await fetch(session, feed_url)
            if text:
                feed = feedparser.parse(text)
                for entry in feed.entries:
                    content = entry.get("summary", "")
                    pub_date = getattr(entry, "published", None)
                    if keyword.lower() in content.lower():
                        results.append({
                            "source": feed_url,
                            "title": entry.get("title", "No Title"),
                            "content": content,
                            "date": pub_date if pub_date else datetime.now().strftime("%Y-%m-%d")
                        })
        except Exception as e:
            print(f"Failed RSS feed {feed_url}: {e}")

    tasks = [parse_feed(url) for url in feed_urls]
    await asyncio.gather(*tasks)
    return results

# -----------------------------
# 4️⃣ Collect Wikipedia data asynchronously
# -----------------------------
async def collect_wikipedia(session, query, limit=5):
    url = "https://en.wikipedia.org/w/api.php"
    params = {
        "action": "query",
        "list": "search",
        "srsearch": query,
        "srlimit": limit,
        "format": "json"
    }
    try:
        async with session.get(url, params=params) as response:
            data = await response.json()
            return [{
                "source": "Wikipedia",
                "title": item['title'],
                "content": item['snippet'],
                "date": datetime.now().strftime("%Y-%m-%d")
            } for item in data['query']['search']]
    except Exception as e:
        print(f"Failed Wikipedia fetch: {e}")
        return []

# -----------------------------
# 5️⃣ Filter function
# -----------------------------
def filter_by_year_and_keywords(data, min_year, keywords):
    filtered_data = []
    for item in data:
        try:
            pub_date = datetime.strptime(item["date"][:10], "%Y-%m-%d")
        except Exception:
            continue
        if pub_date.year < min_year:
            continue
        content_lower = item["content"].lower()
        if not any(keyword.lower() in content_lower for keyword in keywords):
            continue
        filtered_data.append(item)
    return filtered_data

# -----------------------------
# 6️⃣ Collect and filter all data asynchronously
# -----------------------------
async def collect_and_filter():
    data = []
    keywords = ["hyperloop", "maglev", "transport", "pod", "capsules",
                "propulsion", "levitation", "system", "control", "communication",
                "energy", "efficiency", "sustainability", "scientific", "project", "research", "vacuum"]
    min_year = 2025

    async with aiohttp.ClientSession() as session:
        # Run all async sources concurrently
        wikipedia_task = collect_wikipedia(session, "Hyperloop")
        rss_feeds = [
            "https://www.technologyreview.com/feed/",
            "https://www.theverge.com/rss/index.xml"
        ]
        rss_task = collect_rss(session, rss_feeds)
        news_sites = [
            "https://www.technologyreview.com/",
            "https://www.theverge.com/transportation"
        ]
        news_task = collect_news(session, news_sites)

        results = await asyncio.gather(wikipedia_task, rss_task, news_task)

    # Combine all results
    for source_data in results:
        data += [item for item in source_data if len(item["content"]) > 20]

    # Apply filtering
    final_data = filter_by_year_and_keywords(data, min_year, keywords)
    return final_data

# -----------------------------
# 7️⃣ Save dataset
# -----------------------------
def save_dataset(data, filename="hyperloop_global_async.csv"):
    df = pd.DataFrame(data)
    df.to_csv(filename, index=False)
    print(f"Saved {len(data)} entries to {filename}")

# -----------------------------
# 8️⃣ Run async pipeline
# -----------------------------
if __name__ == "__main__":
    dataset = asyncio.run(collect_and_filter())
    save_dataset(dataset)
