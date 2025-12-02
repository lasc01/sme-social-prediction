import os
import re
import json
import pandas as pd
from sqlalchemy import text
from dotenv import load_dotenv
from apify_client import ApifyClient
from db import get_engine

def normalize_handle(s):
    if not isinstance(s, str):
        return None
    s = s.strip().strip("/").lower()
    if s.startswith("https://"):
        # extract handle from a url like https://www.facebook.com/<handle>/...
        m = re.search(r"facebook\.com/([^/?#]+)", s)
        return m.group(1).lower() if m else None
    return s

def pick_followers(row):
    cands = [
        "followers", "followersCount", "fanCount", "fans",
        "pageFollowers", "page.followers", "page.likes",
        "summary.followers", "insights.followers"
    ]
    for k in cands:
        if k in row and pd.notna(row[k]):
            try:
                return int(str(row[k]).replace(",", ""))
            except Exception:
                continue
    return None

def main():
    load_dotenv()
    engine = get_engine()

    # 1) which handles need a refresh
    need = pd.read_sql("""
        SELECT handle
        FROM accounts
        WHERE platform = 'facebook'
          AND (followers IS NULL OR followers <= 0)
    """, engine)
    if need.empty:
        print("No facebook accounts need follower refresh.")
        return

    handles = [normalize_handle(h) for h in need["handle"]]
    handles = [h for h in handles if h]  # drop Nones
    if not handles:
        print("No valid handles found.")
        return

    # 2) call the Apify actor that returns page profile info
    client = ApifyClient(os.getenv("APIFY_TOKEN"))
    actor_id = os.getenv("APIFY_FACEBOOK_PROFILE_ACTOR_ID", "apify/facebook-pages-scraper")

    start_urls = [{"url": f"https://www.facebook.com/{h}/"} for h in handles]
    actor_input = {
        "startUrls": start_urls,
        # many FB actors support a mode that returns page metadata, names vary
        "resultsType": "profiles",
        "maxRequestRetries": 2,
        "proxyConfiguration": {"useApifyProxy": True},
    }

    cookies_json = os.getenv("APIFY_FACEBOOK_COOKIES_JSON")
    if cookies_json:
        try:
            actor_input["cookies"] = json.loads(cookies_json)
        except Exception:
            print("APIFY_FACEBOOK_COOKIES_JSON present but not valid JSON, skipping cookies")

    print(f"Refreshing followers for {len(handles)} facebook pages...")
    run = client.actor(actor_id).call(run_input=actor_input)

    items = list(client.dataset(run["defaultDatasetId"]).iterate_items())
    if not items:
        print("Actor returned no items. Check cookies or actor settings.")
        return

    raw = pd.json_normalize(items)

    # 3) map rows to handle and followers
    updates = []
    for _, r in raw.iterrows():
        handle = (
            normalize_handle(str(r.get("username") or "")) or
            normalize_handle(str(r.get("pageUsername") or "")) or
            normalize_handle(str(r.get("url") or r.get("inputUrl") or ""))
        )
        if not handle:
            continue
        followers = pick_followers(r)
        if followers is not None and followers >= 0:
            updates.append((handle, followers))

    if not updates:
        print("No follower counts found in actor output.")
    else:
        with engine.begin() as conn:
            for h, f in updates:
                conn.execute(text("""
                    UPDATE accounts
                    SET followers = GREATEST(COALESCE(followers, 0), :f),
                        scraped_at = NOW()
                    WHERE platform = 'facebook' AND handle = :h
                """), {"h": h, "f": int(f)})
        print(f"Updated followers for {len(updates)} facebook accounts.")

    # 4) backfill posts.followers_at_post from accounts.followers
    with engine.begin() as conn:
        res = conn.execute(text("""
            UPDATE posts p
            SET followers_at_post = a.followers
            FROM accounts a
            WHERE p.account_id = a.account_id
              AND a.platform = p.platform
              AND p.platform = 'facebook'
              AND p.followers_at_post IS NULL
              AND a.followers IS NOT NULL
        """))
    print("Backfill complete.")

if __name__ == "__main__":
    main()
