# reuse_tiktok_dataset.py
import os
import sys
import re
import pandas as pd
from dotenv import load_dotenv
from apify_client import ApifyClient
from sqlalchemy import text
from db import get_engine
from ingest_apify_tiktok import (
    normalize_handle, parse_any_datetime, extract_followers_from_row,
    to_int_or_none, upsert_accounts, get_account_id_map, upsert_posts
)

def main():
    load_dotenv()
    if len(sys.argv) < 3:
        print("Usage: python reuse_tiktok_dataset.py tiktok_accounts.csv <datasetId or datasets/...>")
        sys.exit(1)

    accounts_csv = sys.argv[1]
    dataset_id_raw = sys.argv[2]
    m = re.search(r'([^/]+)$', dataset_id_raw.strip())
    dataset_id = m.group(1)

    # Accounts CSV
    df_accounts = pd.read_csv(accounts_csv).dropna(subset=["handle", "country", "sector"])
    df_accounts["handle"] = df_accounts["handle"].apply(normalize_handle)

    # DB
    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text("SELECT 1"))

    # Upsert accounts (safe, idempotent)
    upsert_accounts(engine, df_accounts)

    # Pull items from Apify dataset
    client = ApifyClient(os.getenv("APIFY_TOKEN"))
    items = list(client.dataset(dataset_id).iterate_items())
    print(f"Loaded {len(items)} items from dataset {dataset_id}")
    if not items:
        print("No items found.")
        return

    raw = pd.json_normalize(items)
    try:
        raw.head(50).to_csv("apify_raw_preview_tiktok.csv", index=False)
        print("✅ Saved apify_raw_preview_tiktok.csv")
    except Exception:
        pass

    # Map to posts
    mapped = []
    for _, row in raw.iterrows():
        username = row.get("authorMeta.name") or row.get("author.uniqueId") or row.get("authorMeta.uniqueId")
        handle = normalize_handle(username)
        video_id = row.get("id") or row.get("video.id") or row.get("awemeId")
        if not handle or not video_id: 
            continue

        url = row.get("url") or row.get("shareUrl") or row.get("videoUrl")
        caption = row.get("text") or row.get("desc")
        hashtags = None
        if isinstance(caption, str):
            tags = [w for w in caption.split() if isinstance(w, str) and w.startswith("#")]
            hashtags = " ".join(tags) if tags else None

        likes = row.get("diggCount")
        comments = row.get("commentCount")
        shares = row.get("shareCount")
        views = row.get("playCount")
        saved = row.get("collectCount")

        posted_at = None
        for k in ["createTime", "create_time", "uploadedAt"]:
            if k in row and row.get(k) is not None:
                posted_at = parse_any_datetime(row.get(k))
                if posted_at: break

        followers_now = extract_followers_from_row(row)

        mapped.append({
            "handle": handle,
            "post_id": f"tt_{video_id}",
            "post_url": url,
            "content_type": "video",
            "caption": caption,
            "hashtags": hashtags,
            "posted_at": posted_at,
            "likes": likes,
            "comments": comments,
            "shares": shares,
            "views": views,
            "saved": saved,
            "followers_at_post": followers_now,
        })

    df_posts = pd.DataFrame(mapped)
    if df_posts.empty:
        print("No mapped posts. Check apify_raw_preview_tiktok.csv.")
        return

    # Add country/sector
    df_posts = df_posts.merge(
        df_accounts[["handle", "country", "sector"]],
        on="handle", how="left"
    )

    # Backfill accounts.followers
    enrich = (
        df_posts[["handle", "followers_at_post"]]
        .dropna()
        .groupby("handle", as_index=False)["followers_at_post"]
        .max()
        .rename(columns={"followers_at_post": "followers_observed"})
    )
    if not enrich.empty:
        with engine.begin() as conn:
            for _, rr in enrich.iterrows():
                conn.execute(text("""
                    UPDATE accounts
                    SET followers = GREATEST(COALESCE(followers, 0), :fobs),
                        scraped_at = NOW()
                    WHERE platform='tiktok' AND handle = :h;
                """), {"h": rr["handle"], "fobs": int(rr["followers_observed"])})

    # Map to account_id
    handle_to_id = get_account_id_map(engine)

    df_posts["account_id"] = df_posts["handle"].map(handle_to_id)
    unmatched = df_posts[df_posts["account_id"].isna()][["handle"]].drop_duplicates()
    if not unmatched.empty:
        unmatched.to_csv("skipped_handles_tiktok.csv", index=False)
        print(f"Saved {len(unmatched)} unmatched handles to skipped_handles_tiktok.csv")

    before = len(df_posts)
    df_posts = df_posts[df_posts["account_id"].notna()].copy()
    after = len(df_posts)
    if before - after > 0:
        print(f"Skipped {before - after} posts due to missing account_id.")

    # Followers fallback from accounts
    accounts_meta = pd.read_sql("""
        SELECT handle, followers
        FROM accounts
        WHERE platform='tiktok';
    """, engine)
    accounts_meta["handle"] = accounts_meta["handle"].str.strip().str.lower()
    df_posts = df_posts.merge(accounts_meta, on="handle", how="left", suffixes=("", "_acct"))
    df_posts["followers_at_post"] = df_posts["followers_at_post"].fillna(df_posts["followers"])

    # Basic sanitation
    for c in ["likes","comments","shares","views","saved","followers_at_post"]:
        if c in df_posts.columns:
            df_posts[c] = pd.to_numeric(df_posts[c], errors='coerce')
            df_posts.loc[df_posts[c] < 0, c] = None

    df_posts["account_id"] = df_posts["account_id"].astype(int)

    upsert_posts(engine, df_posts)
    print(f"Upserted {len(df_posts)} TikTok posts from dataset {dataset_id}.")

if __name__ == "__main__":
    main()
