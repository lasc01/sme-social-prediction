# ingest_apify_tiktok.py
import os
import sys
import pandas as pd
from datetime import datetime
from dotenv import load_dotenv
from apify_client import ApifyClient
from sqlalchemy import text
from db import get_engine

"""
Usage:
  python ingest_apify_tiktok.py tiktok_accounts.csv

CSV columns required:
  handle,country,sector[,followers]

Notes:
- Requires accounts uniqueness on (handle, platform) for ON CONFLICT to work cleanly:
    ALTER TABLE accounts
      ADD CONSTRAINT accounts_handle_platform_key UNIQUE (handle, platform);
  or a unique index:
    CREATE UNIQUE INDEX IF NOT EXISTS accounts_handle_platform_unique
    ON accounts(handle, platform);
- posts.post_id should be unique:
    CREATE UNIQUE INDEX IF NOT EXISTS posts_post_id_unique ON posts(post_id);
"""

# ---------------------------
# Helpers
# ---------------------------

def normalize_handle(s):
    if not isinstance(s, str):
        return None
    s = s.strip().lstrip("@")
    return s.lower() if s else None

def parse_any_datetime(x):
    """Return a Python datetime (UTC) or None from epoch seconds or ISO-like strings."""
    try:
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return None

        # Numeric or numeric string -> epoch seconds
        if isinstance(x, (int, float)) or (isinstance(x, str) and x.strip().isdigit()):
            dt = pd.to_datetime(int(float(x)), unit="s", utc=True, errors="coerce")
            if pd.isna(dt):
                return None
            return dt.to_pydatetime()

        # Otherwise let pandas try (ISO etc.)
        dt = pd.to_datetime(x, utc=True, errors="coerce")
        if pd.isna(dt):
            return None
        return dt.to_pydatetime()
    except Exception:
        return None

def extract_followers_from_row(row: dict):
    """
    Try common TikTok actor fields for followers:
      authorStats.followerCount, author.stats.followerCount,
      authorMeta.followers, authorMeta.fans, author.followers
    """
    candidates = [
        "authorStats.followerCount",
        "author.stats.followerCount",
        "authorMeta.followers",
        "authorMeta.fans",
        "author.followers",
    ]
    for k in candidates:
        if k in row and row.get(k) is not None:
            try:
                v = int(float(row[k]))
                return v if v >= 0 else None
            except Exception:
                pass
    return None

def to_int_or_none(v):
    try:
        if v is None or (isinstance(v, float) and pd.isna(v)):
            return None
        iv = int(float(v))
        return iv if iv >= 0 else None
    except Exception:
        return None

def _valid_id(v):
    s = str(v).strip().lower()
    return s not in {"", "nan", "none", "null"}

# ---------------------------
# DB helpers
# ---------------------------

def upsert_accounts(engine, df_accounts):
    """
    Upserts TikTok accounts (platform='tiktok') using composite unique (handle, platform).
    """
    sql = """
        INSERT INTO accounts (handle, platform, country, sector, followers)
        VALUES (:handle, 'tiktok', :country, :sector, :followers)
        ON CONFLICT (handle, platform)
        DO UPDATE SET
            country    = EXCLUDED.country,
            sector     = EXCLUDED.sector,
            followers  = COALESCE(EXCLUDED.followers, accounts.followers),
            scraped_at = NOW();
    """
    with engine.begin() as conn:
        for _, row in df_accounts.iterrows():
            conn.execute(
                text(sql),
                {
                    "handle": row["handle"],
                    "country": row["country"],
                    "sector": row["sector"],
                    "followers": int(row["followers"]) if pd.notna(row.get("followers")) else None,
                },
            )

def get_account_id_map(engine):
    with engine.begin() as conn:
        rows = conn.execute(
            text("SELECT account_id, handle FROM accounts WHERE platform='tiktok';")
        ).mappings().all()
    return {normalize_handle(r["handle"]): r["account_id"] for r in rows}

def upsert_posts(engine, posts_df):
    """
    Upserts TikTok posts into `posts`.
    Assumes posts.post_id is unique (or has ON CONFLICT target).
    """
    sql = """
        INSERT INTO posts (
            post_id, account_id, platform, country, sector, post_url, content_type, caption,
            hashtags, posted_at, likes, comments, shares, views, saved, followers_at_post
        ) VALUES (
            :post_id, :account_id, :platform, :country, :sector, :post_url, :content_type, :caption,
            :hashtags, :posted_at, :likes, :comments, :shares, :views, :saved, :followers_at_post
        )
        ON CONFLICT (post_id) DO UPDATE SET
            likes = EXCLUDED.likes,
            comments = EXCLUDED.comments,
            shares = EXCLUDED.shares,
            views = EXCLUDED.views,
            saved = EXCLUDED.saved,
            caption = EXCLUDED.caption,
            hashtags = EXCLUDED.hashtags,
            posted_at = EXCLUDED.posted_at,
            content_type = EXCLUDED.content_type,
            scraped_at = NOW();
    """
    with engine.begin() as conn:
        for _, r in posts_df.iterrows():
            conn.execute(
                text(sql),
                {
                    "post_id": r["post_id"],
                    "account_id": int(r["account_id"]),
                    "platform": "tiktok",
                    "country": r.get("country"),
                    "sector": r.get("sector"),
                    "post_url": r.get("post_url"),
                    "content_type": r.get("content_type"),
                    "caption": r.get("caption"),
                    "hashtags": r.get("hashtags"),
                    "posted_at": r.get("posted_at"),
                    "likes": to_int_or_none(r.get("likes")),
                    "comments": to_int_or_none(r.get("comments")),
                    "shares": to_int_or_none(r.get("shares")),
                    "views": to_int_or_none(r.get("views")),
                    "saved": to_int_or_none(r.get("saved")),
                    "followers_at_post": to_int_or_none(r.get("followers_at_post")),
                },
            )

# ---------------------------
# Main
# ---------------------------

def main():
    load_dotenv()

    if len(sys.argv) < 2:
        print("Usage: python ingest_apify_tiktok.py tiktok_accounts.csv")
        sys.exit(1)

    accounts_csv = sys.argv[1]
    df_accounts = pd.read_csv(accounts_csv).dropna(subset=["handle", "country", "sector"])
    df_accounts["handle"] = df_accounts["handle"].apply(normalize_handle)

    # DB ping
    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text("SELECT 1"))

    # Skip handles already present for TikTok
    existing = pd.read_sql("SELECT handle FROM accounts WHERE platform='tiktok';", engine)
    existing = set(existing["handle"].str.strip().str.lower().tolist())
    before = len(df_accounts)
    df_accounts = df_accounts[~df_accounts["handle"].isin(existing)].copy()
    after = len(df_accounts)
    print(f"📊 {before - after} handles skipped (already in DB).")
    if df_accounts.empty:
        print("✅ No new TikTok handles to scrape.")
        return
    else:
        print(f"🚀 {after} new TikTok handles will be scraped now.")

    # Ensure accounts exist
    upsert_accounts(engine, df_accounts)
    handle_to_id = get_account_id_map(engine)

    # --- Apify call ---
    client = ApifyClient(os.getenv("APIFY_TOKEN"))
    ACTOR_ID = os.getenv("APIFY_TIKTOK_ACTOR_ID", "clockworks/tiktok-scraper")

    profiles = df_accounts["handle"].dropna().tolist()
    actor_input = {
        "profiles": profiles,           # TikTok usernames (no @)
        "resultsPerPage": 50,
        "excludePinnedPosts": False,
        "profileScrapeSections": ["videos"],
        "profileSorting": "latest",
    }

    run = client.actor(ACTOR_ID).call(run_input=actor_input)

    # Collect items
    items = []
    dataset_client = client.dataset(run["defaultDatasetId"])
    for item in dataset_client.iterate_items():
        items.append(item)

    if not items:
        print("No items returned from Apify. Check token/actor input/quotas.")
        return

    raw = pd.json_normalize(items)

    # Debug preview
    try:
        time_cols = [c for c in raw.columns if any(t in c.lower() for t in ["time", "date", "create"])]
        print("🕒 Candidate datetime columns (sample):", time_cols[:20])
        raw.head(50).to_csv("apify_raw_preview_tiktok.csv", index=False)
        print("Saved apify_raw_preview_tiktok.csv")
    except Exception:
        pass

    # --- Map fields ---
    mapped = []
    for _, row in raw.iterrows():
        username = (
            row.get("authorMeta.name")
            or row.get("author.uniqueId")
            or row.get("authorMeta.uniqueId")
        )
        handle = normalize_handle(username)

        # video id candidates
        video_id = row.get("id") or row.get("video.id") or row.get("awemeId")
        if not handle or not _valid_id(video_id):
            continue  # skip invalid

        # URL + caption
        url = row.get("url") or row.get("shareUrl") or row.get("videoUrl")
        caption = row.get("text") or row.get("desc")
        if pd.isna(url): url = None
        if pd.isna(caption): caption = None

        # hashtags
        hashtags = None
        if isinstance(caption, str):
            tags = [w for w in caption.split() if isinstance(w, str) and w.startswith("#")]
            hashtags = " ".join(tags) if tags else None

        # metrics
        likes    = row.get("diggCount")
        comments = row.get("commentCount")
        shares   = row.get("shareCount")
        views    = row.get("playCount")
        saved    = row.get("collectCount")

        # posted_at from multiple options
        posted_at = None
        for k in ["createTime", "create_time", "uploadedAt", "createTimeISO"]:
            if k in row and row.get(k) is not None and not (isinstance(row.get(k), float) and pd.isna(row.get(k))):
                posted_at = parse_any_datetime(row.get(k))
                if posted_at:
                    break

        followers_now = extract_followers_from_row(row)

        mapped.append({
            "handle": handle,
            "post_id": f"tt_{str(video_id).strip()}",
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
        print("No mapped TikTok posts.")
        return

    # Join country/sector from CSV
    df_posts = df_posts.merge(
        df_accounts[["handle", "country", "sector"]],
        on="handle", how="left"
    )

    # --- HARDEN ROWS BEFORE UPSERT ---

    # Drop any bad/invalid ids
    df_posts = df_posts[df_posts["post_id"].notna()].copy()
    df_posts = df_posts[~df_posts["post_id"].str.fullmatch(r"tt_(nan|none|null)", case=False, na=False)]

    # Ensure timestamps are either proper Python datetime or None (not NaT)
    df_posts["posted_at"] = pd.to_datetime(df_posts["posted_at"], utc=True, errors="coerce")
    df_posts.loc[df_posts["posted_at"].isna(), "posted_at"] = None
    df_posts["posted_at"] = df_posts["posted_at"].apply(lambda x: x.to_pydatetime() if pd.notna(x) else None)

    # Clean numeric counts: coerce to non-negative ints or None
    for c in ["likes", "comments", "shares", "views", "saved", "followers_at_post"]:
        if c in df_posts.columns:
            df_posts[c] = pd.to_numeric(df_posts[c], errors="coerce")
            df_posts.loc[df_posts[c] < 0, c] = None

    # Ensure text-like columns are None (not NaN)
    for c in ["post_url", "caption", "hashtags", "country", "sector"]:
        if c in df_posts.columns:
            df_posts.loc[pd.isna(df_posts[c]), c] = None

    # Optionally keep only rows that look like actual videos (non-empty signal)
    has_any_signal = (
        df_posts["post_url"].notna()
        | df_posts["views"].notna()
        | df_posts["likes"].notna()
        | df_posts["comments"].notna()
    )
    df_posts = df_posts[has_any_signal].copy()

    # Backfill accounts.followers from observed followers_at_post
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

    # Rebuild handle -> account_id map and merge
    handle_to_id = get_account_id_map(engine)
    df_posts["account_id"] = df_posts["handle"].map(handle_to_id)

    # Save unmatched handles for review
    unmatched = df_posts[df_posts["account_id"].isna()][["handle"]].drop_duplicates()
    if not unmatched.empty:
        unmatched.to_csv("skipped_handles_tiktok.csv", index=False)
        print(f"Saved {len(unmatched)} unmatched handles to skipped_handles_tiktok.csv")

    # Drop posts with no account_id
    before_n = len(df_posts)
    df_posts = df_posts[df_posts["account_id"].notna()].copy()
    after_n = len(df_posts)
    if before_n - after_n > 0:
        print(f"Skipped {before_n - after_n} posts due to missing account_id.")

    df_posts["account_id"] = df_posts["account_id"].astype(int)

    # Upsert posts
    upsert_posts(engine, df_posts)
    print(f"Ingested/updated {len(df_posts)} TikTok posts with timestamps parsed.")

if __name__ == "__main__":
    main()

