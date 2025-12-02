#!/usr/bin/env python3
import os
import sys
from urllib.parse import urlparse, parse_qs
from datetime import datetime
import pandas as pd
import numpy as np
from dotenv import load_dotenv
from apify_client import ApifyClient
from sqlalchemy import text
from db import get_engine

"""
Usage:
  python reuse_apify_dataset_facebook.py facebook_accounts.csv <DATASET_OR_RUN_ID_OR_URL> [YEAR] [strict]

Examples:
  python reuse_apify_dataset_facebook.py facebook_accounts.csv Lq6JnB4G27gpIIw7e 2025
  python reuse_apify_dataset_facebook.py facebook_accounts.csv datasets/Lq6JnB4G27gpIIw7e 2025
  python reuse_apify_dataset_facebook.py facebook_accounts.csv OcTaNUne6cU4Hu4Iu 2025
  python reuse_apify_dataset_facebook.py facebook_accounts.csv https://console.apify.com/actors/<actorId>/runs/OcTaNUne6cU4Hu4Iu 2025 strict
"""

# ---------------------------
# Helpers
# ---------------------------

def normalize_handle(s: str) -> str | None:
    if not isinstance(s, str):
        return None
    s = s.strip()
    if not s:
        return None
    if s.startswith("@"):
        s = s[1:]
    return s.lower()

def normalize_fb_handle(raw: str | None) -> str | None:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    low = s.lower()
    if low in {"nan", "none", "null"}:
        return None
    if s.startswith("@"):
        s = s[1:]
    if s.startswith("http"):
        try:
            u = urlparse(s)
            path = u.path.strip("/")
            parts = [p for p in path.split("/") if p]
            qs = parse_qs(u.query or "")
            if parts and parts[0].lower() == "profile.php" and "id" in qs and qs["id"]:
                return f"id-{qs['id'][0]}".lower()
            if parts:
                if parts[0].lower() in {"people", "pg", "pages"} and len(parts) >= 2:
                    guess = parts[1]
                else:
                    guess = parts[0]
                return normalize_handle(guess)
            return None
        except Exception:
            return None
    return normalize_handle(s)


def parse_any_datetime(x):
    """Return a pandas Timestamp with tz, or None."""
    try:
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return None
        if isinstance(x, (int, float)) or (isinstance(x, str) and x.strip().replace(".", "", 1).isdigit()):
            t = int(float(x))
            unit = "ms" if t > 1_000_000_000_000 else "s"
            dt = pd.to_datetime(t, unit=unit, utc=True, errors="coerce")
            return None if pd.isna(dt) else dt
        dt = pd.to_datetime(x, utc=True, errors="coerce")
        return None if pd.isna(dt) else dt
    except Exception:
        return None

def as_datetime_or_none(v):
    if isinstance(v, pd.Timestamp):
        return None if pd.isna(v) else v.to_pydatetime()
    return v if isinstance(v, datetime) else None

def _to_float(x):
    try:
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return None
        return float(x)
    except Exception:
        return None

def _nonempty_str(x):
    return isinstance(x, str) and x.strip() != ""

# ---------------------------
# Apify id resolver
# ---------------------------

def resolve_dataset_id(client: ApifyClient, raw: str) -> str:
    """Accept dataset id, dataset url, run id, run url. Return dataset id."""
    s = (raw or "").strip().rstrip("/")
    # URL
    if s.startswith("http"):
        parts = urlparse(s).path.strip("/").split("/")
        if "datasets" in parts:
            return parts[parts.index("datasets") + 1]
        if "runs" in parts:
            run_id = parts[parts.index("runs") + 1]
            run = client.run(run_id).get()
            ds = run.get("defaultDatasetId")
            if not ds:
                raise ValueError(f"Run {run_id} has no defaultDatasetId")
            return ds
    # Path tokens
    if s.startswith("datasets/"):
        return s.split("/", 1)[1]
    if s.startswith("runs/"):
        run_id = s.split("/", 1)[1]
        run = client.run(run_id).get()
        ds = run.get("defaultDatasetId")
        if not ds:
            raise ValueError(f"Run {run_id} has no defaultDatasetId")
        return ds
    # Bare token
    try:
        if client.dataset(s).get() is not None:
            return s
    except Exception:
        pass
    run = client.run(s).get()
    ds = run.get("defaultDatasetId")
    if not ds:
        raise ValueError(f"Run {s} has no defaultDatasetId")
    return ds

# ---------------------------
# Field extractors
# ---------------------------

def extract_handle(row: pd.Series):
    h = (
        row.get("pageUsername")
        or row.get("username")
        or row.get("page.username")
        or row.get("from.username")
        or row.get("author.username")
        or None
    )
    if h:
        return normalize_fb_handle(h)
    # explicit ids
    for k in ["pageId", "page.id", "author.id", "from.id"]:
        if k in row and row.get(k):
            return f"id-{str(row.get(k)).strip().lower()}"
    # try any URL like field
    url_like = (
        row.get("pageUrl")
        or row.get("page.url")
        or row.get("fromUrl")
        or row.get("authorUrl")
        or row.get("permalinkUrl")
        or row.get("url")
    )
    return normalize_fb_handle(url_like)

def extract_post_id(row: pd.Series):
    pid = row.get("id") or row.get("postId") or row.get("post_id")
    if pid:
        return str(pid)
    link = row.get("permalinkUrl") or row.get("url")
    if isinstance(link, str) and link.strip():
        try:
            parts = urlparse(link).path.strip("/").split("/")
            if parts:
                return "fb_" + parts[-1]
        except Exception:
            pass
    return None

def detect_content_type(row: pd.Series) -> str:
    typ = str(row.get("type", "")).lower() or str(row.get("postType", "")).lower()
    if bool(row.get("isVideo")) or bool(row.get("is_video")):
        return "video"
    if _nonempty_str(row.get("videoUrl")) or _nonempty_str(row.get("video.url")):
        return "video"
    if (_to_float(row.get("videoViewCount")) or 0) > 0:
        return "video"
    if "video" in typ:
        return "video"
    return "image"

def extract_posted_at(row: pd.Series):
    candidates = [
        "createTimeISO", "createTime", "publishTime", "publishedTime",
        "timestamp", "createdTime", "createdAt", "date"
    ]
    for k in candidates:
        if k in row and row.get(k) is not None:
            dt = parse_any_datetime(row.get(k))
            if dt is not None:
                return dt
    # last resort
    for k, v in row.items():
        lk = str(k).lower()
        if any(tok in lk for tok in ["time", "date", "created", "publish"]):
            dt = parse_any_datetime(v)
            if dt is not None:
                return dt
    return None

def extract_counts(row: pd.Series):
    likes = (
        row.get("likes")
        or row.get("likeCount")
        or row.get("reactions")
        or row.get("reactionCount")
        or row.get("reactions.count")
    )
    comments = (
        row.get("comments")
        or row.get("commentCount")
        or row.get("commentsCount")
        or row.get("comments.count")
    )
    shares = row.get("shares") or row.get("shareCount") or row.get("shares.count")
    views = row.get("views") or row.get("viewCount") or row.get("videoViewCount") or row.get("playCount")
    saved = row.get("saved") or row.get("saveCount")

    def clean_nonneg(x):
        xf = _to_float(x)
        if xf is None:
            return None
        return int(xf) if xf >= 0 else None

    return (
        clean_nonneg(likes),
        clean_nonneg(comments),
        clean_nonneg(shares),
        clean_nonneg(views),
        clean_nonneg(saved),
    )

def extract_followers(row: pd.Series):
    for k in ["pageFanCount", "followersCount", "followers", "authorFollowers", "page.followers", "page.fanCount"]:
        if k in row and row.get(k) is not None:
            v = _to_float(row.get(k))
            if v is not None and v >= 0:
                return int(v)
    return None

# ---------------------------
# DB helpers
# ---------------------------

def upsert_accounts(engine, df_accounts: pd.DataFrame):
    with engine.begin() as conn:
        for _, r in df_accounts.iterrows():
            conn.execute(
                text("""
                    INSERT INTO accounts (handle, platform, country, sector, followers)
                    VALUES (:handle, 'facebook', :country, :sector, :followers)
                    ON CONFLICT (handle, platform)
                    DO UPDATE SET
                        country    = EXCLUDED.country,
                        sector     = EXCLUDED.sector,
                        followers  = COALESCE(EXCLUDED.followers, accounts.followers),
                        scraped_at = NOW();
                """),
                {
                    "handle": r["handle"],
                    "country": r.get("country"),
                    "sector": r.get("sector"),
                    "followers": int(r["followers"]) if pd.notna(r.get("followers")) else None,
                },
            )

def get_account_id_map(engine) -> dict:
    with engine.begin() as conn:
        rows = conn.execute(
            text("SELECT account_id, handle FROM accounts WHERE platform='facebook';")
        ).mappings().all()
    return {normalize_fb_handle(r["handle"]): r["account_id"] for r in rows}

def upsert_posts(engine, posts_df: pd.DataFrame):
    with engine.begin() as conn:
        for _, r in posts_df.iterrows():
            conn.execute(
                text("""
                    INSERT INTO posts (
                        post_id, account_id, platform, country, sector, post_url,
                        content_type, caption, hashtags, posted_at, likes, comments,
                        shares, views, saved, followers_at_post
                    ) VALUES (
                        :post_id, :account_id, 'facebook', :country, :sector, :post_url,
                        :content_type, :caption, :hashtags, :posted_at, :likes, :comments,
                        :shares, :views, :saved, :followers_at_post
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
                """),
                {
                    "post_id": r["post_id"],
                    "account_id": int(r["account_id"]),
                    "country": r.get("country"),
                    "sector": r.get("sector"),
                    "post_url": r.get("post_url"),
                    "content_type": r.get("content_type"),
                    "caption": r.get("caption"),
                    "hashtags": r.get("hashtags"),
                    "posted_at": as_datetime_or_none(r.get("posted_at")),
                    "likes": int(r["likes"]) if pd.notna(r.get("likes")) else None,
                    "comments": int(r["comments"]) if pd.notna(r.get("comments")) else None,
                    "shares": int(r["shares"]) if pd.notna(r.get("shares")) else None,
                    "views": int(r["views"]) if pd.notna(r.get("views")) else None,
                    "saved": int(r["saved"]) if pd.notna(r.get("saved")) else None,
                    "followers_at_post": int(r["followers_at_post"]) if pd.notna(r.get("followers_at_post")) else None,
                },
            )

# ---------------------------
# Main
# ---------------------------

def main():
    load_dotenv()

    if len(sys.argv) < 3:
        print("Usage: python reuse_apify_dataset_facebook.py facebook_accounts.csv <DATASET_OR_RUN_ID_OR_URL> [YEAR] [strict]")
        sys.exit(1)

    accounts_csv = sys.argv[1]
    dataset_arg = sys.argv[2]
    year_filter = int(sys.argv[3]) if len(sys.argv) > 3 and sys.argv[3].isdigit() else None
    strict_mode = False
    if len(sys.argv) > 3 and isinstance(sys.argv[3], str) and sys.argv[3].lower() == "strict":
        strict_mode = True
    if len(sys.argv) > 4 and isinstance(sys.argv[4], str) and sys.argv[4].lower() == "strict":
        strict_mode = True

    # Accounts CSV
    df_accounts = pd.read_csv(accounts_csv).dropna(subset=["handle", "country", "sector"])
    df_accounts["handle"] = df_accounts["handle"].apply(normalize_fb_handle)

    # DB
    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text("SELECT 1"))

    # Ensure accounts exist first
    upsert_accounts(engine, df_accounts)

    # Initial handle map
    handle_to_id = get_account_id_map(engine)
    print(f"account_id map size: {len(handle_to_id)}  sample keys: {list(handle_to_id.keys())[:5]}")

    # Apify dataset
    client = ApifyClient(os.getenv("APIFY_TOKEN"))
    dataset_id = resolve_dataset_id(client, dataset_arg)
    print(f"Using dataset: {dataset_id}")

    items = list(client.dataset(dataset_id).iterate_items())
    if not items:
        print("No items in dataset.")
        return

    raw = pd.json_normalize(items)

    # preview for troubleshooting
    try:
        time_cols = [c for c in raw.columns if any(tok in c.lower() for tok in ["time", "date", "created", "publish"])]
        print("Candidate datetime columns (sample):", time_cols[:25])
        raw.head(100).to_csv("apify_raw_preview_facebook.csv", index=False)
        print("Saved apify_raw_preview_facebook.csv")
    except Exception:
        pass

    # Map fields
    mapped = []
    for _, row in raw.iterrows():
        handle = extract_handle(row)
        post_id = extract_post_id(row)
        if not handle or not post_id:
            continue

        post_url = row.get("permalinkUrl") or row.get("url") or None
        caption = row.get("message") or row.get("text") or row.get("caption") or None
        hashtags = None
        if isinstance(caption, str):
            tags = [w for w in caption.split() if isinstance(w, str) and w.startswith("#")]
            hashtags = " ".join(tags) if tags else None

        posted_at = extract_posted_at(row)
        likes, comments, shares, views, saved = extract_counts(row)
        followers_now = extract_followers(row)
        content_type = detect_content_type(row)

        mapped.append({
            "handle": handle,
            "post_id": str(post_id),
            "post_url": post_url,
            "content_type": content_type,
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
        print("No mapped posts from dataset.")
        return

    # Filter by year if requested
    if year_filter is not None:
        df_posts["posted_at"] = df_posts["posted_at"].apply(lambda x: x if isinstance(x, pd.Timestamp) else None)
        before = len(df_posts)
        df_posts = df_posts[df_posts["posted_at"].notna()].copy()
        df_posts = df_posts[df_posts["posted_at"].dt.year == year_filter].copy()
        print(f"Filtered by year {year_filter}: kept {len(df_posts)} of {before}")

    # Join country and sector from CSV
    df_posts["handle"] = df_posts["handle"].apply(normalize_fb_handle)
    df_posts = df_posts.merge(df_accounts[["handle", "country", "sector"]], on="handle", how="left")

    # Optionally restrict to only CSV pages
    if strict_mode:
        csv_handles = set(df_accounts["handle"])
        b = len(df_posts)
        df_posts = df_posts[df_posts["handle"].isin(csv_handles)].copy()
        print(f"Strict mode on. Kept {len(df_posts)} of {b} posts that match CSV handles.")

    # Enrich accounts.followers from observed post level counts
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
                conn.execute(
                    text("""
                        UPDATE accounts
                        SET followers = GREATEST(COALESCE(followers, 0), :fobs),
                            scraped_at = NOW()
                        WHERE platform='facebook' AND handle=:h;
                    """),
                    {"h": rr["handle"], "fobs": int(rr["followers_observed"])}
                )

    # Refresh handle map, then fill account ids
    handle_to_id = get_account_id_map(engine)

    # Auto backfill any handles missing in DB, unless strict mode
    if not strict_mode:
        known = set(handle_to_id.keys())
        seen = set(h for h in df_posts["handle"].dropna().unique() if isinstance(h, str) and h.strip() and h.lower() not in {"nan", "none", "null"})
        missing = sorted(seen - known)
        print(f"Missing handles not in DB: {len(missing)}")
        if missing:
            acc_lookup = df_accounts.set_index("handle")[["country", "sector"]].to_dict("index")
            rows = []
            bad_rows = []
            for h in missing:
                meta = acc_lookup.get(h, {})
                country = meta.get("country")
                sector = meta.get("sector")
                if country and sector:
                    rows.append({"handle": h, "country": country, "sector": sector, "followers": None})
                else:
                    bad_rows.append({"handle": h, "reason": "no country/sector in CSV"})
            if bad_rows:
                pd.DataFrame(bad_rows).to_csv("skipped_handles_fb_missing_meta.csv", index=False)
                print(f"Saved {len(bad_rows)} handles without metadata to skipped_handles_fb_missing_meta.csv")
            if rows:
                df_missing = pd.DataFrame(rows)
                upsert_accounts(engine, df_missing)
                handle_to_id = get_account_id_map(engine)
            else:
                print("No safe backfills with complete metadata.")

    # Map to account_id
    df_posts["account_id"] = df_posts["handle"].map(handle_to_id)

    # Save unmatched for inspection
    unmatched = df_posts[df_posts["account_id"].isna()][["handle"]].drop_duplicates()
    if not unmatched.empty:
        unmatched.to_csv("skipped_handles_fb.csv", index=False)
        print(f"Saved {len(unmatched)} unmatched handles to skipped_handles_fb.csv")

    before = len(df_posts)
    df_posts = df_posts[df_posts["account_id"].notna()].copy()
    after = len(df_posts)
    if before - after > 0:
        print(f"Skipped {before - after} posts due to missing account_id.")

    if df_posts.empty:
        print("No rows left to upsert.")
        return

    # Final types and upsert
    df_posts["account_id"] = df_posts["account_id"].astype(int)
    upsert_posts(engine, df_posts)
    print(f"Upserted {len(df_posts)} Facebook posts from dataset {dataset_id}.")

if __name__ == "__main__":
    main()
