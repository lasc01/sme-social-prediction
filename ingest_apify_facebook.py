import os
import sys
import hashlib
from urllib.parse import urlparse
from datetime import datetime
import pandas as pd

from dotenv import load_dotenv
from apify_client import ApifyClient
from sqlalchemy import text
from db import get_engine

"""
Usage:
  python ingest_apify_facebook.py facebook_accounts.csv

CSV required columns:
  handle,country,sector[,followers]
handle can be a page slug (ShopNameIE) or a full URL like https://www.facebook.com/ShopNameIE/
"""

# ---------------------------
# Helpers
# ---------------------------

def normalize_handle(x):
    if not isinstance(x, str):
        return None
    s = x.strip()
    # Allow full URLs, extract the first path segment
    if s.startswith("http"):
        try:
            p = urlparse(s)
            parts = [t for t in p.path.split("/") if t]
            if parts:
                s = parts[0]
        except Exception:
            pass
    s = s.split("?")[0].strip("/")
    return s.lower()


def _coerce_count(v):
    """Return a nonnegative int from many shapes, or None."""
    try:
        if v is None or (isinstance(v, float) and pd.isna(v)):
            return None
        if isinstance(v, (int, float)):
            vv = int(float(v))
            return vv if vv >= 0 else None
        if isinstance(v, str):
            s = v.strip().replace(",", "")
            if s.isdigit():
                vv = int(s)
                return vv if vv >= 0 else None
        if isinstance(v, dict):
            for key in ["count", "total", "value", "totalCount", "summary.total_count"]:
                if key in v and v[key] is not None:
                    return _coerce_count(v[key])
        if isinstance(v, list):
            return len(v)
    except Exception:
        return None
    return None


def first_count(row, candidates):
    """Look up the first usable count across several field names."""
    for k in candidates:
        if k in row and row.get(k) is not None:
            c = _coerce_count(row.get(k))
            if c is not None:
                return c
    return None


def extract_views_fb(row):
    # common spots for view metrics on FB posts and video attachments
    candidates = [
        "views", "viewCount", "videoViewCount", "videoViews", "playCount",
        "video.playCount", "attachment.media.play_count",
        "insights.views", "video_view_count", "stream_view_count", "live_views",
    ]
    return first_count(row, candidates)


def extract_followers_count(row):
    """
    Try many likely keys for Facebook page followers, fans or likes.
    You can add or tweak keys after inspecting apify_raw_preview_facebook.csv.
    """
    candidates = [
        "followersCount",
        "followerCount",
        "pageFollowers",
        "page_followers",
        "page.fanCount",
        "page.fan_count",
        "fanCount",
        "fan_count",
        "pageLikes",
        "page_likes",
        "likesCount",
        "likeCount",
        "owner.followersCount",
        "owner.fanCount",
        "owner.fans",
        "author.followers",
        "author.followersCount",
    ]
    return first_count(row, candidates)


def parse_any_datetime(val):
    try:
        if val is None or (isinstance(val, float) and pd.isna(val)):
            return None

        # numeric epoch, seconds or milliseconds
        if isinstance(val, (int, float)) or (isinstance(val, str) and val.strip().replace(".", "", 1).isdigit()):
            t = int(float(val))
            unit = "ms" if t > 1_000_000_000_000 else "s"
            dt = pd.to_datetime(t, unit=unit, utc=True, errors="coerce")
            return None if pd.isna(dt) else dt.to_pydatetime()

        # ISO like string
        dt = pd.to_datetime(val, utc=True, errors="coerce")
        return None if pd.isna(dt) else dt.to_pydatetime()
    except Exception:
        return None


def detect_content_type(row):
    # Strong signals for video, else image
    t = str(row.get("type", "")).lower()
    if t in {"video", "live", "reel"}:
        return "video"

    video_url = row.get("videoUrl") or row.get("video.url")
    if isinstance(video_url, str) and video_url.strip():
        return "video"

    for k in ["videoViewCount", "views", "video.views", "videoPlayCount", "videoDuration"]:
        v = row.get(k)
        try:
            if v is not None and float(v) > 0:
                return "video"
        except Exception:
            pass

    return "image"


def extract_posted_at(row):
    candidates = [
        "timestamp", "publishDate", "publishedTime", "publishedAt",
        "createTime", "createTimeISO", "createdAt", "created_time", "time",
    ]
    for k in candidates:
        if k in row and row.get(k) is not None:
            dt = parse_any_datetime(row.get(k))
            if dt:
                return dt
    # fallback sniff
    for k, v in row.items():
        lk = str(k).lower()
        if any(tok in lk for tok in ["time", "date", "created", "publish"]):
            dt = parse_any_datetime(v)
            if dt:
                return dt
    return None


def safe_int(x):
    try:
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return None
        v = int(float(x))
        return v if v >= 0 else None
    except Exception:
        return None


def upsert_accounts(engine, df_accounts):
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
                    "country": r["country"],
                    "sector": r["sector"],
                    "followers": safe_int(r.get("followers")),
                },
            )


def get_account_id_map(engine):
    with engine.begin() as conn:
        rows = conn.execute(
            text("SELECT account_id, handle FROM accounts WHERE platform='facebook';")
        ).mappings().all()
    return {row["handle"].strip().lower(): row["account_id"] for row in rows}


def upsert_posts(engine, posts_df):
    with engine.begin() as conn:
        for _, r in posts_df.iterrows():
            conn.execute(
                text("""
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
                """),
                {
                    "post_id": r["post_id"],
                    "account_id": int(r["account_id"]),
                    "platform": "facebook",
                    "country": r.get("country"),
                    "sector": r.get("sector"),
                    "post_url": r.get("post_url"),
                    "content_type": r.get("content_type"),
                    "caption": r.get("caption"),
                    "hashtags": r.get("hashtags"),
                    "posted_at": r.get("posted_at"),
                    "likes": safe_int(r.get("likes")),
                    "comments": safe_int(r.get("comments")),
                    "shares": safe_int(r.get("shares")),
                    "views": safe_int(r.get("views")),
                    "saved": safe_int(r.get("saved")),
                    "followers_at_post": safe_int(r.get("followers_at_post")),
                },
            )


def mk_fb_url(handle):
    return f"https://www.facebook.com/{handle}/"


def fallback_post_id(item):
    # If the actor does not provide a stable id, hash the URL as a last resort
    url = item.get("postUrl") or item.get("url") or ""
    if url:
        h = hashlib.md5(url.encode("utf-8")).hexdigest()[:16]
        return f"fb_{h}"
    return None


# ---------------------------
# Main
# ---------------------------

def main():
    load_dotenv()

    if len(sys.argv) < 2:
        print("Usage: python ingest_apify_facebook.py facebook_accounts.csv")
        sys.exit(1)

    # Read and normalize input CSV
    accounts_csv = sys.argv[1]
    df_acc = (
        pd.read_csv(accounts_csv)
        .dropna(subset=["handle", "country", "sector"])
        .copy()
    )
    df_acc["handle"] = df_acc["handle"].apply(normalize_handle)

    # DB ok
    engine = get_engine()
    with engine.begin() as c:
        c.execute(text("SELECT 1"))

    # Skip already scraped handles for facebook
    existing = pd.read_sql(
        "SELECT handle FROM accounts WHERE platform='facebook';",
        engine,
    )
    existing = set(existing["handle"].str.strip().str.lower().tolist())
    before = len(df_acc)
    df_acc = df_acc[~df_acc["handle"].isin(existing)].copy()
    skipped = before - len(df_acc)
    print(f"📊 {skipped} handles skipped, already in DB.")
    if df_acc.empty:
        print("✅ No new Facebook handles to scrape.")
        return
    print(f"🚀 {len(df_acc)} new Facebook handles will be scraped now.")

    # Ensure accounts exist
    upsert_accounts(engine, df_acc)

    # Apify
    token = os.getenv("APIFY_TOKEN")
    actor_id = os.getenv("APIFY_FACEBOOK_ACTOR_ID")
    if not token or not actor_id:
        print("Set APIFY_TOKEN and APIFY_FACEBOOK_ACTOR_ID in your .env")
        sys.exit(2)

    client = ApifyClient(token)

    # Most FB actors accept start URLs for pages
    start_urls = [{"url": mk_fb_url(h)} for h in df_acc["handle"].tolist()]

    YEAR_FILTER = int(os.getenv("FB_YEAR_FILTER", "2025"))

    actor_input = {
        "startUrls": start_urls,
        "resultsType": "posts",
        "resultsLimit": 50,
        "maxRequestRetries": 2,
        "proxyConfiguration": {"useApifyProxy": True},
        # If your actor supports these, it will respect the date range
        "fromDate": f"{YEAR_FILTER}-01-01",
        "toDate":   f"{YEAR_FILTER}-12-31",
    }

    cookies_json = os.getenv("APIFY_FACEBOOK_COOKIES_JSON")
    if cookies_json:
        actor_input["cookies"] = cookies_json

    run = client.actor(actor_id).call(run_input=actor_input)

    # Collect dataset items
    items = list(client.dataset(run["defaultDatasetId"]).iterate_items())
    if not items:
        print("No items returned from Apify. Check actor settings or permissions.")
        return

    raw = pd.json_normalize(items)

    # debug preview
    try:
        cand = [c for c in raw.columns if any(t in c.lower() for t in ["time", "date", "publish", "create"])]
        print("🕒 Candidate datetime columns (sample):", cand[:20])
        raw.head(50).to_csv("apify_raw_preview_facebook.csv", index=False)
        print("Saved apify_raw_preview_facebook.csv")
    except Exception:
        pass

    # Map fields
    mapped = []
    for _, row in raw.iterrows():
        rowd = row.to_dict()

        # handle from username like fields or from post URL
        handle = (
            rowd.get("pageUsername") or rowd.get("ownerUsername")
            or rowd.get("username") or rowd.get("page.username")
        )
        if not handle:
            url_guess = rowd.get("postUrl") or rowd.get("url")
            if isinstance(url_guess, str):
                handle = normalize_handle(url_guess)

        post_id = rowd.get("id") or rowd.get("postId") or rowd.get("post_id")
        if not post_id:
            post_id = fallback_post_id(rowd)
        if not post_id:
            continue
        if not str(post_id).startswith("fb_"):
            post_id = f"fb_{post_id}"

        post_url = rowd.get("postUrl") or rowd.get("url")

        caption = rowd.get("text") or rowd.get("content") or rowd.get("message")
        hashtags = None
        if isinstance(caption, str):
            tags = [w for w in caption.split() if w.startswith("#")]
            hashtags = " ".join(tags) if tags else None

        content_type = detect_content_type(rowd)

        # robust metrics extraction
        likes = first_count(rowd, [
            "reactionsCount", "likes", "likeCount",
            "reaction.count", "summary.total_reactions",
        ])
        comments = first_count(rowd, [
            "commentsCount", "commentCount", "comments", "comments.count",
            "summary.total_comments", "commentSummary.total_count",
            "topLevelComments",
        ])
        shares = first_count(rowd, [
            "sharesCount", "shareCount", "sharedCount", "shares", "share.count",
            "summary.total_shares",
        ])
        views = extract_views_fb(rowd)
        saved = None  # Facebook does not expose saves publicly
        followers_now = extract_followers_count(rowd)

        posted_at = extract_posted_at(rowd)
        # keep only the target year, skip rows without a valid timestamp
        if not posted_at or posted_at.year != YEAR_FILTER:
            continue

        hh = normalize_handle(handle)
        if not hh:
            continue

        mapped.append(
            {
                "handle": hh,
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
            }
        )

    df_posts = pd.DataFrame(mapped)
    if df_posts.empty:
        print("No mapped posts. Check apify_raw_preview_facebook.csv to inspect actor output.")
        return

    # Join country and sector from CSV
    df_posts = df_posts.merge(
        df_acc[["handle", "country", "sector"]],
        on="handle",
        how="left",
    )

    # Enrich accounts.followers from any post level follower values we found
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
                        WHERE platform = 'facebook' AND handle = :h;
                    """),
                    {"h": rr["handle"], "fobs": int(rr["followers_observed"])},
                )

    # Pull followers from accounts as a fallback for each post
    accounts_meta = pd.read_sql("""
        SELECT handle, followers
        FROM accounts
        WHERE platform = 'facebook';
    """, engine)
    accounts_meta["handle"] = accounts_meta["handle"].str.strip().str.lower()

    df_posts = df_posts.merge(
        accounts_meta,
        on="handle",
        how="left",
        suffixes=("", "_acct"),
    )
    df_posts["followers_at_post"] = df_posts["followers_at_post"].fillna(df_posts["followers"])

    # Build handle to account_id
    handle_to_id = get_account_id_map(engine)
    df_posts["account_id"] = df_posts["handle"].map(handle_to_id)

    # Log handles not in DB
    unmatched = df_posts[df_posts["account_id"].isna()][["handle"]].drop_duplicates()
    if not unmatched.empty:
        unmatched.to_csv("skipped_handles_facebook.csv", index=False)
        print(f"Saved {len(unmatched)} unmatched handles to skipped_handles_facebook.csv")

    # Keep only rows that have an account_id
    before = len(df_posts)
    df_posts = df_posts[df_posts["account_id"].notna()].copy()
    after = len(df_posts)
    if before - after > 0:
        print(f"Skipped {before - after} posts due to missing account_id.")

    df_posts["account_id"] = df_posts["account_id"].astype(int)

    # Upsert
    upsert_posts(engine, df_posts)
    print(f"Ingested or updated {len(df_posts)} Facebook posts.")


if __name__ == "__main__":
    main()










# import os
# import sys
# import hashlib
# from urllib.parse import urlparse
# from datetime import datetime
# import pandas as pd

# from dotenv import load_dotenv
# from apify_client import ApifyClient
# from sqlalchemy import text
# from db import get_engine

# """
# Usage:
#   python ingest_apify_facebook.py facebook_accounts.csv

# CSV required columns:
#   handle,country,sector[,followers]
# handle can be a page slug (ShopNameIE) or a full URL like https://www.facebook.com/ShopNameIE/
# """

# # ---------------------------
# # Helpers
# # ---------------------------

# def normalize_handle(x):
#     if not isinstance(x, str):
#         return None
#     s = x.strip()
#     # Allow full URLs, extract the first path segment
#     if s.startswith("http"):
#         try:
#             p = urlparse(s)
#             parts = [t for t in p.path.split("/") if t]
#             # common page patterns: /<page>/, /profile.php?id=..., etc
#             if parts:
#                 s = parts[0]
#             else:
#                 s = s
#         except Exception:
#             pass
#     # Remove trailing slashes or query fragments someone pasted
#     s = s.split("?")[0].strip("/")
#     return s.lower()

# def _coerce_count(v):
#     """Return a nonnegative int from many shapes, or None."""
#     try:
#         if v is None or (isinstance(v, float) and pd.isna(v)):
#             return None
#         if isinstance(v, (int, float)):
#             vv = int(float(v))
#             return vv if vv >= 0 else None
#         if isinstance(v, str):
#             s = v.strip().replace(",", "")
#             if s.isdigit():
#                 vv = int(s)
#                 return vv if vv >= 0 else None
#         if isinstance(v, dict):
#             for k in ["count", "total", "value", "totalCount", "summary.total_count"]:
#                 if k in v and v[k] is not None:
#                     return _coerce_count(v[k])
#         if isinstance(v, list):
#             return len(v)
#     except Exception:
#         return None
#     return None

# def first_count(row, candidates):
#     """Pick the first usable integer across possible field names."""
#     for k in candidates:
#         if k in row and row.get(k) is not None:
#             c = _coerce_count(row.get(k))
#             if c is not None:
#                 return c
#     return None

# def extract_views_fb(row):
#     # common spots for view metrics on FB posts and video attachments
#     candidates = [
#         "views", "viewCount", "videoViewCount", "videoViews", "playCount",
#         "video.playCount", "attachment.media.play_count",
#         "insights.views", "video_view_count", "stream_view_count", "live_views"
#     ]
#     return first_count(row, candidates)

# def extract_followers_fb(row):
#     # page level metrics that sometimes leak into post payloads
#     candidates = [
#         "owner.followersCount", "owner.fanCount", "owner.fans",
#         "pageFollowers", "page.followers", "page.likes", "fan_count",
#         "author.followers", "author.followersCount", "followersCount"
#     ]
#     return first_count(row, candidates)


# def _coerce_count(v):
#     """Return a nonnegative int from many container shapes, or None."""
#     try:
#         if v is None or (isinstance(v, float) and pd.isna(v)):
#             return None
#         if isinstance(v, (int, float)):
#             vv = int(float(v))
#             return vv if vv >= 0 else None
#         if isinstance(v, str):
#             s = v.strip().replace(",", "")
#             if s.isdigit():
#                 vv = int(s)
#                 return vv if vv >= 0 else None
#         if isinstance(v, dict):
#             for key in ["count", "total", "value", "totalCount", "summary.total_count"]:
#                 if key in v and v[key] is not None:
#                     return _coerce_count(v[key])
#         if isinstance(v, list):
#             return len(v)
#     except Exception:
#         return None
#     return None

# def first_count(row, candidates):
#     """Look up the first usable count across several field names."""
#     for k in candidates:
#         if k in row and row.get(k) is not None:
#             c = _coerce_count(row.get(k))
#             if c is not None:
#                 return c
#     return None


# def parse_any_datetime(val):
#     try:
#         if val is None or (isinstance(val, float) and pd.isna(val)):
#             return None

#         # numeric epoch, s or ms
#         if isinstance(val, (int, float)) or (isinstance(val, str) and val.strip().replace(".", "", 1).isdigit()):
#             t = int(float(val))
#             unit = "ms" if t > 1_000_000_000_000 else "s"
#             dt = pd.to_datetime(t, unit=unit, utc=True, errors="coerce")
#             return None if pd.isna(dt) else dt.to_pydatetime()

#         # ISO-like string
#         dt = pd.to_datetime(val, utc=True, errors="coerce")
#         return None if pd.isna(dt) else dt.to_pydatetime()
#     except Exception:
#         return None

# def extract_followers_count(row):
#     """
#     Try multiple likely keys for Facebook page followers, fans or likes.
#     Returns int or None.
#     """

#     candidates = [
#         # Common Apify / Facebook keys, adjust to match apify_raw_preview_facebook.csv
#         "followersCount",
#         "followerCount",
#         "pageFollowers",
#         "page_followers",
#         "page.fanCount",
#         "page.fan_count",
#         "fanCount",
#         "fan_count",
#         "pageLikes",
#         "page_likes",
#         "likesCount",
#         "likeCount",
#     ]

#     # This uses the generic helpers you already added for comments/shares
#     return first_count(row, candidates)

# # def extract_followers_count(row):
# #     # Try multiple common places Apify actors put follower stats for pages
# #     candidates = [
# #         "pageFollowers", "followers", "followersCount", "owner.followers",
# #         "owner.followersCount", "page.followers", "pageLikes", "owner.subscribersCount"
# #     ]
# #     for k in candidates:
# #         if k in row and row.get(k) is not None:
# #             try:
# #                 v = int(float(row.get(k)))
# #                 return v if v >= 0 else None
# #             except Exception:
# #                 continue
# #     return None

# def detect_content_type(row):
#     # Strong signals for video, else image
#     t = str(row.get("type", "")).lower()
#     if t in {"video", "live", "reel"}:
#         return "video"
#     # presence of video URL or positive view metrics
#     video_url = row.get("videoUrl") or row.get("video.url")
#     if isinstance(video_url, str) and video_url.strip():
#         return "video"
#     for k in ["videoViewCount", "views", "video.views", "videoPlayCount", "videoDuration"]:
#         v = row.get(k)
#         try:
#             if v is not None and float(v) > 0:
#                 return "video"
#         except Exception:
#             pass
#     return "image"

# def extract_posted_at(row):
#     candidates = [
#         "timestamp", "publishDate", "publishedTime", "publishedAt", "createTime", "createTimeISO",
#         "createdAt", "created_time", "time"
#     ]
#     for k in candidates:
#         if k in row and row.get(k) is not None:
#             dt = parse_any_datetime(row.get(k))
#             if dt:
#                 return dt
#     # fallback sniff
#     for k, v in row.items():
#         lk = str(k).lower()
#         if any(tok in lk for tok in ["time", "date", "created", "publish"]):
#             dt = parse_any_datetime(v)
#             if dt:
#                 return dt
#     return None

# def safe_int(x):
#     try:
#         if x is None or (isinstance(x, float) and pd.isna(x)):
#             return None
#         v = int(float(x))
#         return v if v >= 0 else None
#     except Exception:
#         return None

# def upsert_accounts(engine, df_accounts):
#     with engine.begin() as conn:
#         for _, r in df_accounts.iterrows():
#             conn.execute(
#                 text("""
#                     INSERT INTO accounts (handle, platform, country, sector, followers)
#                     VALUES (:handle, 'facebook', :country, :sector, :followers)
#                     ON CONFLICT (handle, platform)
#                     DO UPDATE SET
#                         country    = EXCLUDED.country,
#                         sector     = EXCLUDED.sector,
#                         followers  = COALESCE(EXCLUDED.followers, accounts.followers),
#                         scraped_at = NOW();
#                 """),
#                 {
#                     "handle": r["handle"],
#                     "country": r["country"],
#                     "sector": r["sector"],
#                     "followers": safe_int(r.get("followers")),
#                 }
#             )

# def get_account_id_map(engine):
#     with engine.begin() as conn:
#         rows = conn.execute(text("SELECT account_id, handle FROM accounts WHERE platform='facebook';")).mappings().all()
#     return {row["handle"].strip().lower(): row["account_id"] for row in rows}

# def upsert_posts(engine, posts_df):
#     with engine.begin() as conn:
#         for _, r in posts_df.iterrows():
#             conn.execute(
#                 text("""
#                     INSERT INTO posts (
#                         post_id, account_id, platform, country, sector, post_url, content_type, caption,
#                         hashtags, posted_at, likes, comments, shares, views, saved, followers_at_post
#                     ) VALUES (
#                         :post_id, :account_id, :platform, :country, :sector, :post_url, :content_type, :caption,
#                         :hashtags, :posted_at, :likes, :comments, :shares, :views, :saved, :followers_at_post
#                     )
#                     ON CONFLICT (post_id) DO UPDATE SET
#                         likes = EXCLUDED.likes,
#                         comments = EXCLUDED.comments,
#                         shares = EXCLUDED.shares,
#                         views = EXCLUDED.views,
#                         saved = EXCLUDED.saved,
#                         caption = EXCLUDED.caption,
#                         hashtags = EXCLUDED.hashtags,
#                         posted_at = EXCLUDED.posted_at,
#                         content_type = EXCLUDED.content_type,
#                         scraped_at = NOW();
#                 """),
#                 {
#                     "post_id": r["post_id"],
#                     "account_id": int(r["account_id"]),
#                     "platform": "facebook",
#                     "country": r.get("country"),
#                     "sector": r.get("sector"),
#                     "post_url": r.get("post_url"),
#                     "content_type": r.get("content_type"),
#                     "caption": r.get("caption"),
#                     "hashtags": r.get("hashtags"),
#                     "posted_at": r.get("posted_at"),   # datetime or None, not "NaT"
#                     "likes": safe_int(r.get("likes")),
#                     "comments": safe_int(r.get("comments")),
#                     "shares": safe_int(r.get("shares")),
#                     "views": safe_int(r.get("views")),
#                     "saved": safe_int(r.get("saved")),
#                     "followers_at_post": int(r["followers_at_post"]) if pd.notna(r.get("followers_at_post")) else None,
#                 }
#             )

# def mk_fb_url(handle):
#     return f"https://www.facebook.com/{handle}/"

# def fallback_post_id(item):
#     # If the actor does not provide a stable id, hash the URL as a last resort
#     url = item.get("postUrl") or item.get("url") or ""
#     if url:
#         h = hashlib.md5(url.encode("utf-8")).hexdigest()[:16]
#         return f"fb_{h}"
#     return None

# # ---------------------------
# # Main
# # ---------------------------

# def main():
#     load_dotenv()

#     if len(sys.argv) < 2:
#         print("Usage: python ingest_apify_facebook.py facebook_accounts.csv")
#         sys.exit(1)

#     # Read and normalize input CSV
#     accounts_csv = sys.argv[1]
#     df_acc = pd.read_csv(accounts_csv).dropna(subset=["handle", "country", "sector"]).copy()
#     df_acc["handle"] = df_acc["handle"].apply(normalize_handle)

#     # DB ok
#     engine = get_engine()
#     with engine.begin() as c:
#         c.execute(text("SELECT 1"))

#     # Skip already scraped handles for facebook
#     existing = pd.read_sql("SELECT handle FROM accounts WHERE platform='facebook';", engine)
#     existing = set(existing["handle"].str.strip().str.lower().tolist())
#     before = len(df_acc)
#     df_acc = df_acc[~df_acc["handle"].isin(existing)].copy()
#     skipped = before - len(df_acc)
#     print(f"📊 {skipped} handles skipped, already in DB.")
#     if df_acc.empty:
#         print("✅ No new Facebook handles to scrape.")
#         return
#     print(f"🚀 {len(df_acc)} new Facebook handles will be scraped now.")

#     # Ensure accounts exist
#     upsert_accounts(engine, df_acc)
#     handle_to_id = get_account_id_map(engine)

#     # Apify
#     token = os.getenv("APIFY_TOKEN")
#     actor_id = os.getenv("APIFY_FACEBOOK_ACTOR_ID")
#     if not token or not actor_id:
#         print("Set APIFY_TOKEN and APIFY_FACEBOOK_ACTOR_ID in your .env")
#         sys.exit(2)

#     client = ApifyClient(token)

#     # Most FB actors accept start URLs for pages. Adjust if your actor expects a different input key.
#     start_urls = [{"url": mk_fb_url(h)} for h in df_acc["handle"].tolist()]

#     actor_input = {
#         "startUrls": start_urls,
#         "resultsType": "posts",         # keep if your actor supports it
#         "resultsLimit": 50,             # tune per your quota
#         "maxRequestRetries": 2,
#         "extendOutputFunction": None,   # leave default
#         "proxyConfiguration": {"useApifyProxy": True},
#     }

#     # Optional cookies for actors that require login
#     cookies_json = os.getenv("APIFY_FACEBOOK_COOKIES_JSON")
#     if cookies_json:
#         actor_input["cookies"] = cookies_json

#     YEAR_FILTER = int(os.getenv("FB_YEAR_FILTER", "2025"))

#     actor_input = {
#         "startUrls": start_urls,
#         "resultsType": "posts",
#         "resultsLimit": 50,
#         "maxRequestRetries": 2,
#         "proxyConfiguration": {"useApifyProxy": True},
#         # If your actor supports these, keep them. If not, they will be ignored.
#         "fromDate": f"{YEAR_FILTER}-01-01",
#         "toDate":   f"{YEAR_FILTER}-12-31",
#     }

#     run = client.actor(actor_id).call(run_input=actor_input)

#     # Collect dataset items
#     items = list(client.dataset(run["defaultDatasetId"]).iterate_items())
#     if not items:
#         print("No items returned from Apify. Check actor settings or permissions.")
#         return

#     raw = pd.json_normalize(items)

#     # debug preview
#     try:
#         cand = [c for c in raw.columns if any(t in c.lower() for t in ["time", "date", "publish", "create"])]
#         print("🕒 Candidate datetime columns (sample):", cand[:20])
#         raw.head(50).to_csv("apify_raw_preview_facebook.csv", index=False)
#         print("Saved apify_raw_preview_facebook.csv")
#     except Exception:
#         pass

#     # Map fields
#     mapped = []
#     for _, row in raw.iterrows():
#         rowd = row.to_dict()

#         # handle from username-like fields or from post URL
#         handle = (
#             rowd.get("pageUsername") or rowd.get("ownerUsername") or
#             rowd.get("username") or rowd.get("page.username")
#         )
#         if not handle:
#             url_guess = rowd.get("postUrl") or rowd.get("url")
#             if isinstance(url_guess, str):
#                 handle = normalize_handle(url_guess)

#         post_id = rowd.get("id") or rowd.get("postId") or rowd.get("post_id")
#         if not post_id:
#             post_id = fallback_post_id(rowd)
#         if not post_id:
#             continue
#         if not str(post_id).startswith("fb_"):
#             post_id = f"fb_{post_id}"

#         post_url = rowd.get("postUrl") or rowd.get("url")

#         caption = rowd.get("text") or rowd.get("content") or rowd.get("message")
#         hashtags = None
#         if isinstance(caption, str):
#             tags = [w for w in caption.split() if isinstance(w, str) and w.startswith("#")]
#             hashtags = " ".join(tags) if tags else None

#         content_type = detect_content_type(rowd)

#             # Robust metrics extraction

#         # Likes, comments, shares
#         likes = first_count(rowd, [
#             "reactionsCount", "likes", "likeCount", "reaction.count", "summary.total_reactions"
#         ])
#         comments = first_count(rowd, [
#             "commentsCount", "commentCount", "comments", "comments.count",
#             "summary.total_comments", "commentSummary.total_count", "topLevelComments"
#         ])
#         shares = first_count(rowd, [
#             "sharesCount", "shareCount", "sharedCount", "shares", "share.count",
#             "summary.total_shares"
#         ])

#         # Views, video only, may require cookies to appear
#         views = extract_views_fb(rowd)

#         # Saved is not publicly available for Facebook posts
#         saved = None

#         # Followers seen in this payload, if any
#         followers_now = extract_followers_count(rowd)
#         # followers_now = extract_followers_fb(rowd)

#         # likes = first_count(rowd, [
#         #     "reactionsCount", "likes", "likeCount", "reaction.count", "summary.total_reactions"
#         # ])

#         # comments = first_count(rowd, [
#         #     "commentsCount", "commentCount", "comments", "comments.count", "summary.total_comments",
#         #     "topLevelComments", "commentSummary.total_count"
#         # ])

#         # shares = first_count(rowd, [
#         #     "sharesCount", "shareCount", "sharedCount", "shares", "share.count", "summary.total_shares"
#         # ])

#         # views = first_count(rowd, [
#         #     "videoViewCount", "views", "video.views", "playCount", "viewCount", "insights.views"
#         # ])

#         # saved = None  # Facebook rarely exposes this

#         # likes = rowd.get("reactionsCount") or rowd.get("likes") or rowd.get("likeCount")
#         # comments = rowd.get("commentsCount") or rowd.get("commentCount")
#         # shares = rowd.get("sharesCount") or rowd.get("shareCount")
#         # views = rowd.get("videoViewCount") or rowd.get("views") or rowd.get("video.views")
#         # saved = None  # rarely exposed for Facebook

#         # posted_at = extract_posted_at(rowd)
#         posted_at = extract_posted_at(rowd)
#         # Keep only the target year. Skip rows without a valid timestamp.
#         if not posted_at or posted_at.year != YEAR_FILTER:
#             continue
#         # followers_now = extract_followers_count(rowd)

#         hh = normalize_handle(handle)
#         if not hh:
#             continue

#         mapped.append(
#             {
#                 "handle": normalize_handle(handle),
#                 "post_id": str(post_id),
#                 "post_url": post_url,
#                 "content_type": content_type,
#                 "caption": caption,
#                 "hashtags": hashtags,
#                 "posted_at": posted_at,
#                 "likes": likes,
#                 "comments": comments,
#                 "shares": shares,
#                 "views": views,
#                 "saved": saved,
#                 "followers_at_post": followers_now,
#             }
#         )
        
#         # mapped.append({
#         #     "handle": hh,
#         #     "post_id": str(post_id),
#         #     "post_url": post_url,
#         #     "content_type": content_type,
#         #     "caption": caption,
#         #     "hashtags": hashtags,
#         #     "posted_at": posted_at,   # datetime or None
#         #     "likes": likes,
#         #     "comments": comments,
#         #     "shares": shares,
#         #     "views": views,
#         #     "saved": saved,
#         #     "followers_at_post": followers_now,
#         # })

#     df_posts = pd.DataFrame(mapped)
#     if df_posts.empty:
#         print("No mapped posts. Check apify_raw_preview_facebook.csv to inspect actor output.")
#         return

#     # Join country and sector from CSV
#     df_posts = df_posts.merge(
#         df_acc[["handle", "country", "sector"]],
#         on="handle", how="left"
#     )

#     # --- Enrich accounts.followers from post level follower snapshots ---
#     enrich = (
#         df_posts[["account_id", "followers_at_post"]]
#         .dropna()
#         .groupby("account_id", as_index=False)["followers_at_post"]
#         .max()
#         .rename(columns={"followers_at_post": "followers_observed"})
#     )

#     if not enrich.empty:
#         with engine.begin() as conn:
#             for _, rr in enrich.iterrows():
#                 conn.execute(
#                     text("""
#                         UPDATE accounts
#                         SET followers = GREATEST(
#                                 COALESCE(followers, 0),
#                                 :fobs
#                             ),
#                             scraped_at = NOW()
#                         WHERE account_id = :aid
#                           AND platform = 'facebook';
#                     """),
#                     {
#                         "aid": int(rr["account_id"]),
#                         "fobs": int(rr["followers_observed"]),
#                     },
#                 )


#     # # Enrich accounts.followers from any post-level follower values we found
#     # enrich = (
#     #     df_posts[["handle", "followers_at_post"]]
#     #     .dropna()
#     #     .groupby("handle", as_index=False)["followers_at_post"]
#     #     .max()
#     #     .rename(columns={"followers_at_post": "followers_observed"})
#     # )

#     # if not enrich.empty:
#     #     with engine.begin() as conn:
#     #         for _, rr in enrich.iterrows():
#     #             conn.execute(text("""
#     #                 UPDATE accounts
#     #                 SET followers = GREATEST(COALESCE(followers, 0), :fobs),
#     #                     scraped_at = NOW()
#     #                 WHERE platform = 'facebook' AND handle = :h;
#     #             """), {"h": rr["handle"], "fobs": int(rr["followers_observed"])})

#     # Pull followers from accounts as a fallback for each post
#     accounts_meta = pd.read_sql("""
#         SELECT handle, followers
#         FROM accounts
#         WHERE platform = 'facebook';
#     """, engine)
#     accounts_meta["handle"] = accounts_meta["handle"].str.strip().str.lower()

#     df_posts = df_posts.merge(accounts_meta, on="handle", how="left", suffixes=("", "_acct"))
#     df_posts["followers_at_post"] = df_posts["followers_at_post"].fillna(df_posts["followers"])


#     # Build handle -> account_id
#     handle_to_id = get_account_id_map(engine)
#     df_posts["account_id"] = df_posts["handle"].map(handle_to_id)

#     # Log handles not in DB
#     unmatched = df_posts[df_posts["account_id"].isna()][["handle"]].drop_duplicates()
#     if not unmatched.empty:
#         unmatched.to_csv("skipped_handles_facebook.csv", index=False)
#         print(f"Saved {len(unmatched)} unmatched handles to skipped_handles_facebook.csv")

#     # Keep only rows that have an account_id
#     before = len(df_posts)
#     df_posts = df_posts[df_posts["account_id"].notna()].copy()
#     after = len(df_posts)
#     if before - after > 0:
#         print(f"Skipped {before - after} posts due to missing account_id.")

#     df_posts["account_id"] = df_posts["account_id"].astype(int)

#     # Upsert
#     upsert_posts(engine, df_posts)
#     print(f"Ingested or updated {len(df_posts)} Facebook posts.")

# if __name__ == "__main__":
#     main()
