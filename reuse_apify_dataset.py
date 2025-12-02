import os
import sys
import pandas as pd
from dotenv import load_dotenv
from apify_client import ApifyClient
from sqlalchemy import text
from db import get_engine

"""
Usage:
  python reuse_apify_dataset.py instagram_accounts.csv <RUN_ID or DATASET_ID>

Examples:
  python reuse_apify_dataset.py instagram_accounts.csv IkCagh3WaQ33lVfoc
  python reuse_apify_dataset.py instagram_accounts.csv datasets/Lq6JnB4G27gpIIw7e
"""

# ---------------------------
# Helpers (same as ingest)
# ---------------------------

def normalize_handle(s):
    if not isinstance(s, str):
        return None
    s = s.strip()
    if s.startswith("@"):
        s = s[1:]
    return s.lower()

def parse_any_datetime(x):
    try:
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return None
        if isinstance(x, (int, float)) or (isinstance(x, str) and x.strip().replace(".", "", 1).isdigit()):
            t = int(float(x))
            unit = "ms" if t > 1_000_000_000_000 else "s"
            dt = pd.to_datetime(t, unit=unit, utc=True, errors="coerce")
            return None if pd.isna(dt) else dt.to_pydatetime()
        dt = pd.to_datetime(x, utc=True, errors="coerce")
        return None if pd.isna(dt) else dt.to_pydatetime()
    except Exception:
        return None

def extract_followers_count(row):
    candidates = [
        "owner.followedByCount",
        "owner.followed_by.count",
        "followersCount",
        "owner.followersCount",
        "owner.edge_followed_by.count",
        "graphql.shortcode_media.owner.edge_followed_by.count",
        "owner.profile.followers",
        "user.followed_by",
        "user.edge_followed_by.count",
    ]
    for key in candidates:
        if key in row and row.get(key) is not None:
            try:
                val = int(float(row.get(key)))
                return val if val >= 0 else None
            except Exception:
                continue
    return None

def _to_float(x):
    try:
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return None
        return float(x)
    except Exception:
        return None

def _nonempty_str(x):
    return isinstance(x, str) and x.strip() != ""

def detect_content_type(row):
    ptype = str(row.get("productType", "")).lower()
    itype = str(row.get("type", "")).lower()

    if bool(row.get("isVideo")) or bool(row.get("is_video")):
        return "video"

    if _nonempty_str(row.get("videoUrl")):
        return "video"
    if (_to_float(row.get("videoViewCount")) or 0) > 0:
        return "video"
    if (_to_float(row.get("videoPlayCount")) or 0) > 0:
        return "video"
    if (_to_float(row.get("videoDuration")) or 0) > 0:
        return "video"

    if ptype in {"igtv", "reel", "video"} or ("video" in itype) or ("reel" in itype):
        return "video"

    return "image"

def extract_posted_at(row):
    candidates = [
        "timestamp","takenAtTimestamp","taken_at_timestamp","takenAt","taken_at",
        "publishDate","publishedTime","publishedAt","date","createdAt","created_time",
        "graphql.shortcode_media.taken_at_timestamp","node.taken_at_timestamp","taken_at.timestamp",
    ]
    for key in candidates:
        if key in row and row.get(key) is not None:
            dt = parse_any_datetime(row.get(key))
            if dt:
                return dt
    for k, v in row.items():
        lk = k.lower()
        if any(tok in lk for tok in ["time","date","taken","created","publish"]):
            dt = parse_any_datetime(v)
            if dt:
                return dt
    return None

def upsert_accounts(engine, df_accounts):
    with engine.begin() as conn:
        for _, row in df_accounts.iterrows():
            conn.execute(text("""
                INSERT INTO accounts (handle, platform, country, sector, followers)
                VALUES (:handle, 'instagram', :country, :sector, :followers)
                ON CONFLICT (handle) DO UPDATE SET
                    country    = EXCLUDED.country,
                    sector     = EXCLUDED.sector,
                    followers  = COALESCE(EXCLUDED.followers, accounts.followers),
                    scraped_at = NOW();
            """), {
                "handle": row["handle"],
                "country": row["country"],
                "sector": row["sector"],
                "followers": int(row["followers"]) if pd.notna(row.get("followers")) else None,
            })

def get_account_id_map(engine):
    with engine.begin() as conn:
        rows = conn.execute(text("SELECT account_id, handle FROM accounts;")).mappings().all()
    return {normalize_handle(r["handle"]): r["account_id"] for r in rows}

def upsert_posts(engine, posts_df):
    with engine.begin() as conn:
        for _, r in posts_df.iterrows():
            conn.execute(text("""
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
            """), {
                "post_id": r["post_id"],
                "account_id": int(r["account_id"]),
                "platform": "instagram",
                "country": r.get("country"),
                "sector": r.get("sector"),
                "post_url": r.get("post_url"),
                "content_type": r.get("content_type"),
                "caption": r.get("caption"),
                "hashtags": r.get("hashtags"),
                "posted_at": r.get("posted_at"),
                "likes": int(r["likes"]) if pd.notna(r.get("likes")) else None,
                "comments": int(r["comments"]) if pd.notna(r.get("comments")) else None,
                "shares": int(r["shares"]) if pd.notna(r.get("shares")) else None,
                "views": int(r["views"]) if pd.notna(r.get("views")) else None,
                "saved": int(r["saved"]) if pd.notna(r.get("saved")) else None,
                "followers_at_post": int(r["followers_at_post"]) if pd.notna(r.get("followers_at_post")) else None,
            })

# ---------------------------
# Main
# ---------------------------

def main():
    if len(sys.argv) < 3:
        print("Usage: python reuse_apify_dataset.py instagram_accounts.csv <RUN_ID or DATASET_ID>")
        sys.exit(1)

    accounts_csv = sys.argv[1]
    run_or_dataset_id = sys.argv[2]

    load_dotenv()
    client = ApifyClient(os.getenv("APIFY_TOKEN"))

    # Seed/ensure accounts exist
    df_accounts = pd.read_csv(accounts_csv).dropna(subset=["handle","country","sector"])
    df_accounts["handle"] = df_accounts["handle"].apply(normalize_handle)

    engine = get_engine()
    with engine.begin() as conn:
        conn.execute(text("SELECT 1"))
    upsert_accounts(engine, df_accounts)

    # Resolve dataset ID
    if run_or_dataset_id.startswith("datasets/") or run_or_dataset_id.startswith("dataset/"):
        dataset_id = run_or_dataset_id.split("/", 1)[1]
    else:
        run = client.run(run_or_dataset_id).get()
        dataset_id = run["defaultDatasetId"]

    items = list(client.dataset(dataset_id).iterate_items())
    if not items:
        print("No items found in dataset. Check the RUN_ID / DATASET_ID.")
        return

    raw = pd.json_normalize(items)

    # Map fields
    mapped = []
    for _, row in raw.iterrows():
        handle = row.get("ownerUsername") or row.get("username") or row.get("owner.username")
        post_id = row.get("id") or row.get("shortCode") or row.get("shortcode")
        post_url = (
            row.get("url")
            or row.get("postUrl")
            or (f"https://www.instagram.com/p/{row.get('shortcode')}/" if row.get("shortcode") else None)
        )
        caption = row.get("caption") or row.get("edge_media_to_caption.edges[0].node.text")
        hashtags = None
        if isinstance(caption, str):
            tags = [w for w in caption.split() if isinstance(w, str) and w.startswith("#")]
            hashtags = " ".join(tags) if tags else None

        likes = row.get("likesCount") or row.get("edge_media_preview_like.count") or row.get("likeCount")
        comments = row.get("commentsCount") or row.get("edge_media_to_comment.count") or row.get("commentCount")
        saved = row.get("savedCount")
        content_type = detect_content_type(row)
        views = (
            row.get("videoViewCount")
            or row.get("videoPlayCount")
            or row.get("views")
        )

        posted_at = extract_posted_at(row)
        followers_now = extract_followers_count(row)

        if not handle or not post_id:
            continue

        mapped.append({
            "handle": normalize_handle(handle),
            "post_id": str(post_id),
            "post_url": post_url,
            "content_type": content_type,
            "caption": caption,
            "hashtags": hashtags,
            "posted_at": posted_at,
            "likes": likes,
            "comments": comments,
            "shares": None,
            "views": views,
            "saved": saved,
            "followers_at_post": followers_now,
        })

    df_posts = pd.DataFrame(mapped)
    if df_posts.empty:
        print("No mapped posts from dataset.")
        return

    # Attach country/sector from CSV
    df_posts["handle"] = df_posts["handle"].apply(normalize_handle)
    df_posts = df_posts.merge(df_accounts[["handle","country","sector"]], on="handle", how="left")

    # Enrich accounts.followers from post-level observations (max)
    enrich = (
        df_posts[["handle","followers_at_post"]]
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
                    WHERE platform='instagram' AND handle=:h;
                """), {"h": rr["handle"], "fobs": int(rr["followers_observed"])})

    # Rebuild handle → id and join accounts.followers as fallback
    handle_to_id = get_account_id_map(engine)
    accounts_meta = pd.read_sql("""
        SELECT handle, followers
        FROM accounts
        WHERE platform='instagram';
    """, engine)
    accounts_meta["handle"] = accounts_meta["handle"].str.strip().str.lower()
    df_posts = df_posts.merge(accounts_meta, on="handle", how="left", suffixes=("", "_acct"))

    # Followers fallback (numeric)
    df_posts["followers_at_post"] = pd.to_numeric(
        df_posts["followers_at_post"].fillna(df_posts["followers"]),
        errors="coerce"
    )

    # Map account_id, log unmatched
    df_posts["account_id"] = df_posts["handle"].map(handle_to_id)
    unmatched = df_posts[df_posts["account_id"].isna()][["handle"]].drop_duplicates()
    if not unmatched.empty:
        unmatched.to_csv("skipped_handles.csv", index=False)
        print(f"Saved {len(unmatched)} unmatched handles to skipped_handles.csv")

    before = len(df_posts)
    df_posts = df_posts[df_posts["account_id"].notna()].copy()
    after = len(df_posts)
    if before - after > 0:
        print(f"Skipped {before - after} posts due to missing account_id (handle mismatch).")

    df_posts["account_id"] = df_posts["account_id"].astype(int)

    # Upsert
    upsert_posts(engine, df_posts)
    print(f"Upserted {len(df_posts)} posts from dataset {dataset_id} with strict content-type detection.")

if __name__ == "__main__":
    main()





# # reuse_apify_dataset.py
# import os
# import sys
# import pandas as pd
# from dotenv import load_dotenv
# from apify_client import ApifyClient
# from sqlalchemy import text
# from db import get_engine
# from datetime import datetime

# # ---------------------------
# # Helpers (same as your ingest script)
# # ---------------------------

# def normalize_handle(s):
#     if not isinstance(s, str):
#         return None
#     s = s.strip()
#     if s.startswith('@'):
#         s = s[1:]
#     return s.lower()

# def parse_any_datetime(x):
#     try:
#         if x is None or (isinstance(x, float) and pd.isna(x)):
#             return None
#         if isinstance(x, (int, float)) or (isinstance(x, str) and x.strip().replace('.', '', 1).isdigit()):
#             t = int(float(x))
#             unit = 'ms' if t > 1_000_000_000_000 else 's'
#             dt = pd.to_datetime(t, unit=unit, utc=True, errors='coerce')
#             if pd.isna(dt): return None
#             return dt.to_pydatetime()
#         dt = pd.to_datetime(x, utc=True, errors='coerce')
#         if pd.isna(dt): return None
#         return dt.to_pydatetime()
#     except Exception:
#         return None
    

# def _to_float(x):
#     try:
#         if x is None or (isinstance(x, float) and pd.isna(x)):
#             return None
#         return float(x)
#     except Exception:
#         return None

# def _nonempty_str(x):
#     return isinstance(x, str) and x.strip() != ""


# # def _to_float(x):
# #     try:
# #         if x is None or (isinstance(x, float) and pd.isna(x)): return None
# #         return float(x)
# #     except Exception:
# #         return None

# def detect_content_type(row):
#     ptype = str(row.get("productType", "")).lower()
#     itype = str(row.get("type", "")).lower()

#     # 1) explicit boolean flags
#     if bool(row.get("isVideo")) or bool(row.get("is_video")):
#         return "video"

#     # 2) strong video evidence: non-empty URL or positive numeric metrics
#     url = row.get("videoUrl")
#     if isinstance(url, str) and url.strip():
#         return "video"

#     vvc = _to_float(row.get("videoViewCount"))
#     if vvc is not None and vvc > 0:
#         return "video"

#     vpc = _to_float(row.get("videoPlayCount"))
#     if vpc is not None and vpc > 0:
#         return "video"

#     dur = _to_float(row.get("videoDuration"))
#     if dur is not None and dur > 0:
#         return "video"

#     # 3) type/productType tags
#     if ptype in {"igtv", "reel", "video"}:
#         return "video"
#     if "video" in itype or "reel" in itype:
#         return "video"

#     # default
#     return "image"


# def extract_posted_at(row):
#     candidates = [
#         "timestamp","takenAtTimestamp","taken_at_timestamp","takenAt","taken_at",
#         "publishDate","publishedTime","publishedAt","date","createdAt","created_time",
#         "graphql.shortcode_media.taken_at_timestamp","node.taken_at_timestamp","taken_at.timestamp",
#     ]
#     for key in candidates:
#         if key in row and row.get(key) is not None:
#             dt = parse_any_datetime(row.get(key))
#             if dt: return dt
#     for k, v in row.items():
#         lk = k.lower()
#         if any(tok in lk for tok in ["time","date","taken","created","publish"]):
#             dt = parse_any_datetime(v)
#             if dt: return dt
#     return None

# def extract_followers_count(row):
#     candidates = [
#         "owner.followedByCount",
#         "owner.followed_by.count",
#         "followersCount",
#         "owner.followersCount",
#         "owner.edge_followed_by.count",
#         "graphql.shortcode_media.owner.edge_followed_by.count",
#         "owner.profile.followers",
#         "user.followed_by",
#         "user.edge_followed_by.count",
#     ]
#     for key in candidates:
#         if key in row and row.get(key) is not None:
#             try:
#                 val = int(float(row.get(key)))
#                 return val if val >= 0 else None
#             except Exception:
#                 continue
#     return None

# def get_account_id_map(engine):
#     with engine.begin() as conn:
#         rows = conn.execute(text("SELECT account_id, handle FROM accounts;")).mappings().all()
#     return {normalize_handle(r["handle"]): r["account_id"] for r in rows}

# def upsert_accounts(engine, df_accounts):
#     with engine.begin() as conn:
#         for _, row in df_accounts.iterrows():
#             conn.execute(text("""
#                 INSERT INTO accounts (handle, platform, country, sector, followers)
#                 VALUES (:handle, 'instagram', :country, :sector, :followers)
#                 ON CONFLICT (handle) DO UPDATE SET
#                     country    = EXCLUDED.country,
#                     sector     = EXCLUDED.sector,
#                     followers  = COALESCE(EXCLUDED.followers, accounts.followers),
#                     scraped_at = NOW();
#             """), {
#                 "handle": row["handle"],
#                 "country": row["country"],
#                 "sector": row["sector"],
#                 "followers": int(row["followers"]) if pd.notna(row.get("followers")) else None,
#             })

# def upsert_posts(engine, posts_df):
#     with engine.begin() as conn:
#         for _, r in posts_df.iterrows():
#             conn.execute(text("""
#                 INSERT INTO posts (
#                     post_id, account_id, platform, country, sector, post_url, content_type, caption,
#                     hashtags, posted_at, likes, comments, shares, views, saved, followers_at_post
#                 ) VALUES (
#                     :post_id, :account_id, :platform, :country, :sector, :post_url, :content_type, :caption,
#                     :hashtags, :posted_at, :likes, :comments, :shares, :views, :saved, :followers_at_post
#                 )
#                 ON CONFLICT (post_id) DO UPDATE SET
#                     likes = EXCLUDED.likes,
#                     comments = EXCLUDED.comments,
#                     shares = EXCLUDED.shares,
#                     views = EXCLUDED.views,
#                     saved = EXCLUDED.saved,
#                     caption = EXCLUDED.caption,
#                     hashtags = EXCLUDED.hashtags,
#                     posted_at = EXCLUDED.posted_at,
#                     content_type = EXCLUDED.content_type,
#                     scraped_at = NOW();
#             """), {
#                 "post_id": r["post_id"],
#                 "account_id": int(r["account_id"]),
#                 "platform": "instagram",
#                 "country": r.get("country"),
#                 "sector": r.get("sector"),
#                 "post_url": r.get("post_url"),
#                 "content_type": r.get("content_type"),
#                 "caption": r.get("caption"),
#                 "hashtags": r.get("hashtags"),
#                 "posted_at": r.get("posted_at"),
#                 "likes": int(r["likes"]) if pd.notna(r.get("likes")) else None,
#                 "comments": int(r["comments"]) if pd.notna(r.get("comments")) else None,
#                 "shares": int(r["shares"]) if pd.notna(r.get("shares")) else None,
#                 "views": int(r["views"]) if pd.notna(r.get("views")) else None,
#                 "saved": int(r["saved"]) if pd.notna(r.get("saved")) else None,
#                 "followers_at_post": int(r["followers_at_post"]) if pd.notna(r.get("followers_at_post")) else None,
#             })

# # ---------------------------
# # Main
# # ---------------------------

# def main():
#     """
#     Usage:
#       python reuse_apify_dataset.py instagram_accounts.csv <RUN_ID or DATASET_ID>

#     Examples:
#       python reuse_apify_dataset.py instagram_accounts.csv IkCagh3WaQ33lVfoc
#       python reuse_apify_dataset.py instagram_accounts.csv datasets/abcdEFGH1234
#     """
#     if len(sys.argv) < 3:
#         print("Usage: python reuse_apify_dataset.py instagram_accounts.csv <RUN_ID or DATASET_ID>")
#         sys.exit(1)

#     accounts_csv = sys.argv[1]
#     run_or_dataset_id = sys.argv[2]

#     load_dotenv()
#     client = ApifyClient(os.getenv("APIFY_TOKEN"))

#     # Seed accounts (for country/sector and to ensure accounts exist)
#     df_accounts = pd.read_csv(accounts_csv).dropna(subset=["handle","country","sector"])
#     df_accounts["handle"] = df_accounts["handle"].apply(normalize_handle)

#     # DB ready
#     engine = get_engine()
#     with engine.begin() as conn:
#         conn.execute(text("SELECT 1"))

#     # Ensure accounts exist in DB
#     upsert_accounts(engine, df_accounts)

#     # Figure out dataset ID
#     dataset_id = None
#     if run_or_dataset_id.startswith("datasets/") or run_or_dataset_id.startswith("dataset/"):
#         dataset_id = run_or_dataset_id.split("/", 1)[1]
#     else:
#         # assume it's a run ID → fetch its default dataset
#         run = client.run(run_or_dataset_id).get()
#         dataset_id = run["defaultDatasetId"]

#     # Pull items from that dataset (no new scraping/cost)
#     items = list(client.dataset(dataset_id).iterate_items())
#     if not items:
#         print("No items found in dataset. Check the RUN_ID / DATASET_ID.")
#         return

#     raw = pd.json_normalize(items)

#     # Map fields (same as ingest)
#     mapped = []
#     for _, row in raw.iterrows():
#         handle = row.get("ownerUsername") or row.get("username") or row.get("owner.username")
#         post_id = row.get("id") or row.get("shortCode") or row.get("shortcode")
#         post_url = (
#             row.get("url")
#             or row.get("postUrl")
#             or (f"https://www.instagram.com/p/{row.get('shortcode')}/" if row.get("shortcode") else None)
#         )
#         caption = row.get("caption") or row.get("edge_media_to_caption.edges[0].node.text")
#         hashtags = None
#         if isinstance(caption, str):
#             tags = [w for w in caption.split() if isinstance(w, str) and w.startswith("#")]
#             hashtags = " ".join(tags) if tags else None
#             content_type = detect_content_type(row)
#         # is_video = row.get("isVideo") or row.get("is_video")
#         # content_type = "video" if is_video else "image"
#         # likes = row.get("likesCount") or row.get("edge_media_preview_like.count") or row.get("likeCount")
#         # comments = row.get("commentsCount") or row.get("edge_media_to_comment.count") or row.get("commentCount")
#         # views = row.get("videoViewCount") or row.get("views")
#         # ----- smarter video detection -----
#         likes = row.get("likesCount") or row.get("edge_media_preview_like.count") or row.get("likeCount")
#         comments = row.get("commentsCount") or row.get("edge_media_to_comment.count") or row.get("commentCount")
#         saved = row.get("savedCount")

#         # ----- Smarter video detection -----
#         ptype = str(row.get("productType", "")).lower()
#         itype = str(row.get("type", "")).lower()

#         # 1) explicit boolean flags
#         if bool(row.get("isVideo")) or bool(row.get("is_video")):
#             content_type = "video"
#         else:
#             # 2) strong evidence: non-empty URL or positive numeric counts
#             has_video_url = _nonempty_str(row.get("videoUrl"))
#             has_views     = (_to_float(row.get("videoViewCount")) or 0) > 0
#             has_plays     = (_to_float(row.get("videoPlayCount")) or 0) > 0
#             has_duration  = (_to_float(row.get("videoDuration")) or 0) > 0

#             # 3) tags
#             tagged_video  = (ptype in {"igtv", "reel", "video"}) or ("video" in itype) or ("reel" in itype)

#             content_type = "video" if (has_video_url or has_views or has_plays or has_duration or tagged_video) else "image"

#         # Prefer explicit video views if present
#         views = (
#             row.get("videoViewCount")
#             or row.get("videoPlayCount")
#             or row.get("views")  # rare fallback
#         )
#         # ptype = str(row.get("productType", "")).lower()
#         # itype = str(row.get("type", "")).lower()

#         # # start with a False flag
#         # is_video = False

#         # # direct boolean flags
#         # if row.get("isVideo") or row.get("is_video"):
#         #     is_video = True

#         # # check for common video-related fields
#         # video_fields = ["videoUrl", "videoViewCount", "videoPlayCount", "videoDuration", "latestIgtvVideos"]
#         # for vf in video_fields:
#         #     if vf in row and pd.notna(row[vf]):
#         #         is_video = True
#         #         break

#         # # product/type tags
#         # if ptype in {"igtv", "reel", "video"} or any(k in itype for k in ["video", "reel"]):
#         #     is_video = True

#         # # content_type = "video" if is_video else "image"
#         # content_type = detect_content_type(row)

#         # # prefer explicit video view counts if available
#         # # views = (
#         # #     row.get("videoViewCount")
#         # #     or row.get("videoPlayCount")
#         # #     or row.get("views")
#         # # )
#         # views = (
#         #     row.get("videoViewCount")
#         #     or row.get("videoPlayCount")
#         #     or row.get("views")   # rare fallback
#         # )
#         # # saved = row.get("savedCount")
#         posted_at = extract_posted_at(row)
#         followers_now = extract_followers_count(row)

#         if not handle or not post_id:
#             continue

#         mapped.append({
#             "handle": normalize_handle(handle),
#             "post_id": str(post_id),
#             "post_url": post_url,
#             "content_type": content_type,
#             "caption": caption,
#             "hashtags": hashtags,
#             "posted_at": posted_at,
#             "likes": likes,
#             "comments": comments,
#             "shares": None,
#             "views": views,
#             "saved": saved,
#             "followers_at_post": followers_now,
#         })

#     df_posts = pd.DataFrame(mapped)
#     if df_posts.empty:
#         print("No mapped posts from dataset.")
#         return

#     # Normalize & add country/sector
#     df_posts["handle"] = df_posts["handle"].apply(normalize_handle)
#     df_posts = df_posts.merge(df_accounts[["handle","country","sector"]], on="handle", how="left")

#     # ---------- Step 3: followers enrichment & fallback ----------
#     # Enrich accounts.followers from posts (max observed per handle)
#     enrich = (
#         df_posts[["handle","followers_at_post"]]
#         .dropna()
#         .groupby("handle", as_index=False)["followers_at_post"]
#         .max()
#         .rename(columns={"followers_at_post": "followers_observed"})
#     )
#     if not enrich.empty:
#         with engine.begin() as conn:
#             for _, rr in enrich.iterrows():
#                 conn.execute(text("""
#                     UPDATE accounts
#                     SET followers = GREATEST(COALESCE(followers, 0), :fobs),
#                         scraped_at = NOW()
#                     WHERE platform='instagram' AND handle=:h;
#                 """), {"h": rr["handle"], "fobs": int(rr["followers_observed"])})

#     # Rebuild handle → id map after potential account updates
#     handle_to_id = get_account_id_map(engine)

#     # Fallback from accounts.followers
#     accounts_meta = pd.read_sql("""
#         SELECT handle, followers
#         FROM accounts
#         WHERE platform='instagram';
#     """, engine)
#     accounts_meta["handle"] = accounts_meta["handle"].str.strip().str.lower()
#     df_posts = df_posts.merge(accounts_meta, on="handle", how="left", suffixes=("", "_acct"))
#     df_posts["followers_at_post"] = df_posts["followers_at_post"].fillna(df_posts["followers"])
#     # ---------- end Step 3 ----------

#     # Map account_id and skip unmatched
#     df_posts["account_id"] = df_posts["handle"].map(handle_to_id)
#     unmatched = df_posts[df_posts["account_id"].isna()][["handle"]].drop_duplicates()
#     if not unmatched.empty:
#         unmatched.to_csv("skipped_handles.csv", index=False)
#         print(f"Saved {len(unmatched)} unmatched handles to skipped_handles.csv")

#     before = len(df_posts)
#     df_posts = df_posts[df_posts["account_id"].notna()].copy()
#     after = len(df_posts)
#     if before - after > 0:
#         print(f"Skipped {before - after} posts due to missing account_id (handle mismatch).")
#     df_posts["account_id"] = df_posts["account_id"].astype(int)

#     # Upsert to DB
#     upsert_posts(engine, df_posts)
#     print(f"Upserted {len(df_posts)} posts from dataset {dataset_id}.")

# if __name__ == "__main__":
#     main()



# # reuse_apify_dataset.py
# import os, sys, pandas as pd
# from dotenv import load_dotenv
# from apify_client import ApifyClient
# from sqlalchemy import text
# from db import get_engine
# from datetime import datetime

# def normalize_handle(s):
#     if not isinstance(s, str): return None
#     s = s.strip()
#     if s.startswith('@'): s = s[1:]
#     return s.lower()

# def parse_any_datetime(x):
#     try:
#         if x is None or (isinstance(x, float) and pd.isna(x)): return None
#         if isinstance(x, (int, float)) or (isinstance(x, str) and x.strip().replace('.', '', 1).isdigit()):
#             t = int(float(x))
#             unit = 'ms' if t > 1_000_000_000_000 else 's'
#             dt = pd.to_datetime(t, unit=unit, utc=True, errors='coerce')
#             return None if pd.isna(dt) else dt.to_pydatetime()
#         dt = pd.to_datetime(x, utc=True, errors='coerce')
#         return None if pd.isna(dt) else dt.to_pydatetime()
#     except Exception:
#         return None
    
# def extract_followers_count(row):
#     """
#     Try multiple likely keys for follower count coming from different Instagram actors.
#     Returns int or None.
#     """
#     candidates = [
#         "owner.followedByCount",
#         "owner.followed_by.count",
#         "followersCount",
#         "owner.followersCount",
#         "owner.edge_followed_by.count",
#         "graphql.shortcode_media.owner.edge_followed_by.count",
#         "owner.profile.followers",
#         "user.followed_by",           # some actors use this legacy key
#         "user.edge_followed_by.count"
#     ]
#     for key in candidates:
#         if key in row and row.get(key) is not None:
#             try:
#                 val = int(float(row.get(key)))
#                 return val if val >= 0 else None
#             except Exception:
#                 continue
#     return None


# def extract_posted_at(row):
#     for key in [
#         "timestamp","takenAtTimestamp","taken_at_timestamp","takenAt","taken_at",
#         "publishDate","publishedTime","publishedAt","date","createdAt","created_time",
#         "graphql.shortcode_media.taken_at_timestamp","node.taken_at_timestamp","taken_at.timestamp",
#     ]:
#         if key in row and row.get(key) is not None:
#             dt = parse_any_datetime(row.get(key))
#             if dt: return dt
#     for k,v in row.items():
#         lk = k.lower()
#         if any(tok in lk for tok in ["time","date","taken","created","publish"]):
#             dt = parse_any_datetime(v)
#             if dt: return dt
#     return None

# def upsert_posts(engine, posts_df):
#     from sqlalchemy import text
#     with engine.begin() as conn:
#         for _, r in posts_df.iterrows():
#             conn.execute(text("""
#                 INSERT INTO posts (
#                     post_id, account_id, platform, country, sector, post_url, content_type, caption,
#                     hashtags, posted_at, likes, comments, shares, views, saved, followers_at_post
#                 ) VALUES (
#                     :post_id, :account_id, :platform, :country, :sector, :post_url, :content_type, :caption,
#                     :hashtags, :posted_at, :likes, :comments, :shares, :views, :saved, :followers_at_post
#                 )
#                 ON CONFLICT (post_id) DO UPDATE SET
#                     likes = EXCLUDED.likes,
#                     comments = EXCLUDED.comments,
#                     shares = EXCLUDED.shares,
#                     views = EXCLUDED.views,
#                     saved = EXCLUDED.saved,
#                     caption = EXCLUDED.caption,
#                     hashtags = EXCLUDED.hashtags,
#                     posted_at = EXCLUDED.posted_at,
#                     scraped_at = NOW();
#             """), {
#                 "post_id": r["post_id"],
#                 "account_id": int(r["account_id"]),
#                 "platform": "instagram",
#                 "country": r.get("country"),
#                 "sector": r.get("sector"),
#                 "post_url": r.get("post_url"),
#                 "content_type": r.get("content_type"),
#                 "caption": r.get("caption"),
#                 "hashtags": r.get("hashtags"),
#                 "posted_at": r.get("posted_at"),
#                 "likes": int(r["likes"]) if pd.notna(r.get("likes")) else None,
#                 "comments": int(r["comments"]) if pd.notna(r.get("comments")) else None,
#                 "shares": int(r["shares"]) if pd.notna(r.get("shares")) else None,
#                 "views": int(r["views"]) if pd.notna(r.get("views")) else None,
#                 "saved": int(r["saved"]) if pd.notna(r.get("saved")) else None,
#                 "followers_at_post": int(r["followers_at_post"]) if pd.notna(r.get("followers_at_post")) else None,
#             })

# def main():
#     # Usage: python reuse_apify_dataset.py instagram_accounts.csv IkCagh3WaQ33lVfoc
#     if len(sys.argv) < 3:
#         print("Usage: python reuse_apify_dataset.py instagram_accounts.csv <RUN_ID>")
#         sys.exit(1)
#     accounts_csv, run_id = sys.argv[1], sys.argv[2]

#     load_dotenv()
#     client = ApifyClient(os.getenv("APIFY_TOKEN"))

#     # Load seed accounts (for country/sector and account_id mapping)
#     df_accounts = pd.read_csv(accounts_csv).dropna(subset=["handle","country","sector"])
#     df_accounts["handle"] = df_accounts["handle"].apply(normalize_handle)

#     # DB engine
#     engine = get_engine()
#     from sqlalchemy import text as sqltext
#     with engine.begin() as conn:
#         conn.execute(sqltext("SELECT 1"))

#     # Build handle -> account_id map
#     with engine.begin() as conn:
#         rows = conn.execute(sqltext("SELECT account_id, handle FROM accounts;")).mappings().all()
#     handle_to_id = {normalize_handle(r["handle"]): r["account_id"] for r in rows}

#     # Get dataset from existing run (free)
#     run = client.run(run_id).get()
#     dataset_id = run["defaultDatasetId"]
#     items = list(client.dataset(dataset_id).iterate_items())
#     raw = pd.json_normalize(items)

#     mapped = []
#     for _, row in raw.iterrows():
#         handle = row.get("ownerUsername") or row.get("username") or row.get("owner.username")
#         post_id = row.get("id") or row.get("shortCode") or row.get("shortcode")
#         post_url = row.get("url") or row.get("postUrl") or (f"https://www.instagram.com/p/{row.get('shortcode')}/" if row.get("shortcode") else None)
#         caption = row.get("caption") or row.get("edge_media_to_caption.edges[0].node.text")
#         hashtags = None
#         if isinstance(caption, str):
#             tags = [w for w in caption.split() if isinstance(w, str) and w.startswith("#")]
#             hashtags = " ".join(tags) if tags else None
#         is_video = row.get("isVideo") or row.get("is_video")
#         content_type = "video" if is_video else "image"
#         likes = row.get("likesCount") or row.get("edge_media_preview_like.count") or row.get("likeCount")
#         comments = row.get("commentsCount") or row.get("edge_media_to_comment.count") or row.get("commentCount")
#         views = row.get("videoViewCount") or row.get("views")
#         saved = row.get("savedCount")
#         posted_at = extract_posted_at(row)
#         followers_now = extract_followers_count(row)
#         # followers = row.get("owner.followedByCount") or row.get("owner.followed_by.count") or row.get("followersCount")

#         if not handle or not post_id:
#             continue

#         mapped.append({
#             "handle": normalize_handle(handle),
#             "post_id": str(post_id),
#             "post_url": post_url,
#             "content_type": content_type,
#             "caption": caption,
#             "hashtags": hashtags,
#             "posted_at": posted_at,
#             "likes": likes,
#             "comments": comments,
#             "shares": None,
#             "views": views,
#             "saved": saved,
#             "followers_at_post": followers_now,
#             # "followers_at_post": followers,
#         })

#     df_posts = pd.DataFrame(mapped)
#     if df_posts.empty:
#         print("No mapped posts from dataset.")
#         return

#     # Join country/sector + account_id
#     df_posts = df_posts.merge(df_accounts[["handle","country","sector"]], on="handle", how="left")
#     # --- Enrich accounts.followers from post-level data if available ---
#     # For any handle where we observed a follower count in posts, update accounts table (use max seen).
#     enrich = (
#         df_posts[["handle", "followers_at_post"]]
#         .dropna()
#         .groupby("handle", as_index=False)["followers_at_post"]
#         .max()
#         .rename(columns={"followers_at_post": "followers_observed"})
#     )

#     if not enrich.empty:
#         # write these into accounts.followers where it's NULL or smaller
#         with engine.begin() as conn:
#             for _, rr in enrich.iterrows():
#                 conn.execute(text("""
#                     UPDATE accounts
#                     SET followers = GREATEST(COALESCE(followers, 0), :fobs),
#                         scraped_at = NOW()
#                     WHERE platform='instagram' AND handle=:h;
#                 """), {"h": rr["handle"], "fobs": int(rr["followers_observed"])})

#     # Rebuild the handle -> account_id and pull accounts.followers for fallback
#     handle_to_id = get_account_id_map(engine)

#     # Pull followers from accounts for fallback join
#     accounts_meta = pd.read_sql("""
#         SELECT handle, followers
#         FROM accounts
#         WHERE platform='instagram';
#     """, engine)
#     accounts_meta["handle"] = accounts_meta["handle"].str.strip().str.lower()
#     df_posts = df_posts.merge(accounts_meta, on="handle", how="left", suffixes=("", "_acct"))

#     # Fallback: if followers_at_post is missing, use accounts.followers
#     df_posts["followers_at_post"] = df_posts["followers_at_post"].fillna(df_posts["followers"])

#     df_posts["account_id"] = df_posts["handle"].map(handle_to_id)

#     # Skip unmatched & upsert
#     before = len(df_posts)
#     df_posts = df_posts[df_posts["account_id"].notna()].copy()
#     print(f"Skipped {before - len(df_posts)} posts due to missing account_id.")
#     df_posts["account_id"] = df_posts["account_id"].astype(int)

#     upsert_posts(engine, df_posts)
#     print(f"Upserted {len(df_posts)} posts from dataset {dataset_id} (run {run_id}).")

# if __name__ == "__main__":
#     main()
