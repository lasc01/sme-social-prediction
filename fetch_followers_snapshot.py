# fetch_followers_snapshot.py
import os, sys, math, time, pandas as pd
from dotenv import load_dotenv
from apify_client import ApifyClient
from apify_client.errors import ApifyApiError
from sqlalchemy import text
from db import get_engine

def normalize_handle(s):
    if not isinstance(s, str): return None
    s = s.strip()
    if s.startswith('@'): s = s[1:]
    return s.lower()

def main():
    if len(sys.argv) < 2:
        print("Usage: python fetch_followers_snapshot.py instagram_accounts.csv")
        sys.exit(1)

    load_dotenv()
    client = ApifyClient(os.getenv("APIFY_TOKEN"))
    ACTOR_ID = os.getenv("APIFY_INSTAGRAM_PROFILE_ACTOR_ID", "apify/instagram-profile-scraper")

    csv_path = sys.argv[1]
    df = pd.read_csv(csv_path).dropna(subset=["handle"])
    df["handle"] = df["handle"].apply(normalize_handle)

    # Only fetch for accounts with NULL followers in DB
    engine = get_engine()
    q = """
      SELECT handle FROM accounts
      WHERE platform='instagram' AND (followers IS NULL OR followers <= 0)
    """
    missing = pd.read_sql(q, engine)["handle"].str.lower().tolist()
    to_fetch = df[df["handle"].isin(set(missing))]["handle"].unique().tolist()
    if not to_fetch:
        print("All accounts already have a followers snapshot. Nothing to do.")
        return

    BATCH=12; PAUSE=2
    print(f"{len(to_fetch)} accounts to fetch…")

    for i in range(0, len(to_fetch), BATCH):
        batch = to_fetch[i:i+BATCH]
        actor_input = {"usernames": batch}  # this actor expects usernames
        try:
            run = client.actor(ACTOR_ID).call(run_input=actor_input)
            ds = client.dataset(run["defaultDatasetId"])
            items = list(ds.iterate_items())
        except ApifyApiError as e:
            print("Apify error:", e)
            # save skipped batch to retry later
            pd.DataFrame({"handle": batch}).to_csv("pending_followers_batches.csv", mode="a",
                                                   header=not os.path.exists("pending_followers_batches.csv"),
                                                   index=False)
            continue

        # Map and update DB
        rows = []
        for it in items:
            h = normalize_handle(it.get("username") or it.get("userName"))
            followers = it.get("followersCount") or it.get("edge_followed_by", {}).get("count")
            if h and followers is not None:
                rows.append((h, int(followers)))

        if rows:
            with engine.begin() as conn:
                for h, f in rows:
                    conn.execute(text("""
                       UPDATE accounts
                       SET followers = GREATEST(COALESCE(followers, 0), :f), scraped_at=NOW()
                       WHERE platform='instagram' AND handle=:h;
                    """), {"h": h, "f": f})

        print(f"Batch {i//BATCH+1}: updated {len(rows)} followers")
        time.sleep(PAUSE)

    print("Done. Followers snapshots updated.")

if __name__ == "__main__":
    main()
