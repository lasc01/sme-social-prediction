import pandas as pd
from sqlalchemy import text
from dotenv import load_dotenv

from db import get_engine
from ingest_apify_facebook import normalize_handle


def safe_int(x):
    """Coerce to non-negative int or None."""
    try:
        if x is None or (isinstance(x, float) and pd.isna(x)):
            return None
        v = int(float(str(x).replace(",", "").strip()))
        return v if v >= 0 else None
    except Exception:
        return None


def main():
    load_dotenv()

    csv_path = "facebook_accounts.csv"  # adjust if the file has a different name

    df = pd.read_csv(csv_path)
    print("Raw CSV columns:", df.columns.tolist())
    print("First few rows from CSV:")
    print(df.head(10))

    # Try to find a followers column, even if the name is a bit different
    follower_col = None
    for cand in ["followers", "Followers", "followers_count", "Fans", "fans"]:
        if cand in df.columns:
            follower_col = cand
            break

    if follower_col is None:
        print("❌ Could not find any column that looks like followers. "
              "Please ensure you have a column named 'followers' (or something similar).")
        return

    print(f"Using '{follower_col}' as followers column.")

    # Normalize handles and clean followers
    df["handle_norm"] = df["handle"].apply(normalize_handle)
    df["followers_clean"] = df[follower_col].apply(safe_int)

    print("\nSample after normalization and cleaning:")
    print(df[["handle", "handle_norm", follower_col, "followers_clean"]].head(10))

    # Keep only rows with a normalized handle and a valid followers count
    mask = df["handle_norm"].notna() & df["followers_clean"].notna()
    df_use = df.loc[mask, ["handle_norm", "followers_clean"]].drop_duplicates()

    print(f"\nRows with usable handle + followers: {len(df_use)}")

    if df_use.empty:
        print("❌ No usable rows to update. Check that followers values are numeric and not empty.")
        return

    engine = get_engine()

    updated = 0
    not_found = []

    with engine.begin() as conn:
        for _, r in df_use.iterrows():
            handle_norm = r["handle_norm"]
            followers = r["followers_clean"]

            res = conn.execute(
                text("""
                    UPDATE accounts
                    SET followers = :followers,
                        scraped_at = NOW()
                    WHERE platform = 'facebook'
                      AND handle   = :handle;
                """),
                {
                    "handle": handle_norm,
                    "followers": followers,
                },
            )
            if res.rowcount > 0:
                updated += res.rowcount
            else:
                not_found.append(handle_norm)

    print(f"\n✅ Updated followers for {updated} Facebook accounts from CSV.")

    if not_found:
        print("\nThese normalized handles were NOT found in accounts (platform = 'facebook'):")
        # show up to 30
        print(not_found[:30])
        print(f"... total not found: {len(not_found)}")


if __name__ == "__main__":
    main()
