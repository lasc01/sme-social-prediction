# Ireland–Nigeria SME Social Media ML Project (Instagram-first)

## Quick start
1. Create and activate a Python 3.10+ virtual environment.
2. `pip install -r requirements.txt`
3. Copy `.env.example` to `.env` and fill in your credentials (APIFY_TOKEN and DB).
4. Create the database and tables:
   - Start PostgreSQL locally.
   - `psql -U postgres -h localhost -p 5432 -c "CREATE DATABASE sme_social;"`
   - `psql -U postgres -h localhost -d sme_social -f schema.sql`
5. Edit `instagram_accounts.csv` with real SME handles for **Ireland** and **Nigeria**.
6. Run the Instagram ingest:
   - `python ingest_apify_instagram.py instagram_accounts.csv`
7. Open Jupyter and run `eda_and_ml_instagram.ipynb` to explore and model.
8. Run step 5, 6, and 7 again for tiktok and facebook

## Notes
- Replace `ACTOR_ID` in `ingest_apify_instagram.py` if your Apify account uses a different Instagram actor.
- This pipeline uses only publicly available business account data and avoids personal identifiers.
- After Instagram is stable, replicate the pattern for TikTok, Facebook, and X.
