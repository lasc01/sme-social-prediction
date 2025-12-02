import os
from sqlalchemy import create_engine

def get_engine():
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        host = os.getenv("PGHOST", "localhost")
        port = os.getenv("PGPORT", "5432")
        db = os.getenv("PGDATABASE", "sme_social")
        user = os.getenv("PGUSER", "postgres")
        pwd = os.getenv("PGPASSWORD", "postgres")
        db_url = f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}"
    return create_engine(db_url, future=True)