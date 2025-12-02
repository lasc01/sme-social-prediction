# make_raw_preview_from_dataset.py
import os
from dotenv import load_dotenv
from apify_client import ApifyClient
import pandas as pd

load_dotenv()
client = ApifyClient(os.getenv("APIFY_TOKEN"))

# use your last successful run ID or dataset ID
RUN_ID = "IkCagh3WaQ33lVfoc"   # <--- change if needed

run = client.run(RUN_ID).get()
dataset_id = run["defaultDatasetId"]

items = list(client.dataset(dataset_id).iterate_items())
print(f"Loaded {len(items)} items from dataset {dataset_id}")

raw = pd.json_normalize(items)
raw.head(50).to_csv("apify_raw_preview.csv", index=False)
print("✅ Saved apify_raw_preview.csv in current folder")
print("Columns:", list(raw.columns)[:30])
