"""Save a full copy of every Supabase table to backups/<timestamp>/<table>.parquet.

Run before any bulk change to the database:

    python backup_db.py

Needs pyarrow, which the pipeline itself does not use. Install "pyarrow<17":
newer releases require NumPy 2, and requirements.txt pins NumPy 1.24.
Restore a table with pd.read_parquet(...) and an upsert on its key.
"""
import os
import sys
from datetime import datetime

import pandas as pd
from dotenv import load_dotenv
from supabase import create_client, Client

load_dotenv()

supabase: Client = create_client(os.getenv("SUPABASE_URL"), os.getenv("SUPABASE_KEY"))

# Table -> column to order by, so pages stay stable while reading
TABLES = {
    "web3career": "job_id",
    "cryptojobscom": "job_id",
    "jobs_clean": "my_id",
    "job_descriptions": "job_id",
}

PAGE_SIZE = 500


def fetch_table(table: str, order_by: str) -> pd.DataFrame:
    # Advance by the rows actually returned: range() is end-exclusive on the
    # pinned postgrest and end-inclusive on newer ones.
    rows = []
    while True:
        data = (
            supabase.table(table)
            .select("*")
            .order(order_by)
            .range(len(rows), len(rows) + PAGE_SIZE - 1)
            .execute()
            .data
        )
        if not data:
            break
        rows.extend(data)
    return pd.DataFrame(rows)


def main():
    out_dir = os.path.join("backups", datetime.now().strftime("%Y-%m-%d_%H%M%S"))
    os.makedirs(out_dir)

    ok = True
    for table, order_by in TABLES.items():
        expected = supabase.table(table).select(order_by, count="exact").limit(1).execute().count
        df = fetch_table(table, order_by)
        path = os.path.join(out_dir, f"{table}.parquet")
        df.to_parquet(path, index=False)

        # Read back to confirm the file holds every row
        saved = len(pd.read_parquet(path))
        status = "ok" if saved == expected else "MISMATCH"
        ok = ok and saved == expected
        print(f"{table}: {saved} rows saved, {expected} in database [{status}] "
              f"({os.path.getsize(path) / 1e6:.1f} MB)")

    print(f"Backup written to {out_dir}")
    if not ok:
        print("Row counts do not match - do not rely on this backup")
        sys.exit(1)


if __name__ == "__main__":
    main()
