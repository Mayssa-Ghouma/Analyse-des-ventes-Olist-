
"""Étape 2 : ingestion bronze (Delta partitionné par lot) + journal d'ingestion.

- Valeurs brutes (string), noms de colonnes normalisés, vides -> NULL.
- Colonnes techniques : _source_file, _ingested_at, _batch_id.
- schema_mode="merge" : accepte les nouvelles colonnes (ex. sales_channel).
- Idempotent : un lot déjà présent dans meta/ingestion_log est ignoré.
"""
import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from config import S3, uri

BATCHES = Path("data/batches")
REFERENCE = Path("data/reference")

BATCH_TABLES = ["orders", "customers", "order_items", "order_payments", "order_reviews"]
REF_FILES = {
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "product_category_name_translation": "product_category_name_translation.csv",
}

LOG_URI = uri("meta", "ingestion_log")
LOG_SCHEMA = pa.schema([
    ("layer", pa.string()), ("table_name", pa.string()), ("batch_id", pa.string()),
    ("source_file", pa.string()), ("rows_read", pa.int64()),
    ("delta_version", pa.int64()), ("ingested_at", pa.timestamp("us", tz="UTC")),
])


def norm(col: str) -> str:
    """Nom de colonne normalisé : minuscules, sans espaces, faute 'lenght' corrigée."""
    c = re.sub(r"[^a-z0-9]+", "_", col.strip().lower()).strip("_")
    return c.replace("lenght", "length")


def to_arrow(df: pd.DataFrame, source_file: str, batch_id: str, ts: datetime) -> pa.Table:
    df = df.copy()
    df.columns = [norm(c) for c in df.columns]
    df = df.where(df != "", None)                     # vide -> NULL
    df["_source_file"] = source_file
    df["_batch_id"] = batch_id
    fields = [pa.field(c, pa.string()) for c in df.columns]   # tout en string, même
    tbl = pa.Table.from_pandas(df, schema=pa.schema(fields),  # si une colonne est
                               preserve_index=False)          # entièrement vide
    ts_type = pa.timestamp("us", tz="UTC")
    return tbl.append_column(pa.field("_ingested_at", ts_type),
                             pa.array([ts] * tbl.num_rows, type=ts_type))


def load_done() -> set:
    if not DeltaTable.is_deltatable(LOG_URI, storage_options=S3):
        return set()
    log = DeltaTable(LOG_URI, storage_options=S3).to_pyarrow_table().to_pylist()
    return {(r["table_name"], r["batch_id"]) for r in log}


def log_ingestion(table, batch_id, source_file, rows, version, ts):
    row = pa.table({"layer": ["bronze"], "table_name": [table], "batch_id": [batch_id],
                    "source_file": [source_file], "rows_read": [rows],
                    "delta_version": [version], "ingested_at": [ts]},
                   schema=LOG_SCHEMA)
    write_deltalake(LOG_URI, row, mode="append", storage_options=S3)


done = load_done()
n_ingested = n_skipped = 0

# --- Tables transactionnelles : un lot = un fichier mensuel
for table in BATCH_TABLES:
    target = uri("bronze", table)
    for f in sorted((BATCHES / table).glob("*.csv")):
        batch_id = f.stem.rsplit("_", 1)[-1]          # orders_2017-01 -> 2017-01
        if (table, batch_id) in done:
            n_skipped += 1
            continue
        df = pd.read_csv(f, dtype=str, keep_default_na=False)
        ts = datetime.now(timezone.utc)
        write_deltalake(target, to_arrow(df, f.name, batch_id, ts),
                        mode="append", partition_by=["_batch_id"],
                        schema_mode="merge", storage_options=S3)
        version = DeltaTable(target, storage_options=S3).version()
        log_ingestion(table, batch_id, f.name, len(df), version, ts)
        n_ingested += 1
        print(f"bronze.{table:<15} {batch_id}  {len(df):>7} lignes  -> v{version}")

# --- Tables de référence : un seul chargement, sans partition
for table, fname in REF_FILES.items():
    if (table, "reference") in done:
        n_skipped += 1
        continue
    df = pd.read_csv(REFERENCE / fname, dtype=str, keep_default_na=False)
    ts = datetime.now(timezone.utc)
    target = uri("bronze", table)
    write_deltalake(target, to_arrow(df, fname, "reference", ts),
                    mode="overwrite", schema_mode="overwrite", storage_options=S3)
    version = DeltaTable(target, storage_options=S3).version()
    log_ingestion(table, "reference", fname, len(df), version, ts)
    n_ingested += 1
    print(f"bronze.{table:<15} reference  {len(df):>7} lignes  -> v{version}")

print(f"\nLots ingérés : {n_ingested} | ignorés (déjà vus) : {n_skipped}")

