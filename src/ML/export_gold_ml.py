"""Exporte la table Gold ML du lakehouse vers data/raws/ pour DVC (une version Delta précise).

    python src/export_gold_ml.py                 # dernière version
    python src/export_gold_ml.py --version 3     # version précise (time travel)

Écrit :
    data/raws/olist_ml.parquet          la table plate (une ligne par commande livrée)
    data/raws/zip_coords.parquet        zip_prefix -> lat, lng (dim_geolocation) : l'API recalcule la distance avec
    data/raws/gold_ml_manifest.json     version Delta, versions silver, effectifs et délai moyen par mois
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable

from config import S3, uri
from feature_table import GOLD_ML_TABLE

ROOT = Path(__file__).resolve().parents[1]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", type=int, default=None)
    ap.add_argument("--out", default=str(ROOT / "data" / "raws"))
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    dt = DeltaTable(uri("gold", GOLD_ML_TABLE), storage_options=S3, version=args.version)
    df = dt.to_pyarrow_table().to_pandas()
    for col in ("purchase_ts", "estimated_delivery_ts"):          # UTC avec fuseau -> UTC sans fuseau
        df[col] = pd.to_datetime(df[col], utc=True).dt.tz_localize(None)
    df = df.sort_values(["purchase_ts", "order_id"]).reset_index(drop=True)
    df.to_parquet(out / "olist_ml.parquet", index=False)

    geo = DeltaTable(uri("silver", "dim_geolocation"), storage_options=S3).to_pyarrow_table().to_pandas()
    geo[["zip_prefix", "lat", "lng"]].dropna().to_parquet(out / "zip_coords.parquet", index=False)

    silver = {t: DeltaTable(uri("silver", t), storage_options=S3).version()
              for t in ["orders", "customers", "order_items", "dim_products", "dim_sellers", "dim_geolocation"]}
    by_month = df.groupby("mois")["delivery_days"].agg(n="size", mean="mean", median="median").round(2)
    manifest = {
        "gold_table": GOLD_ML_TABLE, "delta_version": dt.version(), "silver_versions": silver,
        "exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "rows": int(len(df)), "target": "delivery_days",
        "delivery_days_mean": round(float(df["delivery_days"].mean()), 3),
        "by_month": {m: {"n": int(r.n), "mean": float(r["mean"]), "median": float(r["median"])}
                     for m, r in by_month.iterrows()},
    }
    (out / "gold_ml_manifest.json").write_text(json.dumps(manifest, indent=2))
    print(f"✅ {len(df)} lignes exportées (Delta v{dt.version()}) -> {out}")
    print(f"   délai moyen {manifest['delivery_days_mean']} j | {len(by_month)} mois | "
          f"{len(geo)} préfixes de code postal")


if __name__ == "__main__":
    main()
