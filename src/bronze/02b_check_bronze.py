"""Contrôle du bronze : volumes, schéma, évolution de schéma, historique."""
import duckdb
import pandas as pd
from deltalake import DeltaTable

from config import S3, uri

con = duckdb.connect()
vol = pd.read_csv("docs/volumes_lots.csv")

print("=== Volumes : bronze vs étape 1 ===")
for table in ["orders", "customers", "order_items", "order_payments", "order_reviews"]:
    dt = DeltaTable(uri("bronze", table), storage_options=S3)
    con.register("t", dt.to_pyarrow_dataset())
    n_bronze = con.sql("SELECT count(*) FROM t").fetchall()[0][0]
    n_src = int(vol.loc[vol["table"] == table, "rows"].sum())
    print(f"{table:<16} bronze={n_bronze:>7}  source={n_src:>7}  "
          f"{'OK' if n_bronze == n_src else 'ECART'}")

print("\n=== Evolution de schéma : sales_channel dans bronze.orders ===")
dt = DeltaTable(uri("bronze", "orders"), storage_options=S3)
con.register("o", dt.to_pyarrow_dataset())
print(con.sql("""
    SELECT _batch_id,
           count(*) AS lignes,
           count(sales_channel) AS avec_canal,
           count(*) - count(sales_channel) AS canal_null
    FROM o GROUP BY _batch_id ORDER BY _batch_id
""").df().to_string(index=False))

print("\n=== Historique de bronze.orders (extrait) ===")
for h in dt.history()[:5]:
    print(h.get("version"), h.get("operation"), h.get("operationParameters", {}).get("mode"))

print("\nFichiers de la table :", len(dt.file_uris()))
print("Schéma :", [f.name for f in dt.schema().fields])

