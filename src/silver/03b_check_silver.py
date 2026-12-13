"""Contrôle du silver : réconciliation, taux de rejet, quarantaine, rejouabilité."""
import duckdb
from deltalake import DeltaTable

from config import S3, uri

con = duckdb.connect()
for name, layer in [("silver_log", "meta"), ("quality_log", "meta"), ("quarantine", "silver"),
                    ("orders", "silver"), ("order_items", "silver"), ("order_payments", "silver"),
                    ("order_reviews", "silver"), ("customers", "silver")]:
    con.register(name, DeltaTable(uri(layer, name), storage_options=S3).to_pyarrow_dataset())

print("=== Réconciliation par table : lues = silver + quarantaine + doublons ===")
print(con.sql("""
    SELECT table_name, sum(rows_in) AS lues, sum(rows_ok) AS silver,
           sum(rows_quarantined) AS quarantaine, sum(rows_deduped) AS doublons,
           sum(rows_in) - sum(rows_ok) - sum(rows_quarantined) - sum(rows_deduped) AS ecart,
           round(100.0 * sum(rows_quarantined) / sum(rows_in), 3) AS taux_rejet_pct
    FROM silver_log WHERE batch_id <> 'reference' GROUP BY table_name ORDER BY table_name
""").df().to_string(index=False))

print("\n=== Violations par règle (une ligne peut violer plusieurs règles) ===")
print(con.sql("""
    SELECT table_name, rule_id, rule_desc, sum(rows_violating) AS violations
    FROM quality_log GROUP BY ALL HAVING sum(rows_violating) > 0 ORDER BY table_name, rule_id
""").df().to_string(index=False))

print("\n=== Quarantaine par règle ===")
print(con.sql("SELECT table_name, rule_id, count(*) AS lignes FROM quarantine GROUP BY ALL ORDER BY 1, 2")
      .df().to_string(index=False))

print("\n=== Lignes silver actuelles ===")
for t in ["customers", "orders", "order_items", "order_payments", "order_reviews"]:
    print(f"{t:<16}", con.sql(f"SELECT count(*) FROM {t}").fetchall()[0][0])

print("\n=== Aperçu orders silver (colonnes dérivées) ===")
print(con.sql("""SELECT order_id, purchase_ts, delivery_days, delay_days, is_late, sales_channel
                 FROM orders WHERE delivered_customer_ts IS NOT NULL LIMIT 5""").df().to_string(index=False))