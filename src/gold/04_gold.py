"""Étape 4 : gold = agrégats métier partitionnés par mois d'achat, recalculés partition par partition."""
from datetime import datetime, timezone

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from config import S3, uri

con = duckdb.connect()
con.sql("SET TimeZone='UTC'")  # les mois sont calculés en UTC, comme les lots
TS = pa.timestamp("us", tz="UTC")

GLOG = uri("meta", "gold_log")
GLOG_SCHEMA = pa.schema([
    ("gold_table", pa.string()), ("mois", pa.string()), ("checksum", pa.string()),
    ("n_rows", pa.int64()), ("silver_versions", pa.string()),
    ("gold_version", pa.int64()), ("computed_at", TS)])


def exists(u):
    return DeltaTable.is_deltatable(u, storage_options=S3)


def arrow(sql):
    r = con.sql(sql)
    return r.to_arrow_table() if hasattr(r, "to_arrow_table") else r.fetch_arrow_table()


# ---------- entrées : tables silver ----------
SILVER = ["orders", "customers", "order_items", "order_payments", "order_reviews", "dim_products"]
versions = []
for t in SILVER:
    dt = DeltaTable(uri("silver", t), storage_options=S3)
    con.register(f"s_{t}", dt.to_pyarrow_table())
    versions.append(f"{t}=v{dt.version()}")
SILVER_VERSIONS = ";".join(versions)

# commandes enrichies : mois d'achat + client
con.sql("""
    CREATE OR REPLACE TEMP VIEW v_orders AS
    SELECT o.*, strftime(o.purchase_ts, '%Y-%m') AS mois,
           c.customer_unique_id, c.state AS customer_state
    FROM s_orders o LEFT JOIN s_customers c ON o.customer_id = c.customer_id
""")
VALID = "o.order_status NOT IN ('canceled', 'unavailable')"

# ---------- définition des tables gold (toutes partitionnées par `mois`) ----------
GOLD = {
    "gold_ca_mois": f"""
        SELECT o.mois,
               count(DISTINCT o.order_id) AS nb_commandes,
               count(DISTINCT o.customer_unique_id) AS nb_clients,
               round(sum(i.price), 2) AS ca_articles,
               round(sum(i.freight_value), 2) AS frais_port,
               round(sum(i.price + i.freight_value), 2) AS ca_total,
               round(sum(i.price) / count(DISTINCT o.order_id), 2) AS panier_moyen
        FROM v_orders o JOIN s_order_items i ON i.order_id = o.order_id
        WHERE {VALID} GROUP BY o.mois""",
    "gold_ventes_canal_mois": f"""
        SELECT o.mois, coalesce(o.sales_channel, 'non_renseigne') AS sales_channel,
               count(DISTINCT o.order_id) AS nb_commandes,
               round(sum(i.price), 2) AS ca_articles
        FROM v_orders o JOIN s_order_items i ON i.order_id = o.order_id
        WHERE {VALID} GROUP BY o.mois, coalesce(o.sales_channel, 'non_renseigne')""",
    "gold_livraison_etat_mois": """
        SELECT mois, customer_state,
               count(*) AS nb_commandes_livrees,
               round(avg(delivery_days), 2) AS delai_moyen_jours,
               round(avg(delay_days), 2) AS ecart_moyen_vs_estime_jours,
               round(100.0 * avg(CASE WHEN is_late THEN 1 ELSE 0 END), 2) AS taux_retard_pct
        FROM v_orders
        WHERE order_status = 'delivered' AND delivered_customer_ts IS NOT NULL
        GROUP BY mois, customer_state""",
    "gold_categories_mois": f"""
        SELECT o.mois, coalesce(p.category_en, 'uncategorized') AS category_en,
               count(*) AS nb_articles,
               round(sum(i.price), 2) AS ca_articles,
               round(avg(i.price), 2) AS prix_moyen
        FROM v_orders o
        JOIN s_order_items i ON i.order_id = o.order_id
        LEFT JOIN s_dim_products p ON i.product_id = p.product_id
        WHERE {VALID} GROUP BY o.mois, coalesce(p.category_en, 'uncategorized')""",
    "gold_satisfaction_mois": """
        WITH r AS (SELECT order_id, avg(review_score) AS score
                   FROM s_order_reviews GROUP BY order_id)
        SELECT o.mois, o.is_late AS livre_en_retard,
               count(*) AS nb_commandes_notees,
               round(avg(r.score), 3) AS note_moyenne,
               round(100.0 * avg(CASE WHEN r.score <= 2 THEN 1 ELSE 0 END), 2) AS pct_notes_1_2
        FROM v_orders o JOIN r ON r.order_id = o.order_id
        WHERE o.order_status = 'delivered' AND o.is_late IS NOT NULL
        GROUP BY o.mois, o.is_late""",
}


def last_checksums():
    """Dernière empreinte connue de chaque (table gold, mois)."""
    if not exists(GLOG):
        return {}
    rows = DeltaTable(GLOG, storage_options=S3).to_pyarrow_table().to_pylist()
    rows.sort(key=lambda r: r["computed_at"])
    return {(r["gold_table"], r["mois"]): r["checksum"] for r in rows}


def log(name, months, sums, gold_v, now):
    if not months:
        return
    write_deltalake(GLOG, pa.table({
        "gold_table": [name] * len(months), "mois": list(months),
        "checksum": [sums[m][0] if m in sums else "DELETED" for m in months],
        "n_rows": [sums[m][1] if m in sums else 0 for m in months],
        "silver_versions": [SILVER_VERSIONS] * len(months),
        "gold_version": [gold_v] * len(months), "computed_at": [now] * len(months)},
        schema=GLOG_SCHEMA), mode="append", storage_options=S3)


last = last_checksums()
now = datetime.now(timezone.utc)

for name, sql in GOLD.items():
    con.sql(f"CREATE OR REPLACE TEMP TABLE res AS {sql}")
    sums = {r[0]: (r[1], r[2]) for r in con.sql("""
        SELECT mois, md5(string_agg(s, '|' ORDER BY s)), count(*)
        FROM (SELECT mois, CAST(t AS VARCHAR) AS s FROM res t) GROUP BY mois""").fetchall()}
    target = uri("gold", name)

    if not exists(target):                       # première écriture : tout, partitionné par mois
        write_deltalake(target, arrow("SELECT * FROM res ORDER BY mois"), mode="overwrite",
                        partition_by=["mois"], storage_options=S3)
        changed, vanished = sorted(sums), set()
    else:                                        # ensuite : uniquement les mois dont l'empreinte change
        changed = sorted(m for m, (chk, _) in sums.items() if last.get((name, m)) != chk)
        for m in changed:
            write_deltalake(target, arrow(f"SELECT * FROM res WHERE mois = '{m}'"),
                            mode="overwrite", predicate=f"mois = '{m}'", storage_options=S3)
        known = {m for (t, m), c in last.items() if t == name and c != "DELETED"}
        vanished = known - set(sums)             # mois qui n'a plus aucune ligne (ex. effacement RGPD)
        for m in sorted(vanished):
            DeltaTable(target, storage_options=S3).delete(f"mois = '{m}'")

    gold_v = DeltaTable(target, storage_options=S3).version()
    log(name, changed + sorted(vanished), sums, gold_v, now)
    n_rows = sum(n for _, n in sums.values())
    print(f"gold.{name:<26} {len(changed):>2} mois recalculés, "
          f"{len(sums) - len(changed):>2} inchangés, {n_rows:>6} lignes (v{gold_v})")

print("\nSilver utilisé :", SILVER_VERSIONS)