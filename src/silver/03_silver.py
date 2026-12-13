"""Étape 3 : silver = typage, règles qualité, quarantaine, dédoublonnage, MERGE incrémental."""
from datetime import datetime, timezone

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable, write_deltalake

from config import S3, uri

con = duckdb.connect()
TS = pa.timestamp("us", tz="UTC")
ORDER = ["customers", "orders", "order_items", "order_payments", "order_reviews"]


# ---------- utilitaires ----------
def arrow(sql):
    r = con.sql(sql)
    return r.to_arrow_table() if hasattr(r, "to_arrow_table") else r.fetch_arrow_table()


def utc(tbl):
    """Timestamps sans fuseau -> UTC (format accepté sans ambiguïté par Delta)."""
    for i, f in enumerate(tbl.schema):
        if pa.types.is_timestamp(f.type) and f.type.tz is None:
            tbl = tbl.set_column(i, f.name, pc.assume_timezone(tbl.column(i), "UTC"))
    return tbl


def exists(u):
    return DeltaTable.is_deltatable(u, storage_options=S3)


# ---------- journaux ----------
SLOG, QLOG, QUAR = uri("meta", "silver_log"), uri("meta", "quality_log"), uri("silver", "quarantine")
SLOG_SCHEMA = pa.schema([
    ("table_name", pa.string()), ("batch_id", pa.string()),
    ("bronze_version", pa.int64()), ("silver_version", pa.int64()),
    ("rows_in", pa.int64()), ("rows_ok", pa.int64()),
    ("rows_quarantined", pa.int64()), ("rows_deduped", pa.int64()),
    ("processed_at", TS)])
QLOG_SCHEMA = pa.schema([
    ("batch_id", pa.string()), ("table_name", pa.string()), ("rule_id", pa.string()),
    ("rule_desc", pa.string()), ("rows_checked", pa.int64()),
    ("rows_violating", pa.int64()), ("checked_at", TS)])
QUAR_SCHEMA = pa.schema([
    ("table_name", pa.string()), ("batch_id", pa.string()), ("rule_id", pa.string()),
    ("row_key", pa.string()), ("payload", pa.string()), ("quarantined_at", TS)])


def append(u, data, schema):
    write_deltalake(u, pa.table(data, schema=schema), mode="append", storage_options=S3)


# ---------- règles et typage par table ----------
TABLES = {
    "customers": {
        "key": ["customer_id"],
        "stg": """SELECT TRIM(customer_id) AS customer_id,
                         TRIM(customer_unique_id) AS customer_unique_id,
                         TRIM(customer_zip_code_prefix) AS zip_prefix,
                         LOWER(TRIM(customer_city)) AS city,
                         UPPER(TRIM(customer_state)) AS state,
                         _batch_id, _ingested_at FROM b""",
        "rules": [
            ("C1", "customer_id non nul", "customer_id IS NOT NULL"),
            ("C2", "customer_unique_id non nul", "customer_unique_id IS NOT NULL"),
            ("C3", "état sur 2 lettres", "length(state) = 2"),
        ],
    },
    "orders": {
        "key": ["order_id"],
        "stg": """WITH t AS (
            SELECT TRIM(order_id) AS order_id, TRIM(customer_id) AS customer_id,
                   LOWER(TRIM(order_status)) AS order_status,
                   TRY_CAST(order_purchase_timestamp AS TIMESTAMP) AS purchase_ts,
                   TRY_CAST(order_approved_at AS TIMESTAMP) AS approved_ts,
                   TRY_CAST(order_delivered_carrier_date AS TIMESTAMP) AS delivered_carrier_ts,
                   TRY_CAST(order_delivered_customer_date AS TIMESTAMP) AS delivered_customer_ts,
                   TRY_CAST(order_estimated_delivery_date AS TIMESTAMP) AS estimated_delivery_ts,
                   LOWER(TRIM(sales_channel)) AS sales_channel,
                   _batch_id, _ingested_at FROM b)
          SELECT *,
                 date_diff('day', purchase_ts, delivered_customer_ts) AS delivery_days,
                 date_diff('day', estimated_delivery_ts, delivered_customer_ts) AS delay_days,
                 (delivered_customer_ts > estimated_delivery_ts) AS is_late
          FROM t""",
        "rules": [
            ("O1", "order_id non nul", "order_id IS NOT NULL"),
            ("O2", "customer_id non nul", "customer_id IS NOT NULL"),
            ("O3", "date d'achat valide", "purchase_ts IS NOT NULL"),
            ("O4", "statut autorisé", "order_status IN ('delivered','shipped','canceled','unavailable',"
                                      "'invoiced','processing','created','approved')"),
            ("O5", "approbation >= achat", "approved_ts IS NULL OR approved_ts >= purchase_ts"),
            ("O6", "livraison >= achat", "delivered_customer_ts IS NULL OR delivered_customer_ts >= purchase_ts"),
        ],
    },
    "order_items": {
        "key": ["order_id", "order_item_id"],
        "stg": """WITH t AS (
            SELECT TRIM(order_id) AS order_id, TRY_CAST(order_item_id AS INTEGER) AS order_item_id,
                   TRIM(product_id) AS product_id, TRIM(seller_id) AS seller_id,
                   TRY_CAST(shipping_limit_date AS TIMESTAMP) AS shipping_limit_ts,
                   TRY_CAST(price AS DOUBLE) AS price,
                   TRY_CAST(freight_value AS DOUBLE) AS freight_value,
                   _batch_id, _ingested_at FROM b)
          SELECT *, price + freight_value AS item_total FROM t""",
        "rules": [
            ("I1", "clé (order_id, order_item_id) non nulle", "order_id IS NOT NULL AND order_item_id IS NOT NULL"),
            ("I2", "prix >= 0", "price IS NOT NULL AND price >= 0"),
            ("I3", "frais de port >= 0", "freight_value IS NOT NULL AND freight_value >= 0"),
            ("I4", "produit présent dans dim_products", "product_id IN (SELECT product_id FROM dim_products)"),
            ("I5", "vendeur présent dans dim_sellers", "seller_id IN (SELECT seller_id FROM dim_sellers)"),
        ],
    },
    "order_payments": {
        "key": ["order_id", "payment_sequential"],
        "stg": """SELECT TRIM(order_id) AS order_id,
                         TRY_CAST(payment_sequential AS INTEGER) AS payment_sequential,
                         LOWER(TRIM(payment_type)) AS payment_type,
                         TRY_CAST(payment_installments AS INTEGER) AS payment_installments,
                         TRY_CAST(payment_value AS DOUBLE) AS payment_value,
                         _batch_id, _ingested_at FROM b""",
        "rules": [
            ("P1", "clé (order_id, payment_sequential) non nulle", "order_id IS NOT NULL AND payment_sequential IS NOT NULL"),
            ("P2", "montant >= 0", "payment_value IS NOT NULL AND payment_value >= 0"),
            ("P3", "moyen de paiement connu", "payment_type IN ('credit_card','boleto','voucher','debit_card')"),
            ("P4", "échéances >= 0", "payment_installments IS NOT NULL AND payment_installments >= 0"),
        ],
    },
    "order_reviews": {
        "key": ["review_id", "order_id"],
        "stg": """SELECT TRIM(review_id) AS review_id, TRIM(order_id) AS order_id,
                         TRY_CAST(review_score AS INTEGER) AS review_score,
                         TRIM(review_comment_title) AS comment_title,
                         TRIM(review_comment_message) AS comment_message,
                         (review_comment_message IS NOT NULL) AS has_comment,
                         TRY_CAST(review_creation_date AS TIMESTAMP) AS creation_ts,
                         TRY_CAST(review_answer_timestamp AS TIMESTAMP) AS answer_ts,
                         _batch_id, _ingested_at FROM b""",
        "rules": [
            ("V1", "clé (review_id, order_id) non nulle", "review_id IS NOT NULL AND order_id IS NOT NULL"),
            ("V2", "note entre 1 et 5", "review_score BETWEEN 1 AND 5"),
            ("V3", "réponse >= création", "answer_ts IS NULL OR creation_ts IS NULL OR answer_ts >= creation_ts"),
        ],
    },
}

# ---------- dimensions de référence (rechargées en entier, une seule fois) ----------
DIMS = {
    "dim_products": ("bp", """
        SELECT TRIM(p.product_id) AS product_id,
               COALESCE(LOWER(TRIM(t.product_category_name_english)),
                        LOWER(TRIM(p.product_category_name)), 'uncategorized') AS category_en,
               COALESCE(LOWER(TRIM(p.product_category_name)), 'uncategorized') AS category_pt,
               TRY_CAST(p.product_name_length AS INTEGER) AS name_length,
               TRY_CAST(p.product_description_length AS INTEGER) AS description_length,
               TRY_CAST(p.product_photos_qty AS INTEGER) AS photos_qty,
               TRY_CAST(p.product_weight_g AS DOUBLE) AS weight_g,
               TRY_CAST(p.product_length_cm AS DOUBLE) AS length_cm,
               TRY_CAST(p.product_height_cm AS DOUBLE) AS height_cm,
               TRY_CAST(p.product_width_cm AS DOUBLE) AS width_cm
        FROM bp p LEFT JOIN bt t
          ON LOWER(TRIM(p.product_category_name)) = LOWER(TRIM(t.product_category_name))
        WHERE p.product_id IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY TRIM(p.product_id) ORDER BY p._ingested_at DESC) = 1"""),
    "dim_sellers": ("bs", """
        SELECT TRIM(seller_id) AS seller_id,
               TRIM(seller_zip_code_prefix) AS zip_prefix,
               LOWER(TRIM(seller_city)) AS city,
               UPPER(TRIM(seller_state)) AS state
        FROM bs
        WHERE seller_id IS NOT NULL
        QUALIFY row_number() OVER (PARTITION BY TRIM(seller_id) ORDER BY _ingested_at DESC) = 1"""),
    "dim_geolocation": ("bg", """
        SELECT TRIM(geolocation_zip_code_prefix) AS zip_prefix,
               median(TRY_CAST(geolocation_lat AS DOUBLE)) AS lat,
               median(TRY_CAST(geolocation_lng AS DOUBLE)) AS lng,
               mode(LOWER(TRIM(geolocation_city))) AS city,
               mode(UPPER(TRIM(geolocation_state))) AS state,
               count(*) AS n_points
        FROM bg
        WHERE geolocation_zip_code_prefix IS NOT NULL
        GROUP BY TRIM(geolocation_zip_code_prefix)"""),
}


def done_set():
    if not exists(SLOG):
        return set()
    return {(r["table_name"], r["batch_id"])
            for r in DeltaTable(SLOG, storage_options=S3).to_pyarrow_table().to_pylist()}


def build_dims(done):
    for alias, name in [("bp", "products"), ("bt", "product_category_name_translation"),
                        ("bs", "sellers"), ("bg", "geolocation")]:
        con.register(alias, DeltaTable(uri("bronze", name), storage_options=S3).to_pyarrow_dataset())
    for dim, (src, sql) in DIMS.items():
        if (dim, "reference") not in done:
            n_in = con.sql(f"SELECT count(*) FROM {src}").fetchall()[0][0]
            tbl = utc(arrow(sql))
            write_deltalake(uri("silver", dim), tbl, mode="overwrite",
                            schema_mode="overwrite", storage_options=S3)
            now = datetime.now(timezone.utc)
            append(SLOG, {"table_name": [dim], "batch_id": ["reference"], "bronze_version": [0],
                          "silver_version": [DeltaTable(uri("silver", dim), storage_options=S3).version()],
                          "rows_in": [n_in], "rows_ok": [tbl.num_rows], "rows_quarantined": [0],
                          "rows_deduped": [n_in - tbl.num_rows], "processed_at": [now]}, SLOG_SCHEMA)
            print(f"silver.{dim:<16} reference  {n_in:>8} -> {tbl.num_rows:>7} lignes")
        con.register(dim, DeltaTable(uri("silver", dim), storage_options=S3).to_pyarrow_dataset())


def process(table, batch):
    spec = TABLES[table]
    bdt = DeltaTable(uri("bronze", table), storage_options=S3)
    con.register("bronze_raw", bdt.to_pyarrow_dataset())
    extra = "" if "sales_channel" in bdt.to_pyarrow_dataset().schema.names else ", CAST(NULL AS VARCHAR) AS sales_channel"
    con.sql(f"CREATE OR REPLACE TEMP VIEW b AS SELECT *{extra} FROM bronze_raw WHERE _batch_id = '{batch}'")
    keys = ", ".join(spec["key"])
    case = " ".join(f"WHEN NOT COALESCE(({c}), false) THEN '{rid}'" for rid, _, c in spec["rules"])
    con.sql(f"""CREATE OR REPLACE TEMP TABLE chk AS
                SELECT *, md5(concat_ws('|', {keys})) AS _row_key, CASE {case} END AS _rule
                FROM ({spec['stg']})""")

    agg = ", ".join(f"count(*) FILTER (WHERE NOT COALESCE(({c}), false))" for _, _, c in spec["rules"])
    res = con.sql(f"SELECT count(*), {agg} FROM chk").fetchall()[0]
    rows_in, viol = res[0], res[1:]

    con.sql("""CREATE OR REPLACE TEMP TABLE ok AS
               SELECT * EXCLUDE (_rule, rn) FROM (
                 SELECT *, row_number() OVER (PARTITION BY _row_key ORDER BY _ingested_at DESC) AS rn
                 FROM chk WHERE _rule IS NULL) WHERE rn = 1""")
    rows_ok = con.sql("SELECT count(*) FROM ok").fetchall()[0][0]
    rows_q = con.sql("SELECT count(*) FROM chk WHERE _rule IS NOT NULL").fetchall()[0][0]
    rows_dup = rows_in - rows_q - rows_ok
    now = datetime.now(timezone.utc)

    # quarantaine : ligne rejetée + règle violée
    if rows_q:
        rej = arrow(f"""SELECT '{table}' AS table_name, _batch_id AS batch_id, _rule AS rule_id,
                               _row_key AS row_key, to_json(c) AS payload
                        FROM chk c WHERE _rule IS NOT NULL""")
        rej = rej.append_column("quarantined_at", pa.array([now] * rej.num_rows, TS)).cast(QUAR_SCHEMA)
        write_deltalake(QUAR, rej, mode="append", storage_options=S3)

    # silver : création au premier lot, MERGE ensuite
    target = uri("silver", table)
    if rows_ok:
        tbl = utc(arrow("SELECT * FROM ok"))
        if not exists(target):
            write_deltalake(target, tbl, mode="append", storage_options=S3)
        else:
            (DeltaTable(target, storage_options=S3)
             .merge(source=tbl, predicate="t._row_key = s._row_key",
                    source_alias="s", target_alias="t")
             .when_matched_update_all().when_not_matched_insert_all().execute())
    silver_v = DeltaTable(target, storage_options=S3).version() if exists(target) else -1

    # journaux qualité et suivi
    rules = [(rid, desc) for rid, desc, _ in spec["rules"]] + [("DEDUP", "doublons de clé supprimés")]
    counts = list(viol) + [rows_dup]
    append(QLOG, {"batch_id": [batch] * len(rules), "table_name": [table] * len(rules),
                  "rule_id": [r[0] for r in rules], "rule_desc": [r[1] for r in rules],
                  "rows_checked": [rows_in] * len(rules), "rows_violating": counts,
                  "checked_at": [now] * len(rules)}, QLOG_SCHEMA)
    append(SLOG, {"table_name": [table], "batch_id": [batch], "bronze_version": [bdt.version()],
                  "silver_version": [silver_v], "rows_in": [rows_in], "rows_ok": [rows_ok],
                  "rows_quarantined": [rows_q], "rows_deduped": [rows_dup],
                  "processed_at": [now]}, SLOG_SCHEMA)
    print(f"silver.{table:<15} {batch}  in={rows_in:>6} ok={rows_ok:>6} quarantaine={rows_q:>4} doublons={rows_dup:>3}")


# ---------- exécution ----------
done = done_set()
build_dims(done)

ing = DeltaTable(uri("meta", "ingestion_log"), storage_options=S3).to_pyarrow_table().to_pylist()
ingested = {(r["table_name"], r["batch_id"]) for r in ing}
batches = sorted({b for t, b in ingested if t in TABLES and b != "reference"})

n_done = n_skip = 0
for batch in batches:
    for table in ORDER:
        if (table, batch) not in ingested:
            continue
        if (table, batch) in done:
            n_skip += 1
            continue
        process(table, batch)
        n_done += 1
print(f"\nUnités traitées : {n_done} | ignorées (déjà vues) : {n_skip}")