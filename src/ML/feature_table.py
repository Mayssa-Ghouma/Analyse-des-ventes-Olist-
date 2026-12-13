"""
Table plate « délai de livraison » : fact_orders relié à 5 dimensions, assemblé avec DuckDB.

        fact_orders (1 ligne = 1 commande livrée)
            ├── dim_customers    (état + code postal du client)
            ├── dim_sellers      (état + code postal du vendeur principal)
            ├── dim_products     (catégorie, poids, dimensions des articles)
            ├── dim_geolocation  (latitude / longitude par préfixe de code postal) x2 : client et vendeur
            └── dim_calendar     (jour de semaine, week-end, férié, mois...) générée ici

Contrat d'entrée : la connexion DuckDB doit exposer les tables silver suivantes, avec les
colonnes de votre lakehouse (voir catalogue_tables.csv) :

    orders          order_id, customer_id, order_status, purchase_ts, estimated_delivery_ts, delivered_customer_ts
    order_items     order_id, order_item_id, product_id, seller_id, shipping_limit_ts, price, freight_value
    dim_customers   customer_id, zip_prefix, state              (= silver.customers)
    dim_sellers     seller_id, zip_prefix, state
    dim_products    product_id, category_en, weight_g, length_cm, height_cm, width_cm
    dim_geolocation zip_prefix, lat, lng

Nouveautés v3 : seller_id (clé des encodages « délai historique »), prep_days (jours accordés au vendeur
pour expédier = shipping_limit_ts - achat) et transit_margin (délai promis - prep_days = marge de transport).
Toutes sont connues à l'achat.

Anti-fuite : la table ne contient AUCUNE information postérieure à l'achat parmi les variables
du modèle (pas de date de livraison, de statut, d'avis). `delivery_days` est la CIBLE ;
`purchase_ts`, `mois` et `order_id` ne servent qu'à découper et tracer, pas à prédire.

Choix de modélisation (documentés pour le rapport) :
  * grain = commande : poids/volume/prix sont SOMMÉS sur les articles ; vendeur et catégorie
    sont ceux du PREMIER article (order_item_id minimal) ;
  * jours de semaine : isodow (lundi = 1 ... dimanche = 7), comme `dt.dayofweek + 1` en pandas ;
  * estimated_days / delivery_days : différences de dates calendaires (date_diff('day', ...)).
"""
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend" / "src"))
from calendar_br import br_holidays  # noqa: E402

GOLD_ML_TABLE = "gold_ml_delai_livraison"


def create_dim_calendar(con, start="2016-01-01", end="2019-12-31"):
    """Crée la dimension calendrier (une ligne par jour) dans la connexion DuckDB."""
    days = pd.date_range(start, end, freq="D")
    holidays = {h for h in br_holidays(range(days.min().year, days.max().year + 1))}
    cal = pd.DataFrame({"date_key": days.date})
    cal["year"] = days.year
    cal["quarter"] = days.quarter
    cal["month"] = days.month
    cal["day_of_month"] = days.day
    cal["day_of_week"] = days.dayofweek + 1            # 1 = lundi ... 7 = dimanche (isodow)
    cal["week_of_year"] = days.isocalendar().week.to_numpy().astype(int)
    cal["is_weekend"] = (cal["day_of_week"] >= 6).astype(int)
    cal["is_holiday"] = cal["date_key"].isin(holidays).astype(int)
    con.register("dim_calendar_df", cal)
    con.sql("CREATE OR REPLACE TEMP TABLE dim_calendar AS SELECT * FROM dim_calendar_df")


FLAT_SQL = """
WITH fact_orders AS (
    SELECT o.order_id, o.customer_id,
           CAST(o.purchase_ts AS TIMESTAMP)            AS purchase_ts,
           CAST(o.estimated_delivery_ts AS TIMESTAMP)  AS estimated_delivery_ts,
           date_diff('day', CAST(o.purchase_ts AS TIMESTAMP),
                            CAST(o.delivered_customer_ts AS TIMESTAMP)) AS delivery_days
    FROM orders o
    WHERE o.order_status = 'delivered'
      AND o.delivered_customer_ts IS NOT NULL
      AND o.delivered_customer_ts >= o.purchase_ts
      AND o.estimated_delivery_ts IS NOT NULL
),
items AS (
    SELECT i.order_id,
           sum(i.price)                                   AS price_sum,
           sum(i.freight_value)                           AS freight_sum,
           count(*)                                       AS n_items,
           count(DISTINCT i.seller_id)                    AS n_sellers,
           sum(p.weight_g)                                AS weight_g_total,
           sum(p.length_cm * p.height_cm * p.width_cm)    AS volume_cm3_total,
           max(i.shipping_limit_ts)                       AS ship_limit_ts,   -- dernière date limite d'expédition
           arg_min(i.seller_id,  i.order_item_id)         AS main_seller_id,
           arg_min(i.product_id, i.order_item_id)         AS main_product_id
    FROM order_items i
    LEFT JOIN dim_products p ON p.product_id = i.product_id
    GROUP BY i.order_id
)
SELECT
    f.order_id,
    f.purchase_ts,
    strftime(f.purchase_ts, '%Y-%m')                                   AS mois,
    f.estimated_delivery_ts,
    f.delivery_days,                                                   -- CIBLE
    -- promesse faite au client
    date_diff('day', f.purchase_ts, f.estimated_delivery_ts)           AS estimated_days,
    -- vendeur : identifiant (historique) et délai de préparation accordé (connu à l'achat)
    it.main_seller_id                                                  AS seller_id,
    date_diff('second', f.purchase_ts, CAST(it.ship_limit_ts AS TIMESTAMP)) / 86400.0 AS prep_days,
    date_diff('day', f.purchase_ts, f.estimated_delivery_ts)
        - date_diff('second', f.purchase_ts, CAST(it.ship_limit_ts AS TIMESTAMP)) / 86400.0 AS transit_margin,
    -- panier
    it.price_sum, it.freight_sum,
    it.freight_sum / NULLIF(it.price_sum, 0)                           AS freight_ratio,
    it.n_items, it.n_sellers, it.weight_g_total, it.volume_cm3_total,
    coalesce(p.category_en, 'uncategorized')                           AS category_en,
    -- géographie (dim_customers, dim_sellers, dim_geolocation x2)
    c.zip_prefix                                                       AS customer_zip,
    s.zip_prefix                                                       AS seller_zip,
    c.state                                                            AS customer_state,
    s.state                                                            AS seller_state,
    gc.lat AS customer_lat, gc.lng AS customer_lng,
    gs.lat AS seller_lat,   gs.lng AS seller_lng,
    2 * 6371.0 * asin(sqrt(
        pow(sin(radians(gc.lat - gs.lat) / 2), 2)
        + cos(radians(gs.lat)) * cos(radians(gc.lat)) * pow(sin(radians(gc.lng - gs.lng) / 2), 2)
    ))                                                                 AS distance_km,
    CAST(c.state = s.state AS INTEGER)                                 AS same_state,
    -- calendrier (dim_calendar) + heure d'achat
    hour(f.purchase_ts)                                                AS purchase_hour,
    cal.day_of_week                                                    AS purchase_dow,
    cal.month                                                          AS purchase_month,
    cal.is_weekend, cal.is_holiday
FROM fact_orders f
JOIN items it                    ON it.order_id = f.order_id
LEFT JOIN dim_customers c        ON c.customer_id = f.customer_id
LEFT JOIN dim_sellers s          ON s.seller_id = it.main_seller_id
LEFT JOIN dim_products p         ON p.product_id = it.main_product_id
LEFT JOIN dim_geolocation gc     ON gc.zip_prefix = c.zip_prefix
LEFT JOIN dim_geolocation gs     ON gs.zip_prefix = s.zip_prefix
LEFT JOIN dim_calendar cal       ON cal.date_key = CAST(f.purchase_ts AS DATE)
ORDER BY f.purchase_ts, f.order_id
"""


def build_flat_table(con):
    """Exécute la requête et retourne un DataFrame pandas (une ligne par commande livrée)."""
    con.sql("SET TimeZone='UTC'")
    create_dim_calendar(con)
    return con.sql(FLAT_SQL).df()
