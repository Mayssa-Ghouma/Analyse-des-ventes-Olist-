"""Contrôle du gold : réconciliation avec le silver, partitions, aperçu."""
import duckdb
from deltalake import DeltaTable

from config import S3, uri

con = duckdb.connect()
con.sql("SET TimeZone='UTC'")
for layer, name in [("silver", "orders"), ("silver", "order_items"),
                    ("gold", "gold_ca_mois"), ("gold", "gold_ventes_canal_mois"),
                    ("gold", "gold_livraison_etat_mois"), ("gold", "gold_categories_mois"),
                    ("gold", "gold_satisfaction_mois"), ("meta", "gold_log")]:
    con.register(name, DeltaTable(uri(layer, name), storage_options=S3).to_pyarrow_table())

print("=== Réconciliation du CA articles : gold vs silver (doivent être égaux) ===")
print(con.sql("""
    SELECT (SELECT round(sum(ca_articles), 2) FROM gold_ca_mois) AS gold_ca_mois,
           (SELECT round(sum(ca_articles), 2) FROM gold_ventes_canal_mois) AS gold_canal,
           (SELECT round(sum(ca_articles), 2) FROM gold_categories_mois) AS gold_categories,
           (SELECT round(sum(i.price), 2) FROM order_items i JOIN orders o USING (order_id)
             WHERE o.order_status NOT IN ('canceled','unavailable')) AS silver
""").df().to_string(index=False))

print("\n=== Partitions et historique ===")
for t in ["gold_ca_mois", "gold_livraison_etat_mois"]:
    dt = DeltaTable(uri("gold", t), storage_options=S3)
    print(t, "| version", dt.version(), "| fichiers", len(dt.file_uris()))

print("\n=== gold_ca_mois (extrait) ===")
print(con.sql("SELECT * FROM gold_ca_mois ORDER BY mois LIMIT 6").df().to_string(index=False))

print("\n=== Satisfaction : retard vs à l'heure ===")
print(con.sql("""
    SELECT livre_en_retard, sum(nb_commandes_notees) AS commandes,
           round(sum(note_moyenne * nb_commandes_notees) / sum(nb_commandes_notees), 2) AS note_moyenne
    FROM gold_satisfaction_mois GROUP BY livre_en_retard
""").df().to_string(index=False))

print("\n=== Journal gold (dernières entrées) ===")
print(con.sql("""SELECT gold_table, mois, gold_version, computed_at
                 FROM gold_log ORDER BY computed_at DESC LIMIT 5""").df().to_string(index=False))