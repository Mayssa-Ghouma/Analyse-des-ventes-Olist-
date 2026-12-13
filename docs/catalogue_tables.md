# Catalogue des tables

Généré le 2026-11-19 10:19 UTC.

| Couche | Table | Description | Version | Lignes | Fichiers | Taille (Mo) |
|---|---|---|---|---|---|---|
| bronze | customers | Clients bruts par lot (chaînes, vides en NULL) + colonnes de lignage | v27 | 99 424 | 25 | 6.3 |
| bronze | geolocation | Coordonnées par préfixe de code postal, brutes (référence, ~1 M de lignes) | v0 | 1 000 163 | 1 | 25.6 |
| bronze | order_items | Articles de commande bruts par lot (y compris le lot de corrections 2018-03-C1) | v27 | 112 687 | 25 | 6.4 |
| bronze | order_payments | Paiements bruts par lot | v27 | 103 869 | 25 | 3.3 |
| bronze | order_reviews | Avis clients bruts par lot | v27 | 99 207 | 25 | 8.1 |
| bronze | orders | Commandes brutes par lot ; sales_channel apparaît à partir de 2018-01 (évolution de schéma) | v27 | 99 424 | 25 | 8.8 |
| bronze | product_category_name_translation | Traduction portugais -> anglais des catégories (référence) | v0 | 71 | 1 | 0.0 |
| bronze | products | Produits bruts (référence, chargement unique) | v0 | 32 951 | 1 | 1.4 |
| bronze | sellers | Vendeurs bruts (référence) | v0 | 3 095 | 1 | 0.1 |
| gold | gold_ca_mois | CA, commandes, clients et panier moyen par mois d'achat | v11 | 24 | 24 | 0.1 |
| gold | gold_categories_mois | Ventes par catégorie de produit et par mois | v11 | 1 282 | 24 | 0.1 |
| gold | gold_livraison_etat_mois | Délais et taux de retard de livraison par État et par mois | v9 | 556 | 23 | 0.1 |
| gold | gold_satisfaction_mois | Note moyenne selon livraison en retard ou à l'heure, par mois | v9 | 44 | 23 | 0.0 |
| gold | gold_ventes_canal_mois | Ventes par canal et par mois ('non_renseigne' avant 2018-01) | v11 | 40 | 24 | 0.0 |
| meta | erasure_registry | Registre des effacements RGPD (hash de la personne, tables, versions ; aucune donnée personnelle) | v0 | 1 | 1 | 0.0 |
| meta | gold_log | Journal gold : empreinte par mois, versions silver utilisées, version gold produite | v12 | 169 | 13 | 0.0 |
| meta | ingestion_log | Journal d'ingestion bronze : fichier source, lot, lignes, version Delta | v128 | 129 | 129 | 0.3 |
| meta | lineage_log | Journal de lignage : liens fichier -> bronze -> silver -> gold, avec versions | v0 | 768 | 1 | 0.0 |
| meta | quality_log | Journal de qualité : violations par règle, par lot et par table | v124 | 650 | 125 | 0.3 |
| meta | silver_log | Journal silver : versions bronze lue et silver produite, lignes OK/rejetées/doublons | v127 | 128 | 128 | 0.4 |
| silver | customers | Clients typés ; clé customer_id ; customer_unique_id = donnée personnelle (RGPD) | v27 | 99 424 | 16 | 8.6 |
| silver | dim_geolocation | Dimension géographique : une ligne par préfixe de code postal (médiane des coordonnées) | v0 | 19 015 | 1 | 0.6 |
| silver | dim_products | Dimension produits avec catégorie en anglais | v0 | 32 951 | 1 | 1.4 |
| silver | dim_sellers | Dimension vendeurs | v0 | 3 095 | 1 | 0.1 |
| silver | order_items | Articles ; clé (order_id, order_item_id) ; dérivée item_total ; contrainte price >= 0 | v28 | 112 637 | 15 | 9.4 |
| silver | order_payments | Paiements typés ; clé (order_id, payment_sequential) | v27 | 103 866 | 16 | 5.9 |
| silver | order_reviews | Avis typés ; clé (review_id, order_id) ; dérivée has_comment | v27 | 99 207 | 16 | 10.4 |
| silver | orders | Commandes typées ; clé order_id ; dérivées delivery_days, delay_days, is_late | v27 | 99 424 | 16 | 11.3 |
| silver | quarantine | Lignes rejetées par les règles qualité : table, lot, règle violée, ligne en JSON | v1 | 3 | 2 | 0.0 |