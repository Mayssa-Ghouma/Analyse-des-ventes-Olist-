"""Étape 1 (fin) : génère le dictionnaire de données à partir des lots réels."""
from pathlib import Path
import pandas as pd

BATCHES = Path("data/batches")
REFERENCE = Path("data/reference")
DOCS = Path("docs")

SOURCES = {
    "orders": ("batches", sorted((BATCHES / "orders").glob("*.csv"))),
    "customers": ("batches", sorted((BATCHES / "customers").glob("*.csv"))),
    "order_items": ("batches", sorted((BATCHES / "order_items").glob("*.csv"))),
    "order_payments": ("batches", sorted((BATCHES / "order_payments").glob("*.csv"))),
    "order_reviews": ("batches", sorted((BATCHES / "order_reviews").glob("*.csv"))),
    "products": ("reference", [REFERENCE / "olist_products_dataset.csv"]),
    "sellers": ("reference", [REFERENCE / "olist_sellers_dataset.csv"]),
    "geolocation": ("reference", [REFERENCE / "olist_geolocation_dataset.csv"]),
    "product_category_name_translation": (
        "reference", [REFERENCE / "product_category_name_translation.csv"]),
}

D = {
    "orders": {
        "order_id": "Identifiant unique de la commande",
        "customer_id": "Identifiant du client pour cette commande (unique par commande)",
        "order_status": "Statut : delivered, shipped, canceled, ...",
        "order_purchase_timestamp": "Date et heure de l'achat (sert à définir le lot)",
        "order_approved_at": "Date d'approbation du paiement",
        "order_delivered_carrier_date": "Date de remise au transporteur",
        "order_delivered_customer_date": "Date de livraison au client",
        "order_estimated_delivery_date": "Date de livraison estimée",
        "sales_channel": "Canal de vente (web, app, marketplace) - colonne SIMULEE, absente avant 2018-01",
    },
    "customers": {
        "customer_id": "Identifiant client lié à une commande",
        "customer_unique_id": "Identifiant réel du client (repris d'une commande à l'autre) - donnée personnelle (RGPD)",
        "customer_zip_code_prefix": "5 premiers chiffres du code postal",
        "customer_city": "Ville du client",
        "customer_state": "Etat du client (code à 2 lettres)",
    },
    "order_items": {
        "order_id": "Identifiant de la commande",
        "order_item_id": "Numéro de l'article dans la commande",
        "product_id": "Identifiant du produit",
        "seller_id": "Identifiant du vendeur",
        "shipping_limit_date": "Date limite d'expédition par le vendeur",
        "price": "Prix de l'article (BRL)",
        "freight_value": "Frais de port de l'article (BRL)",
    },
    "order_payments": {
        "order_id": "Identifiant de la commande",
        "payment_sequential": "Numéro du paiement (si plusieurs moyens de paiement)",
        "payment_type": "Moyen de paiement (credit_card, boleto, voucher, debit_card)",
        "payment_installments": "Nombre d'échéances",
        "payment_value": "Montant du paiement (BRL)",
    },
    "order_reviews": {
        "review_id": "Identifiant de l'avis (non unique dans le fichier source)",
        "order_id": "Identifiant de la commande évaluée",
        "review_score": "Note de 1 à 5",
        "review_comment_title": "Titre du commentaire (souvent vide)",
        "review_comment_message": "Texte du commentaire (souvent vide)",
        "review_creation_date": "Date d'envoi de l'enquête de satisfaction",
        "review_answer_timestamp": "Date et heure de réponse",
    },
    "products": {
        "product_id": "Identifiant du produit",
        "product_category_name": "Catégorie (en portugais)",
        "product_name_lenght": "Longueur du nom du produit (faute d'orthographe d'origine)",
        "product_description_lenght": "Longueur de la description (faute d'orthographe d'origine)",
        "product_photos_qty": "Nombre de photos",
        "product_weight_g": "Poids en grammes",
        "product_length_cm": "Longueur en cm",
        "product_height_cm": "Hauteur en cm",
        "product_width_cm": "Largeur en cm",
    },
    "sellers": {
        "seller_id": "Identifiant du vendeur",
        "seller_zip_code_prefix": "5 premiers chiffres du code postal",
        "seller_city": "Ville du vendeur",
        "seller_state": "Etat du vendeur",
    },
    "geolocation": {
        "geolocation_zip_code_prefix": "5 premiers chiffres du code postal (plusieurs lignes par préfixe)",
        "geolocation_lat": "Latitude",
        "geolocation_lng": "Longitude",
        "geolocation_city": "Ville",
        "geolocation_state": "Etat",
    },
    "product_category_name_translation": {
        "product_category_name": "Catégorie en portugais",
        "product_category_name_english": "Catégorie en anglais",
    },
}

out = []
for table, (kind, files) in SOURCES.items():
    df = pd.concat(
        (pd.read_csv(f, dtype=str, keep_default_na=False) for f in files),
        ignore_index=True,
    )
    for col in df.columns:
        s = df[col]
        absent = s.isna()            # colonne absente du lot (évolution de schéma)
        present = s[~absent]         # lignes où la colonne existe
        vide = (present == "").mean() * 100 if len(present) else 0.0
        ex = next((v for v in present if v != ""), "")
        out.append({
            "table": table,
            "zone": kind,
            "colonne": col,
            "description": D.get(table, {}).get(col, "A DECRIRE"),
            "exemple": ex[:40],
            "pct_vide": round(vide, 1),
            "pct_absent_du_lot": round(absent.mean() * 100, 1),
            "nb_distincts": present.nunique(),
            "nb_lignes_table": len(df),
        })

DOCS.mkdir(exist_ok=True)
res = pd.DataFrame(out)
res.to_csv(DOCS / "dictionnaire_donnees.csv", index=False, encoding="utf-8-sig")

print(res.groupby("table")["colonne"].count())
print("A DECRIRE :", (res["description"] == "A DECRIRE").sum(), "colonnes")
print(res.loc[res["pct_absent_du_lot"] > 0,
              ["table", "colonne", "pct_absent_du_lot"]])
