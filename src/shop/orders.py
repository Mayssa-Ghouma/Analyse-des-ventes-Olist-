"""Logique métier pure de la boutique (sans réseau ni stockage) : commande -> entrée du modèle, événements, simulation de livraison."""
import uuid
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

BRAZIL_TZ = ZoneInfo("America/Sao_Paulo")
FMT = "%Y-%m-%d %H:%M:%S"


def brazil_now():
    """Heure locale du Brésil, SANS fuseau : comme les dates du jeu Olist (la variable « heure d'achat » du modèle est locale)."""
    return datetime.now(BRAZIL_TZ).replace(tzinfo=None, microsecond=0)


def index(catalog):
    return {"products": {p["id"]: p for p in catalog["products"]}, "states": {s["code"]: s for s in catalog["states"]}}


def build_order(catalog, product_id, quantity, state, zip_code=None, now=None, order_id=None, customer_id=None):
    """Retourne (order, model_input) : `order` = événement Bronze (sans prédiction), `model_input` = corps de POST /predict."""
    idx = index(catalog)
    if product_id not in idx["products"]:
        raise ValueError(f"produit inconnu : {product_id}")
    if state not in idx["states"]:
        raise ValueError(f"état inconnu : {state}")
    if not 1 <= int(quantity) <= 20:
        raise ValueError("quantité entre 1 et 20")
    p, st, q = idx["products"][product_id], idx["states"][state], int(quantity)
    zip_code = str(zip_code or st["zip"]).strip().zfill(5)
    purchase = pd.Timestamp(now or brazil_now())
    estimated = (purchase + pd.Timedelta(days=int(st["estimated_days"]))).normalize()      # promesse « classique » de la plateforme
    ship_limit = purchase + pd.Timedelta(days=float(p["prep_days"]))
    freight_total = round(p["freight"] * st["freight_factor"] * (1 + 0.3 * (q - 1)), 2)
    per_item_freight = round(freight_total / q, 2)
    oid = order_id or uuid.uuid4().hex[:12]
    order = {"order_id": oid, "customer_id": customer_id or uuid.uuid4().hex[:12], "customer_zip": zip_code, "customer_state": state,
             "purchase_ts": purchase.strftime(FMT), "estimated_delivery_ts": estimated.strftime(FMT),
             "items": [{"product_id": p["id"], "seller_id": p["seller_id"], "price": p["price"], "freight_value": per_item_freight,
                        "shipping_limit_ts": ship_limit.strftime(FMT),
                        "product": {"category_en": p["category"], "weight_g": float(p["weight_g"]), "volume_cm3": float(p["volume_cm3"])},
                        "seller": {"zip_prefix": p["seller_zip"], "state": p["seller_state"]}} for _ in range(q)]}
    model_input = {"purchase_ts": order["purchase_ts"], "estimated_delivery_ts": order["estimated_delivery_ts"],
                   "shipping_limit_ts": ship_limit.strftime(FMT), "seller_id": p["seller_id"], "customer_zip": zip_code,
                   "seller_zip": p["seller_zip"], "customer_state": state, "seller_state": p["seller_state"], "category_en": p["category"],
                   "weight_g_total": float(p["weight_g"] * q), "volume_cm3_total": float(p["volume_cm3"] * q),
                   "price_sum": round(p["price"] * q, 2), "freight_sum": round(per_item_freight * q, 2), "n_items": q, "n_sellers": 1}
    return order, model_input


def prediction_from_response(resp, i=0):
    """Réponse de POST /predict -> dictionnaire stocké avec la commande."""
    return {"predicted_days": float(resp["predictions"][i]), "announced_days": int(resp["announced_days"][i]),
            "announced_date": str(resp["announced_dates"][i]), "interval_days": [float(x) for x in resp["interval_days"][i]],
            "vs_estimated_days": int(resp["vs_estimated_days"][i])}


def confirmation(order, prediction):
    """Ce que voit le client. Sans modèle : on retombe sur la date classique de la plateforme (et on le dit)."""
    purchase = pd.Timestamp(order["purchase_ts"]).normalize()
    estimated = pd.Timestamp(order["estimated_delivery_ts"]).normalize()
    olist_days = int((estimated - purchase).days)
    if prediction:
        days, date = prediction["announced_days"], prediction["announced_date"]
        low, high = prediction["interval_days"]
    else:
        days, date, low, high = olist_days, estimated.strftime("%Y-%m-%d"), None, None
    return {"order_id": order["order_id"], "status": "confirmed", "model_available": bool(prediction), "announced_days": days,
            "announced_date": date, "interval_days": [low, high], "olist_estimate_days": olist_days,
            "olist_estimated_date": estimated.strftime("%Y-%m-%d"), "days_gained": olist_days - days}


def simulate_delivery_days(base_days, slowdown=1.0, sigma=3.0, target_on_time=0.85, rng=None):
    """Délai « réel » SIMULÉ. Le modèle prédit un quantile (objectif : `target_on_time` des commandes livrées à la date annoncée) :
    à slowdown = 1 le délai réel est donc centré sous la prédiction, et ~85 % des commandes arrivent à temps.
    slowdown > 1 simule un transporteur en retard : le modèle devient trop optimiste -> dégradation mesurable."""
    from statistics import NormalDist
    rng = rng or np.random.default_rng()
    z = NormalDist().inv_cdf(target_on_time)
    return max(1, int(round(float(base_days) * slowdown + sigma * (rng.normal() - z))))


def order_from_population(row, now, *, qty=None, price_x=1.0, weight_x=1.0, state=None, zip_code=None):
    """Commande construite depuis UNE vraie ligne du Gold (catalog['population']), éventuellement déformée (régime « dérive »).

    Chaque article reçoit une référence produit propre à ses caractéristiques (« pop-… ») : le Silver apprend les dimensions produit /
    vendeur depuis les événements, comme dans un vrai système où le catalogue évolue."""
    import hashlib
    n0 = max(1, int(row["n_items"]))
    q = int(min(20, qty or n0))
    price, freight = row["price_sum"] / n0 * price_x, row["freight_sum"] / n0
    w, v = row["weight_g_total"] / n0 * weight_x, row["volume_cm3_total"] / n0 * weight_x
    key = f'{row["category_en"]}|{round(w)}|{round(v)}'
    pid = "pop-" + hashlib.md5(key.encode()).hexdigest()[:10]
    purchase = pd.Timestamp(now)
    ship_limit = purchase + pd.Timedelta(days=float(row["prep_days"]))
    estimated = (purchase + pd.Timedelta(days=int(row["estimated_days"]))).normalize()
    st, zc = state or row["customer_state"], str(zip_code or row["customer_zip"]).zfill(5)
    oid = uuid.uuid4().hex[:12]
    order = {"order_id": oid, "customer_id": uuid.uuid4().hex[:12], "customer_zip": zc, "customer_state": st,
             "purchase_ts": purchase.strftime(FMT), "estimated_delivery_ts": estimated.strftime(FMT),
             "items": [{"product_id": pid, "seller_id": row["seller_id"], "price": round(price, 2), "freight_value": round(freight, 2),
                        "shipping_limit_ts": ship_limit.strftime(FMT),
                        "product": {"category_en": row["category_en"], "weight_g": round(w, 1), "volume_cm3": round(v, 1)},
                        "seller": {"zip_prefix": str(row["seller_zip"]).zfill(5), "state": row["seller_state"]}} for _ in range(q)]}
    model_input = {"purchase_ts": order["purchase_ts"], "estimated_delivery_ts": order["estimated_delivery_ts"],
                   "shipping_limit_ts": order["items"][0]["shipping_limit_ts"], "seller_id": row["seller_id"], "customer_zip": zc,
                   "seller_zip": str(row["seller_zip"]).zfill(5), "customer_state": st, "seller_state": row["seller_state"],
                   "category_en": row["category_en"], "weight_g_total": round(w * q, 1), "volume_cm3_total": round(v * q, 1),
                   "price_sum": round(round(price, 2) * q, 2), "freight_sum": round(round(freight, 2) * q, 2), "n_items": q, "n_sellers": 1}
    return order, model_input


def random_order(catalog, rng, regime="normal", now=None):
    """Commande de démo. normal : rééchantillon fidèle du Gold. drift : gros paniers chers et lourds, vers les états les plus chers
    en fret, achetés la nuit -> la plupart des variables du modèle dérivent."""
    pop, states = catalog["population"], catalog["states"]
    row = pop[int(rng.integers(len(pop)))]
    day = pd.Timestamp(now or brazil_now()).normalize() - pd.Timedelta(days=int(rng.integers(0, 14)))
    if regime == "drift":
        far = sorted(states, key=lambda s: -s["freight_factor"])[: max(2, len(states) // 3)]
        st = far[int(rng.integers(len(far)))]
        return order_from_population(row, day + pd.Timedelta(hours=int(rng.integers(0, 5)), minutes=int(rng.integers(0, 60))),
                                     qty=int(rng.integers(5, 11)), price_x=2.5, weight_x=2.0, state=st["code"], zip_code=st["zip"])
    return order_from_population(row, day + pd.Timedelta(hours=int(row["purchase_hour"]), minutes=int(rng.integers(0, 60))))
