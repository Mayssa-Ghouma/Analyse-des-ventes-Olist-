"""Boutique démo Olist — back (FastAPI) + front statique.

    uvicorn shop.app:app --port 8001          puis http://localhost:8001

Parcours : le client commande -> la boutique appelle l'API du modèle (/predict) -> « commande confirmée, livrée le ... »
-> l'événement atterrit dans le BRONZE (SeaweedFS) -> tous les PIPELINE_BATCH_SIZE événements (ou à la demande) :
Silver -> Gold ML -> dérive (si assez de commandes) -> résultat publié sur l'API (Grafana)."""
import json
import os
import threading
import time
import traceback
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from fastapi import BackgroundTasks, FastAPI, HTTPException, Request, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from pipeline import bronze, config as C, run as pl, store
from . import metrics as M, orders as O
from contextlib import asynccontextmanager

HERE = Path(__file__).resolve().parent
CATALOG = json.loads(Path(os.getenv("CATALOG_PATH", HERE / "catalog.json")).read_text(encoding="utf-8"))
CFG = C.LakehouseConfig.from_env()
API_URL = os.getenv("API_URL", "http://localhost:8000").rstrip("/")
API_TOKEN = os.getenv("API_ADMIN_TOKEN") or None
BATCH_SIZE = int(os.getenv("PIPELINE_BATCH_SIZE", "10"))          # 0 = pipeline manuel uniquement
DRIFT_ON = os.getenv("PIPELINE_DRIFT", "true").lower() == "true"
SPOOL = Path(os.getenv("SPOOL_DIR", "shop_spool")) / "events.jsonl"

app = FastAPI(title="Boutique démo Olist", version="1.0.0")
_state = {"pending": 0}
_spool_lock = threading.Lock()
M.bind(SPOOL, lambda: _state["pending"], lambda: pl.LOCK.locked())
M.lakehouse_up.set(1)                                              # corrigé au démarrage par le diagnostic S3


@app.middleware("http")
async def _count_requests(request: Request, call_next):
    response = await call_next(request)
    if request.url.path != "/metrics":
        M.http_requests_total.labels(method=request.method, status=str(response.status_code)).inc()
    return response


class OrderIn(BaseModel):
    product_id: str
    quantity: int = Field(1, ge=1, le=20)
    state: str
    zip: str | None = None


class BulkIn(BaseModel):
    n: int = Field(60, ge=1, le=500)
    regime: str = Field("normal", pattern="^(normal|drift)$")


class DeliverIn(BaseModel):
    slowdown: float = Field(1.0, ge=0.3, le=4.0)
    limit: int = Field(1000, ge=1, le=5000)


# ------------------------------------------------------------------ appel du modèle et ingestion (avec file d'attente de secours)

def predict(model_inputs):
    """POST /predict (liste). Retourne la réponse JSON, ou None si l'API du modèle est indisponible : la commande n'est PAS refusée."""
    try:
        r = requests.post(f"{API_URL}/predict", json=model_inputs, timeout=8)
        r.raise_for_status()
        return r.json()
    except Exception as exc:
        print(f"⚠️ API du modèle indisponible ({exc}) : date classique utilisée")
        M.model_fallback_total.inc()
        return None


def _spool_write(events):
    SPOOL.parent.mkdir(parents=True, exist_ok=True)
    with _spool_lock, SPOOL.open("a", encoding="utf-8") as f:
        for e in events:
            f.write(json.dumps({**e, "ingested_at": str(e["ingested_at"])}, ensure_ascii=False) + "\n")


def _spool_flush():
    """Rejoue les événements mis de côté quand le lakehouse était injoignable."""
    if not SPOOL.exists():
        return 0
    with _spool_lock:
        lines = [json.loads(l) for l in SPOOL.read_text(encoding="utf-8").splitlines() if l.strip()]
        if not lines:
            return 0
        bronze.ingest(CFG, lines)
        SPOOL.unlink()
    return len(lines)


def ingest(events):
    """Écrit au Bronze. Si SeaweedFS est injoignable, met de côté (disque) et retourne False — le client est servi quand même."""
    try:
        _spool_flush()
        bronze.ingest(CFG, events)
        _state["pending"] += len(events)
        M.events_total.labels(outcome="stored").inc(len(events))
        M.lakehouse_up.set(1)
        return True
    except Exception as exc:
        print(f"⚠️ Bronze injoignable ({type(exc).__name__}: {str(exc)[:500]}) : {len(events)} événement(s) mis de côté dans {SPOOL}")
        traceback.print_exc()
        _spool_write(events)
        M.events_total.labels(outcome="spooled").inc(len(events))
        M.lakehouse_up.set(0)
        return False


def _run_pipeline():
    t0 = time.perf_counter()
    rep = pl.run_pipeline(CFG, drift=DRIFT_ON, publish=True, api_url=API_URL, token=API_TOKEN)
    M.observe_run(rep, time.perf_counter() - t0)
    if rep["status"] in ("ok", "nothing_to_do"):
        _state["pending"] = 0
    return rep


def _maybe_run(background: BackgroundTasks):
    if BATCH_SIZE and _state["pending"] >= BATCH_SIZE and not pl.LOCK.locked():
        background.add_task(_run_pipeline)


# ------------------------------------------------------------------ routes

def s3_diagnostic():
    """Teste la connexion à SeaweedFS (bucket) et explique l'erreur la plus fréquente : « localhost » dans un conteneur."""
    endpoint = CFG.storage_options.get("AWS_ENDPOINT_URL", "")
    in_docker = Path("/.dockerenv").exists()
    out = {"lakehouse": CFG.base_uri, "endpoint": endpoint, "ok": False, "hint": None}
    try:
        out["ok"] = bool(store.ensure_bucket(CFG))
    except Exception as exc:
        out["error"] = f"{type(exc).__name__}: {str(exc)[:300]}"
        if in_docker and ("localhost" in endpoint or "127.0.0.1" in endpoint):
            out["hint"] = ("S3_ENDPOINT pointe vers localhost = ce conteneur lui-même. Mets le nom du service SeaweedFS, "
                           "ex. http://filer:8333, dans .env puis `docker compose up -d shop`.")
        else:
            out["hint"] = "Vérifie que le filer S3 tourne, que « shop » est sur son réseau, et les clés S3_ACCESS_KEY / S3_SECRET_KEY."
    return out


@asynccontextmanager
async def lifespan(_app: FastAPI):
    d = s3_diagnostic()
    M.lakehouse_up.set(1 if d["ok"] else 0)
    if d["ok"]:
        print(f"✅ SeaweedFS joint ({d['endpoint']}) : bucket prêt")
    else:
        print(f"⚠️ SeaweedFS injoignable ({d['endpoint']}) : {d.get('error')} — {d['hint']}")
    yield

app = FastAPI(title="Boutique démo Olist", version="1.0.0", lifespan=lifespan)


@app.get("/api/lakehouse/check")
def lakehouse_check():
    d = s3_diagnostic()
    M.lakehouse_up.set(1 if d["ok"] else 0)
    return d


@app.get("/metrics")
def metrics():
    """Métriques Prometheus (étape 12), scrapées par le job « olist-shop »."""
    return Response(M.exposition(), media_type="text/plain; version=0.0.4; charset=utf-8")


@app.get("/health")
def health():
    return {"status": "ok", "api_url": API_URL, "lakehouse": CFG.base_uri, "batch_size": BATCH_SIZE}


@app.get("/api/catalog")
def catalog():
    return CATALOG


@app.post("/api/orders")
def create_order(body: OrderIn, background: BackgroundTasks):
    try:
        order, model_input = O.build_order(CATALOG, body.product_id, body.quantity, body.state, body.zip)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    resp = predict([model_input])
    prediction = O.prediction_from_response(resp) if resp else None
    conf = O.confirmation(order, prediction)
    M.orders_total.labels(source="manual").inc()
    conf["stored"] = ingest([bronze.make_event("order_created", order["order_id"], {**order, "prediction": prediction})])
    _maybe_run(background)
    return conf


@app.post("/api/pipeline/run")
def run_pipeline_now():
    _spool_flush()
    return _run_pipeline()


@app.get("/api/pipeline/status")
def pipeline_status():
    try:
        st = pl.status(CFG)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"lakehouse injoignable : {exc}")
    st["spooled"] = SPOOL.exists()
    st["running"] = pl.LOCK.locked()
    st["auto_every"] = BATCH_SIZE
    return st


@app.post("/api/admin/bulk")
def bulk(body: BulkIn, background: BackgroundTasks):
    """Génère n commandes (régime normal ou « drift ») : une seule requête /predict, un seul append Bronze."""
    rng = np.random.default_rng()
    pairs = [O.random_order(CATALOG, rng, body.regime) for _ in range(body.n)]
    resp = predict([m for _, m in pairs])
    events = [bronze.make_event("order_created", o["order_id"], {**o, "prediction": O.prediction_from_response(resp, i) if resp else None})
              for i, (o, _) in enumerate(pairs)]
    M.orders_total.labels(source="bulk").inc(len(events))
    stored = ingest(events)
    _maybe_run(background)
    return {"created": len(events), "regime": body.regime, "model_available": bool(resp), "stored": stored}


@app.post("/api/admin/deliver")
def deliver(body: DeliverIn, background: BackgroundTasks):
    """SIMULE la livraison des commandes en cours (le temps réel est trop long pour une démo). slowdown > 1 = transporteur en retard."""
    _spool_flush()
    t0 = time.perf_counter()
    M.observe_run(pl.run_pipeline(CFG, drift=False), time.perf_counter() - t0)   # le Silver doit connaître les commandes récentes (dérive : au passage suivant)
    orders, preds = store.read(CFG, "silver", C.T_ORDERS), store.read(CFG, "silver", C.T_PREDICTIONS)
    if orders is None:
        return {"delivered": 0, "slowdown": body.slowdown}
    todo = orders[orders["order_status"] == "created"].merge(preds[["order_id", "predicted_days"]], on="order_id", how="left").head(body.limit)
    rng, events = np.random.default_rng(), []
    for r in todo.itertuples():
        base = r.predicted_days if r.predicted_days == r.predicted_days else (r.estimated_delivery_ts - r.purchase_ts).days
        days = O.simulate_delivery_days(base, body.slowdown, target_on_time=float(os.getenv('TARGET_ON_TIME', '0.85')), rng=rng)
        when = (r.purchase_ts + pd.Timedelta(days=days, hours=int(rng.integers(8, 20)))).strftime(O.FMT)
        events.append(bronze.make_event("order_delivered", r.order_id, {"order_id": r.order_id, "delivered_customer_ts": when, "simulated": True}))
    stored = ingest(events) if events else True
    _maybe_run(background)
    return {"delivered": len(events), "slowdown": body.slowdown, "stored": stored}


app.mount("/", StaticFiles(directory=HERE / "static", html=True), name="static")
