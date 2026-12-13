"""Métriques Prometheus de la boutique (étape 12) : GET /metrics. Registre dédié (pas de doublon si le module est rechargé).

Ce qu'on veut voir dans Grafana et alerter :
  - le trafic de la boutique (commandes) et le recours au repli quand l'API du modèle est tombée ;
  - SeaweedFS joignable ou non, commandes mises de côté (spool) en attente ;
  - le pipeline Bronze -> Silver -> Gold -> dérive : passages réussis / en erreur, durée, dernière réussite, recommandation de ré-entraînement."""
import time
from pathlib import Path

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest

REGISTRY = CollectorRegistry()

orders_total = Counter("shop_orders_total", "Commandes créées (source : manual = page web, bulk = génération de démo)", ["source"], registry=REGISTRY)
model_fallback_total = Counter("shop_model_fallback_total", "Commandes servies sans le modèle (API du modèle indisponible : date classique)", registry=REGISTRY)
events_total = Counter("shop_events_total", "Événements envoyés au Bronze (outcome : stored = écrit, spooled = mis de côté sur disque)", ["outcome"], registry=REGISTRY)
http_requests_total = Counter("shop_http_requests_total", "Requêtes HTTP de la boutique", ["method", "status"], registry=REGISTRY)
pipeline_runs_total = Counter("shop_pipeline_runs_total", "Passages du pipeline (status : ok, nothing_to_do, busy, error)", ["status"], registry=REGISTRY)
pipeline_duration_seconds = Histogram("shop_pipeline_duration_seconds", "Durée d'un passage complet du pipeline",
                                      buckets=(1, 2, 5, 10, 20, 30, 60, 120, 300), registry=REGISTRY)
pipeline_last_success_timestamp_seconds = Gauge("shop_pipeline_last_success_timestamp_seconds", "Date (epoch) du dernier passage réussi", registry=REGISTRY)
pipeline_events_last = Gauge("shop_pipeline_events_last", "Événements traités par le dernier passage", registry=REGISTRY)
pipeline_gold_rows = Gauge("shop_pipeline_gold_rows", "Lignes du Gold ML après le dernier passage", registry=REGISTRY)
pipeline_delivered_rows = Gauge("shop_pipeline_delivered_rows", "Commandes livrées (cible connue) dans le Gold", registry=REGISTRY)
pipeline_rejected_last = Gauge("shop_pipeline_rejected_last", "Événements mis en quarantaine par le dernier passage", registry=REGISTRY)
retrain_recommended = Gauge("shop_pipeline_retrain_recommended", "1 = la dérive mesurée par le pipeline recommande un ré-entraînement", registry=REGISTRY)
lakehouse_up = Gauge("shop_lakehouse_up", "1 = la dernière opération sur SeaweedFS a réussi, 0 = elle a échoué", registry=REGISTRY)
spool_events = Gauge("shop_spool_events", "Événements mis de côté sur disque, en attente de rejeu", registry=REGISTRY)
pending_events = Gauge("shop_pending_events", "Événements écrits au Bronze depuis le dernier passage du pipeline", registry=REGISTRY)
pipeline_running = Gauge("shop_pipeline_running", "1 = un passage du pipeline est en cours", registry=REGISTRY)


def bind(spool_path, pending_fn, running_fn):
    """Gauges calculées à chaque scrape (jamais périmées)."""
    def spooled():
        try:
            return float(sum(1 for line in Path(spool_path).read_text(encoding="utf-8").splitlines() if line.strip()))
        except OSError:
            return 0.0
    spool_events.set_function(spooled)
    pending_events.set_function(lambda: float(pending_fn()))
    pipeline_running.set_function(lambda: 1.0 if running_fn() else 0.0)


def observe_run(report, seconds):
    """À appeler avec le rapport de pipeline.run.run_pipeline : compte le passage et met à jour les jauges."""
    status = report.get("status", "error")
    pipeline_runs_total.labels(status=status).inc()
    if status == "busy":
        return
    pipeline_duration_seconds.observe(seconds)
    if status == "error":
        if _looks_like_storage_error(report.get("message", "")):
            lakehouse_up.set(0)
        return
    lakehouse_up.set(1)
    if status == "ok":
        pipeline_last_success_timestamp_seconds.set(time.time())
        pipeline_events_last.set(report.get("events", 0))
        pipeline_gold_rows.set(report.get("gold_rows", 0))
        pipeline_delivered_rows.set(report.get("delivered_rows", 0))
        pipeline_rejected_last.set(report.get("rejected", 0))
        retrain_recommended.set(1 if (report.get("drift") or {}).get("retrain_recommended") else 0)
    elif status == "nothing_to_do":
        pipeline_last_success_timestamp_seconds.set(time.time())


def _looks_like_storage_error(message):
    m = message.lower()
    return any(k in m for k in ("s3", "oserror", "connect", "timeout", "kernel error", "generic"))


def exposition():
    return generate_latest(REGISTRY)
