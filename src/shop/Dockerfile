# Boutique démo + pipeline Bronze/Silver/Gold + dérive.   Contexte de build = RACINE du dépôt :
#   docker build -f shop/Dockerfile -t olist-shop:1.0.0 .
# WITH_DRIFT=1 ajoute Evidently SOUS CONTRAINTE des versions de requirements-api.txt (pandas, numpy, scikit-learn, lightgbm ne bougent pas :
# le modèle pickle reste lisible). Si la résolution échoue, le build s'arrête : --build-arg WITH_DRIFT=0 puis `python -m pipeline.run` sur ton poste.
ARG PYTHON_VERSION=3.11
FROM python:${PYTHON_VERSION}-slim
ARG WITH_DRIFT=1
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements-api.txt requirements-shop.txt ./
RUN grep -E "^(numpy|pandas|scipy|scikit-learn|lightgbm|pyarrow|joblib|cloudpickle)==" requirements-api.txt > constraints.txt \
 && pip install -r requirements-api.txt -r requirements-shop.txt \
 && if [ "$WITH_DRIFT" = "1" ]; then pip install -c constraints.txt evidently; fi

COPY backend/src/ ./backend/src/
COPY src/feature_table.py ./src/
COPY jenkins/detect_drift.py ./jenkins/
COPY pipeline/ ./pipeline/
COPY shop/ ./shop/
# Montés au lancement (docker-compose) : data/ (référence du drift + zip_coords), artifacts/ (modèle, processeurs ; sorties du drift)

RUN useradd --create-home --uid 10001 shopuser && mkdir -p /app/shop_spool /app/artifacts && chown -R shopuser /app
USER shopuser
EXPOSE 8001
HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://localhost:8001/health', timeout=4).status == 200 else 1)"
# 1 worker : le verrou du pipeline et le compteur d'événements sont en mémoire du processus
CMD ["uvicorn", "shop.app:app", "--host", "0.0.0.0", "--port", "8001", "--workers", "1"]
