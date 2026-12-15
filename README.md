# 🗄️ Data Lakehouse Olist

![Delta Lake](https://img.shields.io/badge/Delta%20Lake-1.6.6-00ADD4)
![DuckDB](https://img.shields.io/badge/DuckDB-2.0.0-FFF000?logoColor=black)
![SeaweedFS](https://img.shields.io/badge/SeaweedFS-4.48-2E8B57)
![Apache Arrow](https://img.shields.io/badge/PyArrow-26.0.1-D22128)
![Python](https://img.shields.io/badge/Python-3.11--3.13-3776AB?logo=python&logoColor=white)
![Superset](https://img.shields.io/badge/Apache%20Superset-BI-20A6C9)

> Architecture médaillon (bronze, silver, gold) sur **SeaweedFS**, **Delta Lake** et **DuckDB**, appliquée aux données de la plateforme e-commerce brésilienne **Olist**, avec une extension **Machine Learning** qui prédit la date de livraison.

**Réalisé par :** Mayssa Ghouma et Mariam Gargouri · Projet I3 Data Engineering

---

## Sommaire

1. [Contexte et problématique](#1-contexte-et-problématique)
2. [Architecture](#2-architecture)
3. [Données](#3-données)
4. [Pipeline bronze, silver, gold](#4-pipeline-bronze--silver--gold)
5. [Scénarios d'analyse](#5-scénarios-danalyse)
6. [Tableaux de bord Apache Superset](#6-tableaux-de-bord-apache-superset)
7. [Les six démonstrations lakehouse](#7-les-six-démonstrations-lakehouse)
8. [Extension Machine Learning](#8-extension-machine-learning--prédire-la-date-de-livraison)
9. [Gouvernance](#9-gouvernance)
10. [Structure du dépôt](#10-structure-du-dépôt)
11. [Installation et exécution](#11-installation-et-exécution)
12. [Limites et pistes d'amélioration](#12-limites-et-pistes-damélioration)
13. [Références](#13-références)

---

## 1. Contexte et problématique

Olist est une plateforme e-commerce brésilienne : des vendeurs indépendants y vendent leurs produits et expédient via des transporteurs partenaires. Les données sont livrées sous forme de **fichiers CSV bruts**, sans historique ni contrôle qualité, ce qui rend le pilotage de l'activité peu fiable. Un lakehouse apporte fiabilité, historisation et gouvernance.

**Problématique :** *comment exploiter les données d'Olist au sein d'une architecture lakehouse fiable, évolutive et historisée, afin de produire des indicateurs utiles au pilotage commercial et opérationnel ?*

| Thème | Question métier |
|---|---|
| Chiffre d'affaires | Comment le CA évolue-t-il dans le temps ? |
| Produits | Quelles catégories de produits se vendent le mieux ? |
| Livraison | Quels sont les délais et la performance de livraison ? |
| Satisfaction | Quel est le niveau de satisfaction des clients ? |
| Régions | Quelles régions se distinguent par leur activité ? |

---

## 2. Architecture

![Architecture du lakehouse](docs/img/02_architecture.png)

| Brique | Outil (version) | Rôle |
|---|---|---|
| Stockage objet | **SeaweedFS 4.48** (Docker, API S3) | Stocke les fichiers Parquet et les journaux de transactions |
| Format de table | **Delta Lake** (`deltalake` 1.6.6, delta-rs) | ACID, MERGE, time travel, contraintes, évolution de schéma |
| Moteur SQL | **DuckDB 2.0.0** | Transformations et analyses en SQL |
| Échange en mémoire | **Apache Arrow** (PyArrow 26.0.1) | Pont entre Delta et DuckDB |
| BI | **Apache Superset** | Tableaux de bord branchés sur la couche gold |
| Interface | **Streamlit** | Catalogue, versions, lignage, qualité, infrastructure |

**Pourquoi ces choix ?**

- **Delta Lake** : transactions ACID sur des fichiers Parquet ouverts, MERGE, time travel et contraintes, indispensables aux six démonstrations.
- **DuckDB** : embarqué, en colonnes, il lit les tables Delta via Arrow. Il tient sur un portable de 8 Go, sans Java ni serveur (alternative légère à Spark).
- **SeaweedFS** : reproduit les conditions du cloud (API S3) sans compte cloud. L'édition communautaire de MinIO ne publie plus d'images Docker depuis octobre 2025.
- **Partition par mois (`_batch_id`)** : le lot mensuel est l'unité d'arrivée et de correction, et le gold ne recalcule que le mois touché.

---

## 3. Données

Jeu de données public **[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)** : environ **100 000 commandes** passées entre **2016 et 2018** sur plusieurs places de marché brésiliennes (licence CC BY-NC-SA 4.0, voir la page Kaggle).

- **9 fichiers CSV** : commandes, articles, paiements, clients, vendeurs, produits, avis, géolocalisation et traduction des catégories (dossier `data/landing/`).
- **Lots mensuels** : les 5 tables transactionnelles sont découpées par mois d'achat (`data/batches/`) ; les 4 tables de référence sont chargées une fois (`data/reference/`).
- **Évolution de schéma simulée** : la colonne `sales_channel` apparaît à partir de **2018-01**.
- **Dictionnaire des données** : [`docs/dictionnaire_donnees.csv`](docs/dictionnaire_donnees.csv) (53 colonnes documentées). Volumes par lot : [`docs/volumes_lots.csv`](docs/volumes_lots.csv).

---

## 4. Pipeline bronze → silver → gold

![Pipeline médaillon](docs/img/03_pipeline_medaillon.png)

| Couche | Contenu | Particularités |
|---|---|---|
| **Bronze** | Données brutes + colonnes de lignage `_source_file`, `_ingested_at`, `_batch_id` | Partition par lot, ingestion idempotente, `schema_mode="merge"` |
| **Silver** | Types, clé technique `_row_key`, dédoublonnage, règles qualité | **MERGE** incrémental, table de **quarantaine**, 3 dimensions de référence |
| **Gold** | 5 tables d'agrégats métier | Recalcul **partition par partition** (overwrite avec prédicat) |

Tables gold : `gold_ca_mois`, `gold_categories_mois`, `gold_livraison_etat_mois`, `gold_satisfaction_mois`, `gold_ventes_canal_mois`.

### Qualité des données

![Règles de qualité](docs/img/04_regles_qualite.png)

**26 règles** de qualité sur 5 tables (clés non nulles, montants positifs, clés étrangères, cohérence des dates, doublons). Les lignes invalides vont en quarantaine avec la règle violée : **3 violations** seulement (0,0029 %), toutes sur `P3 : moyen de paiement connu`. Détail : [`docs/qualite_par_regle.csv`](docs/qualite_par_regle.csv).

---

## 5. Scénarios d'analyse

Les requêtes SQL, résultats et interprétations sont dans [`docs/scenarios.md`](docs/scenarios.md) ; les données brutes des graphiques dans `output/scenarios/`.

### S1 · Évolution du chiffre d'affaires mensuel
![S1](docs/img/scenario_S1.png)

Le CA monte presque sans interruption en 2017, de 0,12 M à 0,66 M de réais, puis atteint un pic d'environ 1,00 M en novembre 2017. Il se stabilise ensuite entre 0,85 et 0,99 M sur 2018.

### S2 · Croissance d'un mois à l'autre
![S2](docs/img/scenario_S2.png)

La croissance est très forte au début de 2017, puis se calme. Novembre 2017 affiche +52 %, suivi de la plus forte baisse, −26 % en décembre.

### S3 · Catégories qui portent le CA
![S3](docs/img/scenario_S3.png)

Trois catégories dominent : `health_beauty` (≈ 1,26 M), `watches_gifts` (1,20 M) et `bed_bath_table` (1,04 M). Le CA reste réparti sur plusieurs catégories.

### S4 · Ventes par canal et évolution de schéma
![S4](docs/img/scenario_S4.png)

Avant 2018-01, 100 % des commandes sont « non_renseigne » car `sales_channel` n'existait pas. Depuis, les ventes se répartissent en trois tiers (app, marketplace, web) d'environ 33 % chacun (canal simulé).

### S5 · États aux livraisons les plus lentes
![S5](docs/img/scenario_S5.png)

Les plus lents : AM (≈ 26,4 jours), AL (24,5) et PA (23,7). Les dix États les plus lents sont surtout au Nord et au Nord-Est.

### S6 · Effet du retard sur la satisfaction
![S6](docs/img/scenario_S6.png)

Livrée à l'heure, une commande obtient une note moyenne d'environ **4,29**, contre **2,57** en retard : un écart de plus de 1,7 point. C'est ce constat qui motive l'extension ML (section 8).

---

## 6. Tableaux de bord Apache Superset

Superset est déployé en conteneur et connecté en SQL (DuckDB) aux tables gold : **Tables Gold → Connexion SQL → Dataset → Charts → Dashboard**.

![Superset](docs/img/06_superset.png)

---

## 7. Les six démonstrations lakehouse

Les sorties complètes sont dans [`docs/demos/`](docs/demos/).

### Démo 1 · Évolution de schéma
`sales_channel` apparaît entre la version 14 (11 colonnes) et la version 15 (12 colonnes) de `bronze.orders`. Sans autorisation, Delta refuse l'écriture ; avec `schema_mode="merge"`, la colonne est ajoutée. Les lots antérieurs restent à **NULL** (la donnée n'existait pas) plutôt qu'à 0 ou « inconnu ».

![Évolution de schéma](docs/img/07_demo1_schema.png)

### Démo 2 · Correction par MERGE et audit par time travel
Un lot de corrections (50 prix corrigés de 10 %, 3 articles ajoutés) passe par bronze puis silver (MERGE : 50 mises à jour, 3 insertions). Le CA gold de mars 2018 passe de 981 051,06 à 980 643,72 (**−407,34**).

![MERGE](docs/img/08_demo2_merge.png)
![Audit](docs/img/09_demo2_audit.png)
![Lignage gold](docs/img/10_demo2_lineage_gold.png)

### Démo 3 · Droit à l'effacement (RGPD, art. 17)
Nous effaçons le client qui a passé le plus de commandes (17 commandes) en trois temps : **DELETE logique** (encore lisible par time travel), **VACUUM physique** (fichiers supprimés, ancienne version illisible) puis **purge des CSV sources** et inscription au registre des effacements, sans donnée personnelle.

![DELETE](docs/img/11_demo3_rgpd_delete.png)
![VACUUM](docs/img/12_demo3_rgpd_vacuum.png)
![Purge CSV](docs/img/13_demo3_rgpd_csv.png)

> **Limite :** un commit sur 28 du `_delta_log` garde une trace de l'identifiant (statistiques min/max).

### Démo 4 · Contrainte CHECK et atomicité
On ajoute `price >= 0` sur `silver.order_items`, puis on écrit un lot de 2 lignes (5,00 valide, −3,00 invalide). Delta refuse **tout le lot** : la table reste à 112 653 lignes, version 26, sans nouveau commit. La ligne valide n'est pas écrite non plus : c'est l'**atomicité**.

![Contrainte](docs/img/14_demo4_contrainte.png)

### Démo 5 · Historique d'une table
Le journal de `silver.order_items` compte 30 versions : création (v0), MERGE (v1 à v25), contrainte (v26), effacement RGPD (v27), VACUUM (v28-v29).

![Historique](docs/img/15_demo5_historique.png)
![Historique dans l'interface](docs/img/16_demo5_historique_site.png)

### Démo 6 · Optimisation (compactage et Z-order)
Sur 100 micro-lots de géolocalisation (1 000 163 lignes), le compactage passe de 100 à 50 fichiers, puis le Z-order à 37 fichiers avec seulement 2 fichiers candidats pour la requête testée.

![Optimisation](docs/img/17_demo6_optimisation_schema.png)
![Mesures](docs/img/18_demo6_optimisation_mesures.png)

---

## 8. Extension Machine Learning : prédire la date de livraison

**Objectif.** Le scénario S6 montre qu'un retard fait chuter la note de 4,29 à 2,57. Nous prédisons donc le **délai de livraison** (régression) dès la commande, pour annoncer au client une date réaliste et améliorer sa satisfaction.

### Table gold dédiée au ML
La table `gold_ml_delai_livraison` est construite avec DuckDB à partir des tables silver : une ligne par commande livrée (**96 455 commandes**, **33 variables explicatives**, cible `delivery_days`). Les variables sont toutes connues à l'achat (anti-fuite) : distance client-vendeur, États, catégorie, poids et volume, calendrier, délai promis, etc.

![Table gold ML](docs/img/19_ml_table_gold.png)

### Pipeline d'entraînement et de suivi

![Pipeline ML](docs/img/20_ml_pipeline.png)

1. **Exploration** (notebook `01_eda`), **prétraitement** (`02_preprocessing`), **modélisation** (`03_modeling`), **suivi MLflow** (`04_mlflow_tracking`), dans [`src/ML/notebooks/`](src/ML/notebooks/).
2. Comparaison de baselines (médiane, délai promis par Olist), Ridge, Random Forest et **LightGBM** (fonctions de perte L1, Huber et log, réglage par `RandomizedSearchCV`, pondération par récence).
3. Modèle retenu et enregistré dans le **Model Registry MLflow** : `LightGBM_tuned_recent`.

| Indicateur | Valeur |
|---|---|
| MAE de validation | 4,29 jours |
| **MAE sur le test** | **3,67 jours** (contre 5,55 pour la médiane du train) |
| **Promesse calibrée** (estimation + marge de 5,4 jours) | **95,6 %** des commandes livrées dans le délai annoncé |
| Version du registre | v1 |

Le suivi des expériences est consultable sur [DagsHub / MLflow](https://dagshub.com/Mayssa-Ghouma/olist-mlops.mlflow/).

### Démonstration de bout en bout
Le client passe commande dans une **boutique de démonstration** ([`src/shop/`](src/shop/), FastAPI) qui appelle l'API du modèle et affiche « commande confirmée, livrée le … ». L'événement atterrit dans le bronze, puis traverse silver, gold ML et un contrôle de dérive.

![Démonstration](docs/img/21_demo_site.png)

---

## 9. Gouvernance

- **Catalogue des tables** (29 tables : 9 bronze, 9 silver, 5 gold, 6 méta) : [`docs/catalogue_tables.md`](docs/catalogue_tables.md) et [`docs/catalogue_colonnes.csv`](docs/catalogue_colonnes.csv), générés par lecture des schémas et versions Delta.
- **Journal de qualité** : une ligne par règle et par lot.
- **Journal de lignage** : quelle version de quelle table a produit quelle version.
- **Registre des effacements RGPD** : demande, date, base légale, hash, sans donnée personnelle.
- **Interface Streamlit** (`src/app.py`) : vue d'ensemble, catalogue, lignage, historique et time travel, qualité, infrastructure.

---

## 10. Structure du dépôt

```text
.
├── Dockerfile               # Superset + duckdb-engine (extensions httpfs et delta)
├── docker-compose.yml       # SeaweedFS (master, 2 volumes, filer S3) + Superset
├── requirements.txt
├── data/
│   ├── landing/             # 9 CSV Olist bruts
│   ├── batches/             # lots mensuels des 5 tables transactionnelles
│   └── reference/           # tables de référence
├── src/
│   ├── config.py            # lecture du .env et URI S3
│   ├── 00_create_bucket.py  # création du bucket
│   ├── 01b_data_dictionary.py
│   ├── bronze/              # 02_bronze.py, 02b_check_bronze.py
│   ├── silver/              # 03_silver.py, 03b_check_silver.py
│   ├── gold/                # 04_gold.py, 04b_check_gold.py
│   ├── analyse/             # 05_scenarios.py (S1 à S6)
│   ├── app.py               # interface Streamlit
│   ├── ML/                  # table gold ML, notebooks, export
│   └── shop/                # boutique de démonstration (FastAPI)
├── docs/                    # catalogue, dictionnaire, qualité, démos, images
└── output/                  # CSV et graphiques des scénarios
```

---

## 11. Installation et exécution

**Prérequis :** Python 3.11 à 3.13, Docker et Docker Compose, Git.

### 1. Cloner et installer

```bash
git clone https://github.com/Mayssa-Ghouma/Analyse-des-ventes-Olist-.git
cd Analyse-des-ventes-Olist-
python -m venv .venv
```

Activation : `source .venv/bin/activate` (Linux/macOS) ou `.venv\Scripts\Activate.ps1` (Windows).

```bash
pip install -r requirements.txt
```

### 2. Configurer l'accès S3

Créez un fichier **`.env`** à la racine (jamais versionné) :

```env
S3_ENDPOINT=http://localhost:8333
AWS_ACCESS_KEY_ID=lakehouse
AWS_SECRET_ACCESS_KEY=changez_moi
BUCKET=lakehouse
```

Créez un fichier **`s3.json`** avec les mêmes clés (utilisé par SeaweedFS) :

```json
{
  "identities": [
    {
      "name": "admin",
      "credentials": [{ "accessKey": "lakehouse", "secretKey": "changez_moi" }],
      "actions": ["Admin", "Read", "Write", "List", "Tagging"]
    }
  ]
}
```

### 3. Démarrer SeaweedFS (et Superset)

```bash
docker compose up -d
```

### 4. Exécuter le pipeline

Les scripts importent `config.py` du dossier `src/` : définissez `PYTHONPATH`.

**Linux / macOS**
```bash
export PYTHONPATH=src
python src/00_create_bucket.py
python src/bronze/02_bronze.py
python src/silver/03_silver.py
python src/gold/04_gold.py
python src/analyse/05_scenarios.py
```

**Windows (PowerShell)**
```powershell
$env:PYTHONPATH="src"
python src\00_create_bucket.py
python src\bronze\02_bronze.py
python src\silver\03_silver.py
python src\gold\04_gold.py
python src\analyse\05_scenarios.py
```

Les scripts `*b_check_*.py` vérifient chaque couche. Le pipeline est **incrémental** : relancer un script ne traite que les nouveaux lots.

### 5. Ouvrir les interfaces

| Interface | Commande | Adresse |
|---|---|---|
| Streamlit (catalogue, lignage, historique, qualité) | `streamlit run src/app.py` | http://localhost:8501 |
| Apache Superset | déjà lancé par Docker | http://localhost:8088 |
| API S3 SeaweedFS | déjà lancé par Docker | http://localhost:8333 |

Premier lancement de Superset : créez un administrateur avec `docker exec -it olist-superset superset fab create-admin`, puis `superset db upgrade` et `superset init`.

---

## 12. Limites et pistes d'amélioration

| Limite | Piste |
|---|---|
| **Volume** : environ 100 000 commandes, mais 1 M de lignes de géolocalisation ; charger une table entière peut saturer 8 Go | Lecture par dataset et par lots, compactage ; Spark ou cluster au-delà |
| **Concurrence d'écriture** : un seul écrivain à la fois | Catalogue avec verrouillage, orchestrateur qui sérialise les écritures |
| **Sécurité** : HTTP sans chiffrement, clé S3 unique | TLS, clés par utilisateur, droits par bucket |
| **Coût du VACUUM** : il efface aussi l'historique des tables touchées | Ne vacuumer que les tables concernées, fixer une rétention |
| **Traces résiduelles** dans le `_delta_log` après effacement | Pseudonymiser en amont, réécrire ou purger le journal |

---

## 13. Références

- Armbrust et al. (2020), *Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores*, PVLDB 13(12).
- Armbrust, Ghodsi, Xin, Zaharia (2021), *Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics*, CIDR 2021.
- Règlement (UE) 2016/679 (RGPD), article 17 : droit à l'effacement.
- Documentation : [Delta Lake](https://delta.io), [delta-rs](https://delta-io.github.io/delta-rs/), [DuckDB](https://duckdb.org), [Apache Arrow](https://arrow.apache.org), [SeaweedFS](https://github.com/seaweedfs/seaweedfs).
