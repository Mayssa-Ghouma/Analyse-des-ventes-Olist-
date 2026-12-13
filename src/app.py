"""Interface du lakehouse Olist : pilotage, catalogue, lignage, historique, qualité, dashboard Superset, infrastructure.

Lancement : streamlit run src/app.py   (puis http://localhost:8501)
"""
import functools
import os
from datetime import datetime, timezone
from importlib import metadata
from pathlib import Path

import boto3
import duckdb
import pandas as pd
import plotly.express as px
import requests
import streamlit as st
import streamlit.components.v1 as components
from botocore.config import Config
from deltalake import DeltaTable

from config import BUCKET, S3, uri

st.set_page_config(page_title="Lakehouse Olist", page_icon="🗄️", layout="wide",
                   initial_sidebar_state="expanded")

PALETTE = ["#1565C0", "#00897B", "#F9A825", "#8E24AA", "#E53935", "#546E7A", "#43A047", "#FB8C00"]
LAYER_COLORS = {"bronze": "#C77D3A", "silver": "#8D9BA5", "gold": "#E0A800", "meta": "#5E9E6E", "lab": "#B0BEC5"}
OP_COLORS = {"WRITE": "#1565C0", "MERGE": "#8E24AA", "DELETE": "#E53935", "ADD CONSTRAINT": "#F9A825",
             "VACUUM START": "#546E7A", "VACUUM END": "#546E7A", "OPTIMIZE": "#00897B"}
px.defaults.template = "plotly_white"
px.defaults.color_discrete_sequence = PALETTE

st.markdown("""
<style>
.block-container {padding-top: 2rem; max-width: 1400px;}
.hero {background: linear-gradient(120deg, #0D2B45 0%, #1565C0 100%); padding: 22px 28px;
       border-radius: 16px; margin-bottom: 20px;}
.hero h1 {color: #fff; margin: 0; font-size: 1.7rem; font-weight: 700;}
.hero p {color: #D6E4F2; margin: 6px 0 0 0; font-size: .95rem;}
[data-testid="stMetric"] {background: #fff; border: 1px solid #E3E8EF; border-radius: 12px;
       padding: 14px 18px; box-shadow: 0 1px 3px rgba(16,24,40,.06);}
[data-testid="stMetricLabel"] {color: #5B6B7B;}
[data-testid="stMetricValue"] {color: #0D2B45; font-weight: 700;}
.card {background: #fff; border: 1px solid #E3E8EF; border-radius: 12px; padding: 16px 18px;
       box-shadow: 0 1px 3px rgba(16,24,40,.06); height: 100%;}
.card .big {font-size: 1.5rem; font-weight: 700; color: #0D2B45; margin-top: 8px;}
.card .muted {color: #5B6B7B; font-size: .85rem;}
.chip {display: inline-block; padding: 2px 12px; border-radius: 999px; font-size: .75rem;
       font-weight: 700; color: #fff; letter-spacing: .04em;}
.stTabs [data-baseweb="tab"] {font-weight: 600;}
div[data-testid="stDataFrame"] {border: 1px solid #E3E8EF; border-radius: 10px;}
footer {visibility: hidden;}
</style>
""", unsafe_allow_html=True)


# ---------- utilitaires ----------
def safe(fn):
    """Isole chaque page : une erreur n'empêche pas les autres de fonctionner."""
    @functools.wraps(fn)
    def wrapper():
        try:
            fn()
        except Exception as ex:
            st.error(f"Impossible d'afficher cette page : {type(ex).__name__} - {ex}")
            st.exception(ex)
    return wrapper


def hero(title, subtitle, icon=""):
    st.markdown(f'<div class="hero"><h1>{icon} {title}</h1><p>{subtitle}</p></div>', unsafe_allow_html=True)


def chip(text, color):
    return f'<span class="chip" style="background:{color}">{text}</span>'


def fmt(n):
    return f"{int(n):,}".replace(",", " ")


def fig_style(fig, h=380):
    fig.update_layout(height=h, margin=dict(l=10, r=10, t=55, b=10), legend_title_text="", title_font_size=16)
    return fig


def ver(pkg):
    try:
        return metadata.version(pkg)
    except Exception:
        return "?"


# ---------- accès aux données ----------
@st.cache_data(ttl=60, show_spinner=False)
def read_table(layer, name):
    return DeltaTable(uri(layer, name), storage_options=S3).to_pyarrow_table().to_pandas()


@st.cache_data(ttl=60, show_spinner=False)
def preview(layer, name, version=None, n=200):
    dt = DeltaTable(uri(layer, name), version=version, storage_options=S3)
    con = duckdb.connect()
    con.register("t", dt.to_pyarrow_dataset())
    return con.sql(f"SELECT * FROM t LIMIT {n}").df(), con.sql("SELECT count(*) FROM t").fetchall()[0][0]


@st.cache_data(ttl=120, show_spinner=False)
def storage_stats():
    s3 = boto3.client("s3", endpoint_url=S3["AWS_ENDPOINT_URL"], aws_access_key_id=S3["AWS_ACCESS_KEY_ID"],
                      aws_secret_access_key=S3["AWS_SECRET_ACCESS_KEY"], region_name=S3["AWS_REGION"],
                      config=Config(s3={"addressing_style": "path"}))
    rows = []
    for layer in ["bronze", "silver", "gold", "meta", "lab"]:
        n = size = nlog = 0
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"{layer}/"):
            for o in page.get("Contents", []):
                n += 1
                size += o["Size"]
                nlog += "/_delta_log/" in o["Key"]
        rows.append({"couche": layer, "objets": n, "dont_journal_delta": nlog, "taille_mo": round(size / 1e6, 1)})
    return pd.DataFrame(rows)


@st.cache_data(ttl=5, show_spinner=False)
def cluster_status():
    try:
        status = requests.get("http://localhost:9333/dir/status", timeout=2).json()
    except Exception:
        return None, []
    try:
        nodes = [{"noeud": n.get("Url"), "volumes": n.get("Volumes"), "max": n.get("Max"), "libres": n.get("Free")}
                 for dc in status["Topology"]["DataCenters"] for rack in dc["Racks"] for n in rack["DataNodes"]]
    except Exception:
        nodes = []
    return status, nodes


def superset_url():
    base = os.getenv("SUPERSET_URL", "http://localhost:8088").rstrip("/")
    dash = os.getenv("SUPERSET_DASHBOARD", "").strip()
    return f"{base}/superset/dashboard/{dash}/" if dash else f"{base}/dashboard/list/"


ARCH_DOT = """
digraph G { rankdir=LR; node [shape=box, style="rounded,filled", fontname=Helvetica];
  src  [label="Olist (CSV)\\nlots mensuels", fillcolor="#eeeeee"];
  land [label="Atterrissage\\n(data/batches)", fillcolor="#dddddd"];
  subgraph cluster_s3 { label="SeaweedFS (S3) : 1 master, 2 volumes, 1 filer"; style=dashed;
    bronze [label="Bronze\\nbrut + lignage", fillcolor="#C77D3A"];
    silver [label="Silver\\nnettoyé, quarantaine", fillcolor="#8D9BA5"];
    gold   [label="Gold\\nagrégats métier", fillcolor="#E0A800"];
    meta   [label="Meta\\nqualité · lignage · catalogue · effacements", fillcolor="#5E9E6E"]; }
  duck [label="DuckDB (SQL)", fillcolor="#fff59d"];
  ui   [label="Streamlit · Superset", fillcolor="#90caf9"];
  src -> land -> bronze -> silver -> gold -> duck -> ui;
  bronze -> meta [style=dotted]; silver -> meta [style=dotted]; gold -> meta [style=dotted];
}
"""


# ---------- 1. Vue d'ensemble ----------
@safe
def page_overview():
    hero("Data Lakehouse Olist", "Architecture médaillon · Delta Lake · SeaweedFS · DuckDB · Superset", "🗄️")
    cat, sl, gl = read_table("meta", "catalog"), read_table("meta", "silver_log"), read_table("meta", "gold_log")
    status, nodes = cluster_status()
    tr = sl[sl.batch_id != "reference"]


    st.write("")
    cols = st.columns(4)
    for col, layer in zip(cols, ["bronze", "silver", "gold", "meta"]):
        sub = cat[cat.layer == layer]
        col.markdown(f'<div class="card">{chip(layer.upper(), LAYER_COLORS[layer])}'
                     f'<div class="big">{len(sub)} tables</div>'
                     f'<div class="muted">{fmt(sub.nb_lignes.sum())} lignes · {sub.taille_mo.fillna(0).sum():.0f} Mo</div></div>',
                     unsafe_allow_html=True)

    st.write("")
    h = st.columns(3)
    if status:
        h[0].success(f"Cluster SeaweedFS en ligne · {len(nodes) or '?'} volume(s)")
    else:
        h[0].warning("Cluster SeaweedFS injoignable (localhost:9333)")
    h[1].info(f"Couche gold : version v{int(gl.gold_version.max())}")
    h[2].info(f"{int(tr.rows_quarantined.sum())} ligne(s) en quarantaine")

    t1, t2, t3 = st.tabs(["Architecture", "Volumes par lot", "Tables par couche"])
    with t1:
        st.graphviz_chart(ARCH_DOT)
    with t2:
        ing = read_table("meta", "ingestion_log")
        ing = ing[ing.batch_id != "reference"].sort_values("batch_id")
        st.plotly_chart(fig_style(px.bar(ing, x="batch_id", y="rows_read", color="table_name",
                                         title="Lignes ingérées en bronze, par lot et par table"), 420))
    with t3:
        d = cat[cat.layer != "meta"].sort_values("nb_lignes")
        st.plotly_chart(fig_style(px.bar(d, x="nb_lignes", y="table_name", color="layer", orientation="h", log_x=True,
                                         color_discrete_map=LAYER_COLORS, title="Lignes par table (échelle log)"), 560))


# ---------- 2. Dashboard analytique ----------
def native_dashboard():
    ca = read_table("gold", "gold_ca_mois").sort_values("mois")
    months = sorted(ca.mois.unique())
    default = ("2017-01", "2018-08") if "2017-01" in months and "2018-08" in months else (months[0], months[-1])
    a, b = st.select_slider("Période", options=months, value=default)
    ca = ca[(ca.mois >= a) & (ca.mois <= b)].copy()
    k = st.columns(4)
    k[0].metric("CA articles (BRL)", fmt(ca.ca_articles.sum()))
    k[1].metric("Commandes", fmt(ca.nb_commandes.sum()))
    k[2].metric("Panier moyen (BRL)", f"{ca.ca_articles.sum() / ca.nb_commandes.sum():.1f}")
    k[3].metric("Frais de port (BRL)", fmt(ca.frais_port.sum()))
    c1, c2 = st.columns(2)
    c1.plotly_chart(fig_style(px.line(ca, x="mois", y="ca_articles", markers=True, title="CA mensuel")))
    ca["croissance_pct"] = ca.ca_articles.pct_change() * 100
    c2.plotly_chart(fig_style(px.bar(ca, x="mois", y="croissance_pct", title="Croissance vs mois précédent (%)")))

    cat = read_table("gold", "gold_categories_mois")
    cat = cat[(cat.mois >= a) & (cat.mois <= b)].groupby("category_en", as_index=False).ca_articles.sum()
    top = cat.sort_values("ca_articles", ascending=False).head(10).iloc[::-1]
    canal = read_table("gold", "gold_ventes_canal_mois")
    canal = canal[(canal.mois >= a) & (canal.mois <= b)]
    c3, c4 = st.columns(2)
    c3.plotly_chart(fig_style(px.bar(top, x="ca_articles", y="category_en", orientation="h", title="Top 10 catégories")))
    c4.plotly_chart(fig_style(px.bar(canal.sort_values("mois"), x="mois", y="nb_commandes", color="sales_channel",
                                     title="Commandes par canal (évolution de schéma en 2018-01)")))

    liv = read_table("gold", "gold_livraison_etat_mois")
    liv = liv[(liv.mois >= a) & (liv.mois <= b) & liv.customer_state.notna()].copy()
    liv["d"] = liv.delai_moyen_jours * liv.nb_commandes_livrees
    liv["r"] = liv.taux_retard_pct * liv.nb_commandes_livrees
    g = liv.groupby("customer_state").agg(n=("nb_commandes_livrees", "sum"), d=("d", "sum"), r=("r", "sum"))
    g = g[g.n >= 100]
    g["délai moyen (jours)"] = g.d / g.n
    g = g.sort_values("délai moyen (jours)", ascending=False).head(15).reset_index().iloc[::-1]
    sat = read_table("gold", "gold_satisfaction_mois")
    sat = sat[(sat.mois >= a) & (sat.mois <= b)].copy()
    sat["s"] = sat.note_moyenne * sat.nb_commandes_notees
    s = sat.groupby("livre_en_retard").agg(n=("nb_commandes_notees", "sum"), s=("s", "sum")).reset_index()
    s["note moyenne"] = s.s / s.n
    s["livraison"] = s.livre_en_retard.map({True: "en retard", False: "à l'heure"})
    c5, c6 = st.columns(2)
    c5.plotly_chart(fig_style(px.bar(g, x="délai moyen (jours)", y="customer_state", orientation="h",
                                     title="États aux livraisons les plus lentes")))
    c6.plotly_chart(fig_style(px.bar(s, x="livraison", y="note moyenne", range_y=[0, 5], color="livraison",
                                     color_discrete_map={"en retard": "#E53935", "à l'heure": "#43A047"},
                                     title="Satisfaction selon la livraison")))


def superset_tab():
    url = superset_url()
    c1, c2 = st.columns([2, 1])
    with c1:
        st.markdown("#### Dashboard analytique Superset")
        st.link_button("Ouvrir le dashboard dans Superset ↗", url, type="primary")
    with c2:
        exp = Path("export/lakehouse.duckdb")
        if exp.exists():
            st.metric("Dernier export des données", datetime.fromtimestamp(exp.stat().st_mtime).strftime("%d/%m/%Y %H:%M"))
    st.divider()
    


@safe
def page_dashboards():
    hero("Dashboard analytique", "Indicateurs métier calculés à partir de la couche gold")
    t1, t2 = st.tabs(["Superset", "Aperçu rapide (natif)"])
    with t1:
        superset_tab()



# ---------- 3. Catalogue ----------
@safe
def page_catalog():
    hero("Catalogue des tables", "Généré automatiquement à partir des métadonnées Delta")
    cat, cols = read_table("meta", "catalog"), read_table("meta", "catalog_columns")
    c1, c2 = st.columns([3, 2])
    q = c1.text_input("Rechercher", placeholder="table, description ou colonne (ex. price, customer, mois…)")
    layers = c2.multiselect("Couches", ["bronze", "silver", "gold", "meta"], default=["bronze", "silver", "gold", "meta"])
    sub = cat[cat.layer.isin(layers)]
    if q:
        ql = q.lower()
        hc = cols[cols.column_name.str.lower().str.contains(ql, regex=False)]
        hits = set(zip(hc.layer, hc.table_name))
        mask = sub.apply(lambda r: ql in r.table_name.lower() or ql in str(r.description).lower()
                         or (r.layer, r.table_name) in hits, axis=1)
        sub = sub[mask]
    st.caption(f"{len(sub)} table(s)")
    st.dataframe(sub[["layer", "table_name", "description", "delta_version", "nb_lignes", "nb_fichiers",
                      "taille_mo", "taux_rejet_pct", "contraintes"]], hide_index=True,
                 column_config={"layer": "Couche", "table_name": "Table",
                                "description": st.column_config.TextColumn("Description", width="large"),
                                "delta_version": st.column_config.NumberColumn("Version", format="%d"),
                                "nb_lignes": st.column_config.NumberColumn("Lignes", format="%d"),
                                "nb_fichiers": st.column_config.NumberColumn("Fichiers", format="%d"),
                                "taille_mo": st.column_config.NumberColumn("Taille (Mo)", format="%.1f"),
                                "taux_rejet_pct": st.column_config.NumberColumn("Rejet (%)", format="%.3f"),
                                "contraintes": "Contraintes"})
    st.download_button("Télécharger le catalogue (CSV)", sub.to_csv(index=False).encode("utf-8-sig"),
                       "catalogue_tables.csv", "text/csv")
    if sub.empty:
        st.info("Aucune table ne correspond à la recherche.")
        return
    st.divider()
    sel = st.selectbox("Détail d'une table", [f"{r.layer}.{r.table_name}" for r in sub.itertuples()])
    layer, name = sel.split(".", 1)
    row = cat[(cat.layer == layer) & (cat.table_name == name)].iloc[0]
    t1, t2, t3 = st.tabs(["Fiche", "Colonnes", "Aperçu des données"])
    with t1:
        st.markdown(f"{chip(layer.upper(), LAYER_COLORS[layer])} &nbsp; **{name}**", unsafe_allow_html=True)
        st.write(row.description)
        m = st.columns(4)
        m[0].metric("Version", f"v{int(row.delta_version)}")
        m[1].metric("Lignes", fmt(row.nb_lignes))
        m[2].metric("Fichiers", fmt(row.nb_fichiers))
        m[3].metric("Colonnes", fmt(row.nb_colonnes))
        st.markdown(f"**Emplacement** : `{row.uri}`")
        if row.partitions:
            st.markdown(f"**Partitions** : {row.partitions}")
        if row.contraintes:
            st.markdown(f"**Contraintes** : {row.contraintes}")
        st.markdown(f"**Dernière opération** : {row.derniere_operation} "
                    f"({pd.Timestamp(row.derniere_maj).strftime('%d/%m/%Y %H:%M')} UTC)")
    with t2:
        st.dataframe(cols[(cols.layer == layer) & (cols.table_name == name)]
                     [["position", "column_name", "data_type", "nullable"]], hide_index=True)
    with t3:
        df, n = preview(layer, name)
        st.caption(f"{fmt(n)} lignes au total, 200 premières affichées")
        st.dataframe(df)


# ---------- 4. Lignage ----------
def lineage_graph(e, gold_table, mois, gv):
    last = e[(e.relation == "aggregate") & (e.target_table == gold_table) & (e.batch_id == mois) & (e.target_version == gv)]
    out = ['digraph L { rankdir=LR; node [shape=box, style="rounded,filled", fontname=Helvetica, fontsize=10];']
    g = f"gold.{gold_table}\\nv{gv} · {mois}"
    out.append(f'"{g}" [fillcolor="#E0A800"];')
    for r in last.itertuples():
        dep, v = r.source_table, int(r.source_version)
        s = f"silver.{dep}\\nv{v}"
        out.append(f'"{s}" [fillcolor="#8D9BA5"]; "{s}" -> "{g}";')
        if dep.startswith("dim_"):
            c = e[(e.relation == "transform") & (e.target_table == dep) & (e.batch_id == "reference") & (e.target_version <= v)]
        else:
            c = e[(e.relation == "transform") & (e.target_table == dep)
                  & (e.batch_id.str.startswith(mois)) & (e.target_version <= v)]
        for x in c.itertuples():
            b = f"bronze.{x.source_table}\\nv{int(x.source_version)} · lot {x.batch_id}"
            out.append(f'"{b}" [fillcolor="#C77D3A"]; "{b}" -> "{s}";')
            f = e[(e.relation == "ingestion") & (e.target_table == x.source_table) & (e.batch_id == x.batch_id)]
            if len(f):
                fn = f.source_table.iloc[0]
                out.append(f'"{fn}" [fillcolor="#eeeeee"]; "{fn}" -> "{b}";')
    out.append("}")
    return "\n".join(out)


@safe
def page_lineage():
    hero("Lignage", "D'où vient ce chiffre ? Remontez du gold jusqu'au fichier CSV")
    e = read_table("meta", "lineage_log")
    counts = e.groupby("relation").size().to_dict()
    c = st.columns(3)
    c[0].metric("Fichier → bronze", fmt(counts.get("ingestion", 0)))
    c[1].metric("Bronze → silver", fmt(counts.get("transform", 0)))
    c[2].metric("Silver → gold", fmt(counts.get("aggregate", 0)))
    t1, t2 = st.tabs(["Remonter un chiffre gold", "Tous les liens"])
    with t1:
        agg = e[e.relation == "aggregate"]
        s1, s2, s3 = st.columns([2, 3, 1])
        gt = s1.selectbox("Table gold", sorted(agg.target_table.unique()))
        months = sorted(agg[agg.target_table == gt].batch_id.unique())
        mois = s2.select_slider("Mois", options=months, value="2018-03" if "2018-03" in months else months[-1])
        vers = sorted(int(v) for v in agg[(agg.target_table == gt) & (agg.batch_id == mois)].target_version.unique())
        gv = s3.selectbox("Version", vers, index=len(vers) - 1)
        st.markdown(" ".join([chip("Fichier CSV", "#9E9E9E"), chip("Bronze", LAYER_COLORS["bronze"]),
                              chip("Silver", LAYER_COLORS["silver"]), chip("Gold", LAYER_COLORS["gold"])]),
                    unsafe_allow_html=True)
        st.graphviz_chart(lineage_graph(e, gt, mois, gv))
        st.caption("De gauche à droite : fichier CSV → bronze (version) → silver (version) → gold (version).")
    with t2:
        st.dataframe(e, hide_index=True)


# ---------- 5. Historique et time travel ----------
@safe
def page_history():
    hero("Historique et voyage dans le temps", "Journal des transactions Delta et relecture des anciennes versions")
    cat = read_table("meta", "catalog")
    c1, c2 = st.columns([2, 3])
    layer = c1.radio("Couche", ["bronze", "silver", "gold", "meta"], horizontal=True, index=1)
    name = c2.selectbox("Table", cat[cat.layer == layer].table_name.tolist())
    dt = DeltaTable(uri(layer, name), storage_options=S3)
    rows = [{"version": h.get("version"), "operation": h.get("operation"),
             "horodatage_utc": datetime.fromtimestamp(h["timestamp"] / 1000, tz=timezone.utc),
             "paramètres": str(h.get("operationParameters") or {})[:150],
             "métriques": str(h.get("operationMetrics") or {})[:200]} for h in dt.history()]
    hdf = pd.DataFrame(rows).sort_values("version")
    m = st.columns(3)
    m[0].metric("Versions", len(hdf))
    m[1].metric("Opérations distinctes", hdf.operation.nunique())
    m[2].metric("Dernière modification", hdf.horodatage_utc.max().strftime("%d/%m/%Y %H:%M"))
    t1, t2 = st.tabs(["Journal des transactions", "Time travel"])
    with t1:
        st.plotly_chart(fig_style(px.scatter(hdf, x="horodatage_utc", y="version", color="operation",
                                             color_discrete_map=OP_COLORS, hover_data=["paramètres"],
                                             title=f"Versions de {layer}.{name}")))
        st.dataframe(hdf, hide_index=True)
        st.download_button("Télécharger l'historique (CSV)", hdf.to_csv(index=False).encode("utf-8-sig"),
                           f"historique_{layer}_{name}.csv", "text/csv")
    with t2:
        cur = dt.version()
        v = st.slider("Version à relire", 0, cur, cur) if cur > 0 else 0
        try:
            df, n = preview(layer, name, version=v)
            _, n_cur = preview(layer, name)
            a, b = st.columns(2)
            a.metric(f"Lignes en version {v}", fmt(n))
            b.metric(f"Lignes en version courante ({cur})", fmt(n_cur), delta=int(n_cur - n))
            st.dataframe(df)
        except Exception as ex:
            st.error(f"Version {v} illisible ({type(ex).__name__}) : fichiers peut-être supprimés par VACUUM.")


# ---------- 6. Qualité et RGPD ----------
@safe
def page_quality():
    hero("Qualité des données et RGPD", "Règles, quarantaine et registre des effacements")
    ql, sl = read_table("meta", "quality_log"), read_table("meta", "silver_log")
    tr = sl[sl.batch_id != "reference"]
    m = st.columns(4)
    m[0].metric("Lignes contrôlées", fmt(tr.rows_in.sum()))
    m[1].metric("Conservées en silver", fmt(tr.rows_ok.sum()))
    m[2].metric("En quarantaine", fmt(tr.rows_quarantined.sum()))
    m[3].metric("Doublons supprimés", fmt(tr.rows_deduped.sum()))
    t1, t2, t3, t4 = st.tabs(["Règles", "Par lot", "Quarantaine", "Effacements RGPD"])
    with t1:
        agg = ql.groupby(["table_name", "rule_id", "rule_desc"], as_index=False).agg(
            controlees=("rows_checked", "sum"), violations=("rows_violating", "sum"))
        agg["taux_violation_pct"] = (100 * agg.violations / agg.controlees).round(4)
        only = st.toggle("Afficher seulement les règles avec violations", value=True)
        st.dataframe(agg[agg.violations > 0] if only else agg, hide_index=True,
                     column_config={"controlees": st.column_config.NumberColumn("Contrôlées", format="%d"),
                                    "violations": st.column_config.NumberColumn("Violations", format="%d"),
                                    "taux_violation_pct": st.column_config.NumberColumn("Taux (%)", format="%.4f")})
        flow = (tr.groupby("table_name")[["rows_ok", "rows_quarantined", "rows_deduped"]].sum()
                .reset_index().melt(id_vars="table_name"))
        st.plotly_chart(fig_style(px.bar(flow, x="table_name", y="value", color="variable", log_y=True,
                                         title="Silver : lignes conservées, en quarantaine, doublons (échelle log)")))
    with t2:
        t = st.selectbox("Table", sorted(ql.table_name.unique()))
        q = ql[(ql.table_name == t) & (ql.rows_violating > 0)]
        if len(q):
            st.plotly_chart(fig_style(px.bar(q.sort_values("batch_id"), x="batch_id", y="rows_violating",
                                             color="rule_id", title=f"Violations par lot : {t}")))
        else:
            st.info("Aucune violation pour cette table.")
    with t3:
        st.dataframe(read_table("silver", "quarantine"), hide_index=True)
    with t4:
        try:
            st.dataframe(read_table("meta", "erasure_registry"), hide_index=True)
            st.caption("Le registre ne conserve qu'un hash de la personne, jamais la donnée effacée.")
        except Exception:
            st.info("Aucun effacement enregistré pour l'instant.")


# ---------- 7. Infrastructure ----------
@safe
def page_infra():
    hero("Infrastructure", "Cluster SeaweedFS et espace occupé par couche", "🖥️")
    auto = st.toggle("Actualisation automatique toutes les 10 s", value=False)

    @st.fragment(run_every=10 if auto else None)
    def live():
        status, nodes = cluster_status()
        st.caption(f"Dernière lecture : {datetime.now().strftime('%H:%M:%S')}")
        if status is None:
            st.warning("Master injoignable sur localhost:9333. Le cluster est-il démarré ?")
        elif nodes:
            st.success(f"Master en ligne · {len(nodes)} volume server(s)")
            st.dataframe(pd.DataFrame(nodes), hide_index=True)
        else:
            st.success("Master en ligne")
            st.json(status)

    live()
    st.subheader("Espace occupé par couche")
    stats = storage_stats()
    c1, c2 = st.columns([1, 1])
    c1.dataframe(stats, hide_index=True)
    c2.plotly_chart(fig_style(px.bar(stats, x="couche", y="taille_mo", color="couche", color_discrete_map=LAYER_COLORS,
                                     title="Taille (Mo)"), 300))
    st.caption("Chaque donnée est répliquée sur les deux volumes (réplication 001) : l'espace disque réel est double.")




# ---------- navigation ----------
nav = st.navigation({
    "Pilotage": [st.Page(page_overview, title="Vue d'ensemble", default=True),
                 st.Page(page_dashboards, title="Dashboard analytique")],
    "Données": [st.Page(page_catalog, title="Catalogue"),
                st.Page(page_lineage, title="Lignage"),
                st.Page(page_history, title="Historique et time travel")],
    "Gouvernance": [st.Page(page_quality, title="Qualité et RGPD")],
    "Plateforme": [st.Page(page_infra, title="Infrastructure")],
})
with st.sidebar:
    st.divider()
    if st.button("🔄 Rafraîchir les données"):
        st.cache_data.clear()
        st.rerun()
    st.caption(f"Bucket S3 : {BUCKET}")
nav.run()
