"""Étape 5 : scénarios d'analyse. Seule la couche gold est interrogée.

Sorties : output/scenarios/Sx.csv, Sx.png et docs/scenarios.md (squelette du livrable 2).
"""
from datetime import datetime
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from deltalake import DeltaTable

from config import S3, uri

OUT = Path("output/scenarios")
OUT.mkdir(parents=True, exist_ok=True)
Path("docs").mkdir(exist_ok=True)

con = duckdb.connect()
versions = {}
for t in ["gold_ca_mois", "gold_ventes_canal_mois", "gold_livraison_etat_mois",
          "gold_categories_mois", "gold_satisfaction_mois"]:
    dt = DeltaTable(uri("gold", t), storage_options=S3)
    con.register(t, dt.to_pyarrow_dataset())
    versions[t] = dt.version()


# ---------- graphiques ----------
def plot_s1(df, ax):
    ax.plot(df["mois"], df["ca_articles"], marker="o")
    ax.set_ylabel("CA articles (BRL)")
    ax.tick_params(axis="x", rotation=60)


def plot_s2(df, ax):
    d = df.dropna()
    ax.bar(d["mois"], d["croissance_pct"])
    ax.axhline(0, color="black", linewidth=0.8)
    ax.set_ylabel("Croissance vs mois précédent (%)")
    ax.tick_params(axis="x", rotation=60)


def plot_s3(df, ax):
    d = df.iloc[::-1]
    ax.barh(d["category_en"], d["ca_articles"])
    ax.set_xlabel("CA articles (BRL)")


def plot_s4(df, ax):
    df.pivot(index="sales_channel", columns="periode", values="part_pct").plot(kind="bar", ax=ax)
    ax.set_ylabel("Part des commandes (%)")
    ax.tick_params(axis="x", rotation=0)


def plot_s5(df, ax):
    d = df.iloc[::-1]
    ax.barh(d["customer_state"], d["delai_moyen_jours"])
    ax.set_xlabel("Délai moyen de livraison (jours)")


def plot_s6(df, ax):
    ax.bar(df["livraison"], df["note_moyenne"])
    ax.set_ylim(0, 5)
    ax.set_ylabel("Note moyenne (1 à 5)")


SCENARIOS = [
    ("S1", "Comment évolue le chiffre d'affaires mensuel ?", "gold_ca_mois", plot_s1, """
SELECT mois, ca_articles, nb_commandes, panier_moyen
FROM gold_ca_mois
WHERE mois BETWEEN '2017-01' AND '2018-08'
ORDER BY mois"""),

    ("S2", "Quelle est la croissance du CA d'un mois à l'autre ?", "gold_ca_mois", plot_s2, """
SELECT mois, ca_articles,
       round(100.0 * (ca_articles - lag(ca_articles) OVER (ORDER BY mois))
             / lag(ca_articles) OVER (ORDER BY mois), 1) AS croissance_pct
FROM gold_ca_mois
WHERE mois BETWEEN '2017-01' AND '2018-08'
ORDER BY mois"""),

    ("S3", "Quelles catégories de produits portent le CA ?", "gold_categories_mois", plot_s3, """
SELECT category_en,
       sum(nb_articles) AS nb_articles,
       round(sum(ca_articles), 2) AS ca_articles,
       round(100.0 * sum(ca_articles) / sum(sum(ca_articles)) OVER (), 1) AS part_ca_pct
FROM gold_categories_mois
GROUP BY category_en
ORDER BY ca_articles DESC
LIMIT 10"""),

    ("S4", "Comment se répartissent les ventes par canal avant et après l'apparition de la colonne "
           "sales_channel ? (évolution de schéma)", "gold_ventes_canal_mois", plot_s4, """
WITH t AS (
  SELECT CASE WHEN mois < '2018-01' THEN 'avant 2018-01' ELSE 'depuis 2018-01' END AS periode,
         sales_channel, sum(nb_commandes) AS nb_commandes
  FROM gold_ventes_canal_mois
  GROUP BY 1, 2)
SELECT periode, sales_channel, nb_commandes,
       round(100.0 * nb_commandes / sum(nb_commandes) OVER (PARTITION BY periode), 1) AS part_pct
FROM t
ORDER BY periode, sales_channel"""),

    ("S5", "Quels États ont les livraisons les plus lentes ?", "gold_livraison_etat_mois", plot_s5, """
SELECT customer_state,
       sum(nb_commandes_livrees) AS nb_commandes,
       round(sum(delai_moyen_jours * nb_commandes_livrees) / sum(nb_commandes_livrees), 1) AS delai_moyen_jours,
       round(sum(taux_retard_pct * nb_commandes_livrees) / sum(nb_commandes_livrees), 2) AS taux_retard_pct
FROM gold_livraison_etat_mois
WHERE customer_state IS NOT NULL
GROUP BY customer_state
HAVING sum(nb_commandes_livrees) >= 100
ORDER BY delai_moyen_jours DESC
LIMIT 10"""),

    ("S6", "Un retard de livraison dégrade-t-il la satisfaction client ?", "gold_satisfaction_mois", plot_s6, """
SELECT CASE WHEN livre_en_retard THEN 'livré en retard' ELSE 'livré à l''heure' END AS livraison,
       sum(nb_commandes_notees) AS commandes,
       round(sum(note_moyenne * nb_commandes_notees) / sum(nb_commandes_notees), 2) AS note_moyenne,
       round(sum(pct_notes_1_2 * nb_commandes_notees) / sum(nb_commandes_notees), 1) AS pct_notes_1_2
FROM gold_satisfaction_mois
GROUP BY livre_en_retard
ORDER BY livre_en_retard"""),
]

md = [f"# Scénarios d'analyse\n\nGénéré le {datetime.now():%Y-%m-%d %H:%M}. "
      f"Tables gold lues : " + ", ".join(f"{t} (v{v})" for t, v in versions.items()) + "\n"]

for sid, question, table, plot, sql in SCENARIOS:
    df = con.sql(sql).df()
    df.to_csv(OUT / f"{sid}.csv", index=False, encoding="utf-8-sig")
    fig, ax = plt.subplots(figsize=(9, 4.5))
    plot(df, ax)
    ax.set_title(f"{sid} : {question}", fontsize=10)
    fig.tight_layout()
    fig.savefig(OUT / f"{sid}.png", dpi=150)
    plt.close(fig)

    print(f"\n=== {sid} : {question} ===")
    print(df.to_string(index=False))
    md.append(f"## {sid} : {question}\n\n**Table gold** : `{table}`\n\n```sql{sql}\n```\n\n"
              f"**Résultat** (`output/scenarios/{sid}.csv`, `{sid}.png`)\n\n```\n{df.to_string(index=False)}\n```\n\n"
              f"**Interprétation (3 à 5 phrases)** : _à rédiger_\n\n**Limite de l'analyse** : _à rédiger_\n")

Path("docs/scenarios.md").write_text("\n".join(md), encoding="utf-8")
print("\nFichiers écrits dans output/scenarios/ et docs/scenarios.md")
