# Scénarios d'analyse

Généré le 2026-11-17 13:47. Tables gold lues : gold_ca_mois (v0), gold_ventes_canal_mois (v0), gold_livraison_etat_mois (v0), gold_categories_mois (v0), gold_satisfaction_mois (v0)

## S1 : Comment évolue le chiffre d'affaires mensuel ?

**Table gold** : `gold_ca_mois`

```sql
SELECT mois, ca_articles, nb_commandes, panier_moyen
FROM gold_ca_mois
WHERE mois BETWEEN '2017-01' AND '2018-08'
ORDER BY mois
```

**Résultat** (`output/scenarios/S1.csv`, `S1.png`)

```
   mois  ca_articles  nb_commandes  panier_moyen
2017-01    120098.27           787        152.60
2017-02    244959.35          1718        142.58
2017-03    368341.32          2617        140.75
2017-04    353842.98          2377        148.86
2017-05    503159.19          3640        138.23
2017-06    429916.61          3205        134.14
2017-07    492287.30          3946        124.76
2017-08    568245.79          4272        133.02
2017-09    621415.91          4227        147.01
2017-10    660179.62          4547        145.19
2017-11   1003862.14          7421        135.27
2017-12    742183.79          5618        132.11
2018-01    945456.29          7187        131.55
2018-02    837895.43          6624        126.49
2018-03    981051.06          7168        136.87
2018-04    993592.98          6919        143.60
2018-05    992871.75          6833        145.31
2018-06    863265.53          6145        140.48
2018-07    878044.27          6233        140.87
2018-08    848860.10          6421        132.20
```

**Interprétation (3 à 5 phrases)** : _à rédiger_

**Limite de l'analyse** : _à rédiger_

## S2 : Quelle est la croissance du CA d'un mois à l'autre ?

**Table gold** : `gold_ca_mois`

```sql
SELECT mois, ca_articles,
       round(100.0 * (ca_articles - lag(ca_articles) OVER (ORDER BY mois))
             / lag(ca_articles) OVER (ORDER BY mois), 1) AS croissance_pct
FROM gold_ca_mois
WHERE mois BETWEEN '2017-01' AND '2018-08'
ORDER BY mois
```

**Résultat** (`output/scenarios/S2.csv`, `S2.png`)

```
   mois  ca_articles  croissance_pct
2017-01    120098.27             NaN
2017-02    244959.35           104.0
2017-03    368341.32            50.4
2017-04    353842.98            -3.9
2017-05    503159.19            42.2
2017-06    429916.61           -14.6
2017-07    492287.30            14.5
2017-08    568245.79            15.4
2017-09    621415.91             9.4
2017-10    660179.62             6.2
2017-11   1003862.14            52.1
2017-12    742183.79           -26.1
2018-01    945456.29            27.4
2018-02    837895.43           -11.4
2018-03    981051.06            17.1
2018-04    993592.98             1.3
2018-05    992871.75            -0.1
2018-06    863265.53           -13.1
2018-07    878044.27             1.7
2018-08    848860.10            -3.3
```

**Interprétation (3 à 5 phrases)** : _à rédiger_

**Limite de l'analyse** : _à rédiger_

## S3 : Quelles catégories de produits portent le CA ?

**Table gold** : `gold_categories_mois`

```sql
SELECT category_en,
       sum(nb_articles) AS nb_articles,
       round(sum(ca_articles), 2) AS ca_articles,
       round(100.0 * sum(ca_articles) / sum(sum(ca_articles)) OVER (), 1) AS part_ca_pct
FROM gold_categories_mois
GROUP BY category_en
ORDER BY ca_articles DESC
LIMIT 10
```

**Résultat** (`output/scenarios/S3.csv`, `S3.png`)

```
          category_en  nb_articles  ca_articles  part_ca_pct
        health_beauty       9634.0   1255695.13          9.3
        watches_gifts       5970.0   1198185.21          8.9
       bed_bath_table      11097.0   1035964.06          7.7
       sports_leisure       8590.0    979740.92          7.3
computers_accessories       7781.0    904322.02          6.7
      furniture_decor       8298.0    727465.05          5.4
           housewares       6915.0    626825.80          4.6
           cool_stuff       3779.0    620770.49          4.6
                 auto       4204.0    586585.73          4.3
         garden_tools       4328.0    481009.94          3.6
```

**Interprétation (3 à 5 phrases)** : _à rédiger_

**Limite de l'analyse** : _à rédiger_

## S4 : Comment se répartissent les ventes par canal avant et après l'apparition de la colonne sales_channel ? (évolution de schéma)

**Table gold** : `gold_ventes_canal_mois`

```sql
WITH t AS (
  SELECT CASE WHEN mois < '2018-01' THEN 'avant 2018-01' ELSE 'depuis 2018-01' END AS periode,
         sales_channel, sum(nb_commandes) AS nb_commandes
  FROM gold_ventes_canal_mois
  GROUP BY 1, 2)
SELECT periode, sales_channel, nb_commandes,
       round(100.0 * nb_commandes / sum(nb_commandes) OVER (PARTITION BY periode), 1) AS part_pct
FROM t
ORDER BY periode, sales_channel
```

**Résultat** (`output/scenarios/S4.csv`, `S4.png`)

```
       periode sales_channel  nb_commandes  part_pct
 avant 2018-01 non_renseigne       44668.0     100.0
depuis 2018-01           app       17919.0      33.5
depuis 2018-01   marketplace       17788.0      33.2
depuis 2018-01           web       17824.0      33.3
```

**Interprétation (3 à 5 phrases)** : _à rédiger_

**Limite de l'analyse** : _à rédiger_

## S5 : Quels États ont les livraisons les plus lentes ?

**Table gold** : `gold_livraison_etat_mois`

```sql
SELECT customer_state,
       sum(nb_commandes_livrees) AS nb_commandes,
       round(sum(delai_moyen_jours * nb_commandes_livrees) / sum(nb_commandes_livrees), 1) AS delai_moyen_jours,
       round(sum(taux_retard_pct * nb_commandes_livrees) / sum(nb_commandes_livrees), 2) AS taux_retard_pct
FROM gold_livraison_etat_mois
WHERE customer_state IS NOT NULL
GROUP BY customer_state
HAVING sum(nb_commandes_livrees) >= 100
ORDER BY delai_moyen_jours DESC
LIMIT 10
```

**Résultat** (`output/scenarios/S5.csv`, `S5.png`)

```
customer_state  nb_commandes  delai_moyen_jours  taux_retard_pct
            AM         145.0               26.4             4.14
            AL         397.0               24.5            23.93
            PA         946.0               23.7            12.37
            SE         335.0               21.5            15.22
            MA         717.0               21.5            19.66
            CE        1279.0               21.2            15.32
            PB         517.0               20.4            11.02
            PI         476.0               19.4            15.97
            RO         243.0               19.3             2.88
            BA        3256.0               19.3            14.04
```

**Interprétation (3 à 5 phrases)** : _à rédiger_

**Limite de l'analyse** : _à rédiger_

## S6 : Un retard de livraison dégrade-t-il la satisfaction client ?

**Table gold** : `gold_satisfaction_mois`

```sql
SELECT CASE WHEN livre_en_retard THEN 'livré en retard' ELSE 'livré à l''heure' END AS livraison,
       sum(nb_commandes_notees) AS commandes,
       round(sum(note_moyenne * nb_commandes_notees) / sum(nb_commandes_notees), 2) AS note_moyenne,
       round(sum(pct_notes_1_2 * nb_commandes_notees) / sum(nb_commandes_notees), 1) AS pct_notes_1_2
FROM gold_satisfaction_mois
GROUP BY livre_en_retard
ORDER BY livre_en_retard
```

**Résultat** (`output/scenarios/S6.csv`, `S6.png`)

```
      livraison  commandes  note_moyenne  pct_notes_1_2
livré à l'heure    88163.0          4.29            9.2
livré en retard     7661.0          2.57           54.0
```

**Interprétation (3 à 5 phrases)** : _à rédiger_

**Limite de l'analyse** : _à rédiger_
