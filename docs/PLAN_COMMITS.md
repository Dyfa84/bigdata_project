# Plan de travail et de commits – Gr123

Équipe : **FARES Fady** (F) · **WILSON Benjamin** (B)
Rendu : **vendredi 11 décembre 2026** (rapport PDF par email + dépôt public)

## Sujet retenu

Catalogue USGS des séismes de magnitude ≥ 5 dans le monde, 2015–2024
(17 003 lignes, 3,1 Mo, domaine public).

Question : quels pays et zones concentrent les séismes M ≥ 5, quelle part est
superficielle (< 70 km, la plus destructrice), et l'activité annuelle est-elle
stable sur la décennie ?

Vérification indépendante : l'API `count` de l'USGS renvoie le nombre officiel
de séismes par année. On le compare à notre table gold.

## Architecture (médaillon sur le S3 d'Onyxia)

```text
s3://<ONYXIA_USER>/bigdata_project/
├── bronze/usgs/usgs_eq_m5_2015_2024.csv   # brut, tel que téléchargé
├── bronze/usgs/manifest.json              # URL, date, taille, sha256, nb lignes
├── silver/earthquakes/                    # Parquet nettoyé, partitionné par année
├── silver/quality_report/                 # règles qualité + nb de lignes touchées
├── gold/yearly_counts/                    # séismes par an (M5+, M6+, M7+)
├── gold/country_summary/                  # nb, % superficiels, mag moyenne/max par pays
└── verification/                          # comparaison gold vs DuckDB vs API USGS
```

| Étape | Script | Moteur | Responsable |
|---|---|---|---|
| 1. Ingestion bronze | `src/ingest.py` | Python + boto3 | F |
| 2. Nettoyage silver | `src/silver.py`, `src/region_rules.py` | PySpark | F |
| 3. Agrégats gold | `src/gold.py` | PySpark | B |
| 4. Job Kubernetes | `k8s/pipeline-job.yaml` | K8s Job | B |
| 5. Vérification | `src/verify.py` | DuckDB + API USGS | F |
| 6. Benchmark des alternatives | `src/benchmark.py` | pandas / DuckDB / Spark | B |

## Plan de commits

Règle : chacun commite **depuis sa propre machine et son propre compte GitHub**,
pour que les deux contributions soient visibles. Petits commits, messages
`type(scope): description`.

### Lundi 7 décembre
| # | Qui | Commit |
|---|---|---|
| 1 | F | `chore: initialize repository structure` ✅ |
| 2 | F | `docs: add team commit plan` ✅ |
| 3 | F | `feat(ingest): download USGS catalogue and upload raw CSV to S3 bronze` ✅ |
| 4 | F | `feat(silver): clean and normalize earthquakes with PySpark` ✅ |
| 5 | F | `feat(silver): data quality report with affected row counts` ✅ |
| 6 | F | `docs(readme): dataset, S3 layout and first reproduction steps` ✅ |
| 7 | B | `feat(gold): yearly counts and country summary tables` |
| 8 | B | `feat(k8s): Job manifest to run the pipeline in a pod` |

### Mardi 8 décembre
| # | Qui | Commit |
|---|---|---|
| 9 | F | `feat(verify): independent check of gold against DuckDB and the USGS count API` |
| 10 | F | `docs(evidence): 01–04 S3 bronze, ingest and silver execution traces` (exécution sur Onyxia) |
| 11 | B | `fix(gold): …` (corrections après la première exécution sur Onyxia) |
| 12 | B | `docs(evidence): 05–07 gold run, k8s job logs, S3 silver/gold contents` |

### Mercredi 9 décembre
| # | Qui | Commit |
|---|---|---|
| 13 | B | `feat(bench): measure pandas vs DuckDB vs Spark on silver step` |
| 14 | B | `docs: benchmark results (docs/benchmark.md)` |
| 15 | F | `docs(evidence): 08 verification report` |
| 16 | F | `docs(readme): complete reproduction procedure and restart methods` |

### Jeudi 10 décembre
| # | Qui | Commit |
|---|---|---|
| 17 | B | `docs: pipeline diagram (docs/pipeline.png)` |
| 18 | F | `docs: final results summary (docs/results.md)` |
| 19 | B + F | relecture finale, README ≤ 1 page, tag `v1.0` |

### Vendredi 11 décembre
Envoi de l'email avant la fin de journée :
`Big Data project - Gr123 - FARES Fady - WILSON Benjamin` + rapport PDF (≤ 4 pages).

## Tâches détaillées de Benjamin

### `src/gold.py` (commit 7)
- Lire `silver/earthquakes` (Parquet), argument `--base` comme les autres scripts
  (voir `src/common.py` : `get_spark()`, `log()`, `path()`).
- Écrire `gold/yearly_counts` : `year, n_m5, n_m6, n_m7, n_shallow, share_shallow`.
- Écrire `gold/country_summary` : `country, n_events, n_shallow, share_shallow,
  mean_mag, max_mag, first_event, last_event`, trié par `n_events` décroissant.
- Écrire `gold/depth_class` : `depth_class, n_events, mean_mag`.
- Afficher les 10 premières lignes de chaque table dans le log (preuve d'exécution).

### `k8s/pipeline-job.yaml` (commit 8)
- Job Kubernetes avec une image Python et Java (par ex. `inseefrlab/onyxia-jupyter-pyspark`).
- Clone du dépôt puis lancement de `ingest.py`, `silver.py` et `gold.py` à la suite.
- Identifiants S3 lus depuis un Secret (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
  `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT`) et `S3_BUCKET` en variable d'environnement.
- Capture : `kubectl get pods -n <namespace>`, puis `kubectl logs job/...`.

### `src/benchmark.py` (commit 13)
- Même transformation silver en pandas, DuckDB et Spark ; 5 exécutions chacun,
  temps médian et mémoire maximale.
- Les résultats vont dans le rapport, section « alternatives rejetées ».

## Captures d'écran (`evidence/`)

Chaque capture doit montrer **l'ID ou le namespace Onyxia** (`user-xxx`) **ainsi que
la date et l'heure**. Les scripts affichent `[UTC time][ns=…][host=…]` sur chaque
ligne de log pour cela ; gardez aussi l'horloge Windows visible.

| N° | Contenu | Qui |
|---|---|---|
| 01 | Bucket S3 : `bronze/usgs/` (fichier brut + manifest) | F |
| 02 | Log d'exécution de `ingest.py` | F |
| 03 | Log d'exécution de `silver.py` + rapport qualité | F |
| 04 | Bucket S3 : `silver/` | F |
| 05 | Log d'exécution de `gold.py` | B |
| 06 | `kubectl get pods` + `kubectl logs` du Job | B |
| 07 | Bucket S3 : `gold/` | B |
| 08 | Log de `verify.py` (tous les contrôles à OK) | F |
| 09 | Résultats du benchmark | B |

## Répartition du rapport (4 pages max)
- F : problématique, dataset et schéma, qualité des données, vérification.
- B : schéma du workflow, choix techniques et alternatives (benchmark), passage ×100.
- Ensemble : résultats et limites.
