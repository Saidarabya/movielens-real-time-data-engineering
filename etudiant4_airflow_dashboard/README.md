# Étudiant 4 : orchestration Airflow + tableau de bord Streamlit

Cette partie relie toutes les autres : Airflow exécute chaque nuit la chaîne
**Silver Hudi → ALS → Gold Hudi → contrôle qualité → export**, et Streamlit affiche les résultats.

```
 Kafka ─► Bronze ─► Silver (Hudi) ─► ALS (MLlib) ─► Gold (Hudi) ─► contrôle qualité ─► export Parquet ─► Streamlit
 (Ét. 1)  (Ét. 1)     (Ét. 2)          (Ét. 3)        (Ét. 2)        (08, Ét. 2)         (09, Ét. 4)       (Ét. 4)
                       └────────────── orchestré par le DAG dag_movielens_pipeline (Ét. 4) ──────────────┘
```

## Contenu du dossier

| Fichier | Rôle |
|---|---|
| `airflow/dags/dag_movielens_pipeline.py` | DAG quotidien (02h00) : toute la chaîne, paramètres ALS modifiables au déclenchement |
| `airflow/dags/dag_rafraichir_dashboard.py` | DAG manuel : republie le dashboard sans réentraîner |
| `airflow/dags/pipeline_utils.py` | Alerte d'échec, vérification des sources, journal des exécutions |
| `spark/09_export_dashboard.py` + `spark/serving.py` | Gold Hudi + agrégats Silver → Parquet plat (dossier `lakehouse/serving/dashboard`) |
| `dashboard/` | Application Streamlit (`app.py`, `data.py`), Dockerfile, thème |
| `docker-compose.yml`, `Dockerfile.airflow`, `.env.example` | postgres, Airflow (init, webserver, scheduler), dashboard |
| `scripts/make_demo_gold.py` | Export de démonstration (vrai ALS, sans Hudi/Kafka/Airflow) |
| `tests/` | Tests des DAG (Airflow) et du dashboard (Streamlit AppTest) |

Les jobs Spark 01 à 08 restent ceux de l'étudiante 2 (`etudiante2_hudi_airflow/spark/`) : le DAG les appelle, il ne les copie pas.

## Lancer avec Docker

```powershell
cd etudiant4_airflow_dashboard
copy .env.example .env
docker compose up --build -d
```

| Service | Adresse | Identifiants |
|---|---|---|
| Airflow | http://localhost:8088 | admin / admin |
| Dashboard | http://localhost:8501 | – |

Les DAG démarrent actifs : `dag_movielens_pipeline` se lance tout seul au premier démarrage (comptez plusieurs minutes,
le premier lancement télécharge le jar Hudi d'environ 100 Mo). Le dashboard affiche « Aucun export disponible » jusqu'à la fin de la tâche `export_dashboard`.
Pour relancer à la main : Airflow → `dag_movielens_pipeline` → **Trigger DAG w/ config** (on peut y changer `rank`, `max_iter`, `reg_param`, `alpha`).

Sous Linux : mettre `AIRFLOW_UID=$(id -u)` dans `.env` et `chmod -R 777 ../lakehouse ../reports` si Spark ne peut pas écrire.

## Lancer le dashboard seul (démonstration, sans Docker)

```powershell
pip install pyspark==3.5.3 -r dashboard/requirements.txt
python scripts/make_demo_gold.py          # ~2 min : 3 entraînements ALS réels sur data/ratings.csv
streamlit run dashboard/app.py
```

Un bandeau bleu « Données de démonstration » s'affiche tant que l'export ne vient pas du pipeline Hudi.
C'est aussi un plan B pour la soutenance si le pipeline complet pose problème.

## Le DAG `dag_movielens_pipeline`

```
verifier_sources → silver (silver_movies → silver_ratings → compaction_hudi)
                 → entrainement_als → tables_gold → controle_qualite → export_dashboard → journaliser_execution
```

- **verifier_sources** : échoue immédiatement, sans relance, si `ratings.csv` est absent (ou la zone Bronze vide).
- **controle_qualite** est une *porte* : si les données ou la RMSE (seuil `RMSE_MAX`) sont mauvaises, la tâche échoue, `export_dashboard` ne s'exécute pas,
  le dashboard garde le dernier export valide et l'alerte est écrite dans `reports/alerts.log` (visible dans l'onglet « Modèle & pipeline »).
- `max_active_runs=1` et `catchup=False` : jamais deux exécutions en parallèle ni de rattrapage massif.
- L'export est publié de façon atomique (`LATEST` change en dernier) : le dashboard ne lit jamais de données à moitié écrites.

## Le dashboard

- **Recommandations** : choisir un utilisateur (ou « Au hasard ») et une humeur → top 10, score ALS, profil (genres préférés, films les mieux notés).
- **Films** : indicateurs globaux, palmarès pondéré, genres, répartition des notes, recherche.
- **Modèle & pipeline** : historique de RMSE contre le seuil, contrôles qualité, alertes Airflow, dernières exécutions.
- **Bouton « Recharger les données »** : vide les caches, relit le dernier export et répond par une notification (nouvel export chargé / déjà à jour / aucun export). Le dashboard vérifie aussi seul toutes les 30 s si Airflow a publié un nouvel export.
- Bandeaux automatiques : export plus vieux que 36 h, dernier contrôle qualité en échec, données de démonstration.

## Vérifications effectuées

- `pytest tests/test_dags.py` (avec Airflow 2.9.3) : les 2 DAG s'importent, ordre des tâches, export après qualité, pas de relance sur la qualité.
- `airflow dags test` avec des jobs factices : enchaînement complet, paramètres ALS transmis, journal écrit ; en cas d'échec qualité, l'export est bien sauté et l'alerte écrite.
- `make_demo_gold.py` sur le vrai `ratings.csv` (100 836 notes) puis `pytest tests/test_dashboard.py` (4 tests) et captures du dashboard.
- **Non testé ici** : `docker compose up` et l'exécution de `09_export_dashboard.py` sur de vraies tables Hudi (pas de Docker ni d'accès à Maven dans mon environnement). À valider chez vous : voir « Limites ».

## Limites et points à voir avec l'équipe

1. **Gold attendu par le cahier des charges** : « top 10 par utilisateur ». La table de l'étudiante 2, `reco_par_mood`, donne un top 10 *par humeur* (6 listes). La vue « Toutes humeurs » du dashboard classe les films recommandés par score ALS : ce n'est pas exactement le top 10 ALS pur. Pour l'avoir, ajouter une table `gold/reco_top10` dans `07_als_reco_gold.py` ; je peux adapter l'export.
2. **Bronze / Kafka** : tant que l'étudiant 1 ne remplit pas la zone Bronze, le DAG lit les CSV (`SILVER_SOURCE=csv`). Passer à `bronze` (et `STORAGE_MODE=s3` avec MinIO) quand c'est prêt.
3. **Deux jeux de DAG** : `etudiante2_hudi_airflow/airflow/dags/` contient trois DAG indépendants (01h, 02h, 03h) qui font presque la même chose. Mon compose ne charge que les miens ; à trancher en équipe pour éviter une double exécution.
4. **Ports** : Airflow 8088 (et non 8080/8081, déjà pris par l'interface Spark).
5. **Docker Compose commun** : ce compose est autonome. Pour l'unique `docker compose up` final, fusionner ses services avec ceux de `docker/docker-compose.yml` (Kafka, Spark) et MinIO.

## Questions probables à la soutenance

- **Pourquoi exporter vers Parquet au lieu de lire Hudi depuis Streamlit ?** Hudi demande Spark pour une lecture cohérente ; Streamlit doit rester léger. L'export est une couche de service : petit, plat, lu par DuckDB en quelques millisecondes.
- **Pourquoi `controle_qualite` sans relance et avant l'export ?** Un contrôle qui échoue ne se répare pas en le rejouant ; et publier des données douteuses est pire que d'afficher celles de la veille.
- **Que se passe-t-il si une tâche échoue ?** Relance automatique (1 fois, sauf sources et qualité), puis callback `alert_failure` → `reports/alerts.log` → alerte dans le dashboard.
- **Pourquoi un export versionné avec `LATEST` ?** Publication atomique : le dashboard voit l'ancien ou le nouvel export, jamais un état intermédiaire.
- **Comment le réentraînement est-il piloté ?** Planification `0 2 * * *` ; paramètres ALS modifiables à chaque déclenchement manuel ; l'historique de RMSE est suivi dans le dashboard.
