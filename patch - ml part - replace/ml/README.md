# AgriData

Squelette d'un projet Big Data réalisé en binôme sur 10 jours. L'objectif est de recommander chaque jour, à horizon 24 h, les parcelles à irriguer.

Architecture cible : Kappa et médaillon (Bronze, Silver, Gold), avec Kafka, Spark Structured Streaming, Delta Lake, qualité, orchestration, MLflow, BI et gouvernance. La publication Kafka, le rejeu historique, Bronze/Silver/Gold (avec cube `GROUP BY CUBE`), la pseudonymisation RGPD et le DAG Airflow sont en place; le flux NiFi météo reste à importer et connecter (en attendant, `publish_weather.py` publie la météo dans le topic `meteo`).

## Démarrage local

1. Générer `.env` une seule fois avec `powershell -ExecutionPolicy Bypass -File .\scripts\generate-dev-secrets.ps1`. Le script refuse d'écraser un `.env` existant; ce fichier est ignoré par Git. Il génère aussi `PSEUDO_SALT`, le sel de pseudonymisation des exploitants. Si tu as déjà un `.env`, ajoute-y `PSEUDO_SALT=<chaîne aléatoire>` (voir `.env.example`). Les interfaces sont publiées sur `127.0.0.1` uniquement.
2. Démarrer les profils nécessaires, par exemple :

   ```powershell
   docker compose --profile core --profile ingest --profile lake --profile orchestration up -d --build
   ```

Profils disponibles : `core`, `ingest`, `lake`, `orchestration`, `bi` et `gov`. Les services sont reliés au réseau Docker `agridata`; les ports publiés restent accessibles uniquement depuis la machine locale.

Le profil `lake` démarre le consommateur Spark Bronze. Pour lancer Airflow, ajouter `--profile orchestration`; son DAG quotidien attend Bronze, exécute Silver avec Great Expectations, puis actualise Gold.

Le profil `ingest` enchaîne, sans refaire ce qui existe déjà : téléchargement de la météo réelle (si absente), génération des parcelles, simulation de neuf mois de mesures **pilotées par cette météo** (108 parcelles, 2 capteurs, un pas de 15 minutes, ~5,7 millions de lignes triées par date, avec valeurs aberrantes, doublons et pannes), publication de la météo puis de l'historique dans Kafka, enfin un flux temps réel (un pas toutes les `SIMULATOR_LIVE_INTERVAL_SECONDS` secondes). Au redémarrage, le replay est ignoré si les topics contiennent déjà des messages (pas de doublons dans Kafka). Pour tout régénérer, supprimer `data/raw/capteurs-history.csv` et `data/raw/parcelles.csv`, et `docker compose down -v` pour vider Kafka.

Topics créés par `kafka-init` : `capteurs` (6 partitions) et `meteo` (3), rétention illimitée pour permettre le rejeu Kappa.

### Silver, Gold et rejeu

Silver est **incrémental** : il lit Bronze en flux (checkpoint) et ne traite que les nouveaux événements. Gold est reconstruit à chaque exécution (petite table).

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/silver.py
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/gold.py
```

**Démonstration du rejeu** (cahier des charges, section 5) : modifier une règle de `spark/jobs/transforms.py` (par exemple le seuil de température dans `validate_measurements`), puis recalculer Silver et Gold depuis Bronze :

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/silver.py --full-refresh
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/gold.py
```

Pour rejouer aussi Bronze depuis Kafka : arrêter `spark-bronze`, supprimer `data/delta/bronze` et `data/delta/checkpoints`, puis redémarrer `spark-bronze` (`startingOffsets=earliest`).

Règle de fraîcheur : le retard (ingestion - mesure) doit rester sous 30 minutes **pour le flux temps réel**. Le rejeu de l'historique, publié bien après la date des mesures, en est exempté (sinon toutes les données historiques seraient rejetées).

Rapports de qualité : `data/reports/quality/silver-validation.html` (lisible) et `silver-summary.json` (utilisé par le contrôle qualité du DAG, qui bloque Gold si plus de 10 % des mesures sont rejetées).

### Machine learning : recommandation d'irrigation à J+1

Une fois Gold construit (profils `lake` et `orchestration` pour MLflow sur <http://localhost:5000>) :

```powershell
docker compose build spark
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/features.py
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/train.py
```

`features.py` lit `gold/daily_parcel` et écrit `gold/ml_features` (cible `irrigate_next_day`, lags, fenêtres glissantes, météo de J+1 jouant le rôle de prévision). `train.py` entraîne un GBT MLlib avec un découpage temporel, le compare à la règle « humidité minimale du jour sous le seuil », logge métriques et modèle dans MLflow et écrit `gold/irrigation_recommendations` (probabilité et rang par parcelle pour le lendemain du dernier jour). Options : `--model rf`, `--no-forecast`, `--exclude var1,var2`, `--threshold`, `--no-mlflow`.

Sans Docker ni Delta, sur l'export `data/sample/gold_daily.csv` :

```bash
python spark/jobs/features.py --input-format csv --format parquet --gold-daily data/sample/gold_daily.csv --output /tmp/ml/features
python spark/jobs/train.py --format parquet --features /tmp/ml/features --recommendations /tmp/ml/recs --model-path /tmp/ml/model --no-mlflow
```

### RGPD

L'exploitant n'existe en clair que dans `data/raw/parcelles.csv`. Silver et Gold ne contiennent que `exploitant_id`, un pseudonyme SHA-256 salé; la position exacte des parcelles n'est pas reprise dans le lac. Effacement d'un exploitant :

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/gdpr_erase.py --exploitant "Nom Exact 03" --dry-run
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/gdpr_erase.py --exploitant "Nom Exact 03" --vacuum
```

Sans `--vacuum`, le « time travel » Delta conserve les anciennes versions; avec, elles sont supprimées physiquement.

Contrats Kafka : `capteurs` (`sensor_id`, `parcel_id`, `ts`, `soil_moisture`, `soil_temp`, `irrigation_mm`, `schema_version=2`) et `meteo` (`zone`, `ts`, `temp`, `rain`, `radiation`, `et0`). `irrigation_mm` est une valeur simulée, pas une mesure de terrain. Le flux NiFi météo n'est pas encore connecté au topic `meteo`; `simulator/publish_weather.py` publie la même donnée en attendant.

## Configuration des zones et cultures

Les fichiers `config/zones.csv` (`zone,lat,lon,climat`) et `config/cultures.csv` (`culture,seuil_humidite,eau_besoin_mm_jour`) contiennent maintenant un jeu de démonstration pour l'Espagne : trois zones climatiques et le blé, le maïs, l'olivier et la vigne.

Les seuils d'humidité sont exprimés en pourcentage et les besoins en eau en mm/jour. Ces valeurs sont indicatives, non calibrées selon le sol, le stade de croissance ou les capteurs, et ne doivent pas servir seules à une décision d'irrigation réelle. Remplace-les par des paramètres validés localement avant tout usage opérationnel.

Pour télécharger l'historique météorologique de chaque zone :

```powershell
python -m pip install -r .\requirements.txt
python .\download_weather.py
```

Le script écrit un CSV par zone dans `data/raw/meteo/`. Par défaut, la fin de période est fixée à aujourd'hui moins 6 jours et le début à neuf mois calendaires avant cette date. `--as-of AAAA-MM-JJ` permet de fixer une date de référence.
Le téléchargement valide TLS avec le bundle CA de `certifi`; pour un proxy d'entreprise, fournir son bundle CA PEM via `SSL_CERT_FILE` ou `--ca-bundle`. La vérification TLS reste activée.

## Répartition des tâches

- Membre 1 : simulateur et publication Kafka, Bronze, Silver, règles Great Expectations, rejets, orchestration, sécurité locale et construction de la couche Gold.
- Membre 2 : cube et requêtes métier, features et MLlib/MLflow, Superset, catalogue OpenMetadata, RGPD et dashboard Grafana.

Le traitement Gold fournit la base agrégée au cube Spark; la visualisation Grafana relève du membre 2.

## État d'avancement et reprise

### Déjà réalisé

- Structure initiale du projet, profils Docker Compose (`core`, `ingest`, `lake`, `orchestration`, `bi`, `gov`), réseau local unique et `.env.example`. `.gitignore` exclut le fichier `.env`.
- Référentiels dans `config/zones.csv` et `config/cultures.csv`, préremplis avec des valeurs de démonstration espagnoles; elles doivent être remplacées ou validées avant tout usage agronomique réel.
- `simulator/parcels_generator.py` lit les deux référentiels et génère les parcelles dans `data/raw/parcelles.csv` (`--n-parcelles N` ou `--parcels-per-combination`), avec type de sol, surface et exploitant (fictif, partagé entre plusieurs parcelles).
- `simulator/sensor_simulator.py` lit les référentiels et les parcelles, puis produit soit un lot de mesures (comportement historique), soit avec `--history-months/--history-days` une simulation toutes les 15 min pilotée par la météo réelle (`simulator/simcore.py`). Graine, taux d'anomalies et fenêtre sont configurables en CLI.
- `download_weather.py` lit les coordonnées de `zones.csv`, interroge l'API historique Open-Meteo et écrit un fichier CSV par zone dans `data/raw/meteo/`. La fenêtre par défaut est calculée automatiquement : fin à aujourd'hui moins 6 jours, début neuf mois calendaires avant la fin. TLS reste vérifié avec le bundle CA de `certifi`, personnalisable avec `SSL_CERT_FILE` ou `--ca-bundle`.
- Le service Compose `simulator` génère les parcelles et l'historique de neuf mois, puis publie dans `capteurs` et continue avec un flux courant.
- `spark/jobs/transforms.py` contient les transformations Spark pures (règles, pseudonymisation, agrégats Gold) testées sur un Spark local. Silver (incrémental, Great Expectations, rejets, rapports JSON et HTML) et Gold (agrégats journaliers + cube) s'appuient dessus.
- Le DAG `agridata_daily` attend l'arrivée de Bronze, puis exécute Silver, un contrôle qualité et Gold, avec reprises Airflow et paramètre `full_refresh` pour le rejeu.
- `nifi/flows/meteo-template.json` décrit les entrées, la fenêtre et le plan des processeurs, et les conteneurs NiFi et simulateur ont accès aux fichiers sous `/config`.
- Tests automatisés (`python -m pytest -q`) : configuration et météo, simulateur, contrat des messages Kafka, transformations Spark et pipeline de bout en bout (simulateur -> Bronze -> Silver incrémental -> Gold -> rejeu) sur un Spark local.
- `pytest.ini` ajoute la racine du projet et `simulator/` au chemin d'import de pytest; les imports des tests restent inchangés. Le contenu vide des CSV n'était pas la cause du `ModuleNotFoundError`.

### À poursuivre

1. Renseigner les deux CSV avec les zones, coordonnées, climats et cultures du jeu de données choisi.
2. Construire et importer le flux NiFi météo au format natif NiFi; `nifi/flows/meteo-template.json` est toujours un descriptif et ne doit pas être présenté comme un export importable.
3. Features, entraînement MLlib et suivi MLflow (`features.py`, `train.py`), relier le DAG à MLflow et à l'actualisation Superset, requêtes de démonstration du cube côté membre 2.
4. Compléter les comptes/rôles Superset, Grafana et OpenMetadata, puis la note RGPD (registre des traitements, durée de conservation) et le dashboard Grafana (métriques de rejets et de retard).

### Vérifications effectuées

```powershell
python -m pytest -q
docker compose --profile core --profile ingest --profile lake --profile orchestration config --quiet
```

Les tests Spark nécessitent Java et `pip install -r requirements.txt`; ils sont ignorés automatiquement sinon. Kafka et Delta ne sont pas disponibles en test : la couche Bronze y est écrite en Parquet et les jobs tournent avec l'option cachée `--format parquet`. Le comportement Delta/Kafka réel se vérifie avec `docker compose` (voir `run0.md`).

Les appels Open-Meteo des tests sont simulés. Le script CLI a aussi été exécuté avec succès contre l'API réelle pour les trois zones configurées; les résultats sont dans `data/raw/meteo/`.
