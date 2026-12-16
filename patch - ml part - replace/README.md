# AgriData

Squelette d'un projet Big Data réalisé en binôme sur 10 jours. L'objectif est de recommander chaque jour, à horizon 24 h, les parcelles à irriguer.

Architecture cible : Kappa et médaillon (Bronze, Silver, Gold), avec Kafka, Spark Structured Streaming, Delta Lake, qualité, orchestration, MLflow, BI et gouvernance. La publication Kafka, le rejeu historique, les traitements Bronze/Silver/Gold et le DAG Airflow sont en place; le flux NiFi météo reste à importer et connecter.

## Démarrage local

1. Générer `.env` une seule fois avec `powershell -ExecutionPolicy Bypass -File .\scripts\generate-dev-secrets.ps1`. Le script refuse d'écraser un `.env` existant; ce fichier est ignoré par Git. Les interfaces sont publiées sur `127.0.0.1` uniquement.
2. Démarrer les profils nécessaires, par exemple :

   ```powershell
   docker compose --profile core --profile ingest --profile lake --profile orchestration up -d --build
   ```

Profils disponibles : `core`, `ingest`, `lake`, `orchestration`, `bi` et `gov`. Les services sont reliés au réseau Docker `agridata`; les ports publiés restent accessibles uniquement depuis la machine locale.

Le profil `lake` démarre le consommateur Spark Bronze. Pour lancer Airflow, ajouter `--profile orchestration`; son DAG quotidien attend Bronze, exécute Silver avec Great Expectations, puis actualise Gold.

Le profil `ingest` génère par défaut neuf mois calendaires de mesures (108 parcelles, 2 capteurs, intervalle de 15 minutes), les rejoue dans Kafka, puis émet un petit lot courant toutes les 15 minutes. Le premier démarrage peut être long et produire environ 5,7 millions de lignes à la date actuelle. Pour réduire le volume local, régler `SENSOR_HISTORY_MONTHS` ou `PARCELS_PER_COMBINATION` dans `.env`.

Pour lancer Silver puis Gold manuellement après l'arrivée de données :

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/silver.py
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/gold.py
```

Silver produit les tables Delta de mesures, météo et rejets, ainsi qu'un rapport Great Expectations JSON sous `data/reports/quality/`. Gold produit les agrégats journaliers par parcelle. Le cube analytique `GROUP BY CUBE` reste au membre 2.

### Machine learning (recommandation d'irrigation à J+1)

Après Silver et Gold (profils `lake` et `orchestration` pour MLflow sur <http://localhost:5000>) :

```powershell
docker compose build spark
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/features.py
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/train.py
```

`features.py` écrit `gold/ml_features` (cible `irrigate_next_day`, lags et fenêtres glissantes, météo issue de Gold ou, à défaut, des CSV Open-Meteo). `train.py` entraîne un GBT MLlib avec découpage temporel, compare à la règle « humidité < seuil », logge dans MLflow et écrit `gold/irrigation_recommendations` (probabilité et rang par parcelle pour le lendemain du dernier jour). Options : `--model rf`, `--threshold`, `--no-mlflow`. Sans Docker, `scripts/build_sample_gold.py` produit un Gold d'exemple pour tester avec `--format parquet`.

Contrats Kafka : `capteurs` (`sensor_id`, `parcel_id`, `ts`, `soil_moisture`, `soil_temp`, `irrigation_mm`, `schema_version=2`) et `meteo` (`zone`, `ts`, `temp`, `rain`, `radiation`, `et0`). `irrigation_mm` est une valeur simulée, pas une mesure de terrain. Le flux NiFi météo n'est pas encore connecté au topic `meteo`.

## Configuration des zones et cultures

Les fichiers `config/zones.csv` (`zone,lat,lon,climat`) et `config/cultures.csv` (`culture,seuil_humidite,eau_besoin_mm_jour`) contiennent maintenant un jeu de démonstration pour l'Espagne : trois zones climatiques et le blé, le maïs, l'olivier et la vigne.

Les seuils d'humidité sont exprimés en pourcentage et les besoins en eau en mm/jour. Ces valeurs sont indicatives, non calibrées selon le sol, le stade de croissance ou les capteurs, et ne doivent pas servir seules à une décision d'irrigation réelle. Remplace-les par des paramètres validés localement avant tout usage opérationnel.

Le profil `ingest` génère `data/raw/parcelles.csv` puis `data/raw/capteurs.csv`. Pour télécharger l'historique météorologique de chaque zone :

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
- `simulator/parcels_generator.py` lit les deux référentiels et génère toutes les combinaisons zone/culture dans `data/raw/parcelles.csv`.
- `simulator/sensor_simulator.py` lit les référentiels et les parcelles, puis produit un lot de mesures dans `data/raw/capteurs.csv`. Sa graine aléatoire et les bornes de génération sont configurables en CLI.
- `download_weather.py` lit les coordonnées de `zones.csv`, interroge l'API historique Open-Meteo et écrit un fichier CSV par zone dans `data/raw/meteo/`. La fenêtre par défaut est calculée automatiquement : fin à aujourd'hui moins 6 jours, début neuf mois calendaires avant la fin. TLS reste vérifié avec le bundle CA de `certifi`, personnalisable avec `SSL_CERT_FILE` ou `--ca-bundle`.
- Le service Compose `simulator` génère les parcelles et l'historique de neuf mois, puis publie dans `capteurs` et continue avec un flux courant.
- Le job Spark Silver applique les six contrôles Great Expectations, écrit les rejets et produit un rapport JSON; Gold agrège les mesures, la météo et l'irrigation simulée par jour et parcelle.
- Le DAG `agridata_daily` attend l'arrivée de Bronze, puis exécute Silver et Gold avec des reprises Airflow.
- `nifi/flows/meteo-template.json` décrit les entrées, la fenêtre et le plan des processeurs, et les conteneurs NiFi et simulateur ont accès aux fichiers sous `/config`.
- Trois tests automatisés couvrent la fenêtre de dates, l'utilisation de noms de zone/culture configurés et le téléchargement météo avec une réponse HTTP simulée.
- `pytest.ini` ajoute la racine du projet et `simulator/` au chemin d'import de pytest; les imports des tests restent inchangés. Le contenu vide des CSV n'était pas la cause du `ModuleNotFoundError`.

### À poursuivre

1. Renseigner les deux CSV avec les zones, coordonnées, climats et cultures du jeu de données choisi.
2. Construire et importer le flux NiFi météo au format natif NiFi; `nifi/flows/meteo-template.json` est toujours un descriptif et ne doit pas être présenté comme un export importable.
3. Relier le DAG à l'actualisation Superset/MLflow et créer les requêtes cube côté membre 2.
4. Compléter les comptes/rôles Superset, Grafana et OpenMetadata, puis les procédures de rétention et d'effacement RGPD.

### Vérifications effectuées

```powershell
python -m pytest -q
docker compose --profile ingest config --quiet
```

Les appels Open-Meteo des tests sont simulés. Le script CLI a aussi été exécuté avec succès contre l'API réelle pour les trois zones configurées; les résultats sont dans `data/raw/meteo/`.
