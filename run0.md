# Run 0 - Démarrage local AgriData

## Objectif

Démarrer Kafka, le simulateur capteurs, le consommateur Spark Bronze, Airflow et les jobs Silver/Gold. Ce run sert à obtenir les premières tables Delta et à vérifier le chemin capteurs de bout en bout.

Limites connues : le flux météo NiFi n'est pas encore un export NiFi 2 importable et ne publie pas dans `meteo`. Les valeurs `irrigation_mm` sont simulées, pas mesurées sur le terrain. Grafana et le cube analytique restent au membre 2.

## Prérequis

- Docker Desktop démarré avec le backend WSL 2.
- Au moins 16 Go de mémoire disponibles; le premier rejeu historique est volumineux.
- PowerShell ouvert à la racine du dépôt.

## Préparer l'environnement

Générer une seule fois les secrets locaux :

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\generate-dev-secrets.ps1
```

Le script crée `.env` depuis `.env.example` et refuse d'écraser un `.env` existant. Ne pas ajouter ce fichier au dépôt. Le nom de connexion Airflow est `agridata-admin`; son mot de passe est dans `.env` sous `AIRFLOW_ADMIN_PASSWORD`.

Vérifier les référentiels avant le démarrage :

- `config/zones.csv` doit contenir `zone,lat,lon,climat`.
- `config/cultures.csv` doit contenir `culture,seuil_humidite,eau_besoin_mm_jour`.
- `.env` doit contenir `PSEUDO_SALT` (généré par le script ci-dessus ; à ajouter à la main si `.env` existait déjà).

Par défaut, le simulateur génère 9 mois de mesures pilotées par la météo réelle téléchargée, 9 parcelles par combinaison zone/culture et 2 capteurs par parcelle, soit environ 5,7 millions de mesures (une dizaine de secondes de calcul, quelques minutes de publication Kafka). Le premier démarrage peut prendre du temps et nécessiter plusieurs Go d'espace disque. Pour un démarrage réduit, modifier `SENSOR_HISTORY_MONTHS` et/ou `PARCELS_PER_COMBINATION` dans `.env` avant de lancer Compose.

## Démarrer la chaîne

```powershell
docker compose --profile core --profile ingest --profile lake --profile orchestration up -d --build
```

Le service `kafka-init` crée les topics (6 et 3 partitions, rétention illimitée). Le service `simulator` télécharge la météo si besoin, génère parcelles et historique, publie la météo (`meteo`) puis l'historique (`capteurs`), et enchaîne avec un flux temps réel toutes les 15 minutes. Il ne rejoue pas l'historique si le topic contient déjà des messages. `spark-bronze` consomme les topics `capteurs` et `meteo` et écrit les événements reçus dans Delta Bronze.

Pour suivre les journaux :

```powershell
docker compose logs -f simulator spark-bronze airflow
```

Airflow est disponible sur <http://localhost:8080>. Le DAG `agridata_daily` attend Bronze, exécute Silver (incrémental, avec Great Expectations), contrôle le taux de rejet, puis construit Gold et le cube. Pour un rejeu complet : déclencher avec le paramètre `full_refresh=true`. Pour le déclencher sans attendre sa prochaine échéance quotidienne :

```powershell
docker compose exec airflow airflow dags trigger agridata_daily
```

## Vérifier les sorties

Les fichiers Delta sont sous `data/delta/` :

- `bronze/events` : enveloppes Kafka brutes avec topic, partition, offset et horodatages.
- `silver/measurements` : mesures capteurs nettoyées et enrichies.
- `silver/weather` : une ligne par zone et par jour (alimentée par `publish_weather.py` tant que NiFi n'est pas importé).
- `rejects/measurements` : mesures rejetées avec les règles en échec.
- `gold/daily_parcel` : agrégats journaliers par parcelle.
- `gold/cube_irrigation` : cube `GROUP BY CUBE` (jour, parcelle, culture, zone).
- `data/reports/quality/silver-validation.html` et `silver-summary.json` : rapport de qualité.

Pour arrêter les services sans supprimer les données persistantes :

```powershell
docker compose --profile core --profile ingest --profile lake --profile orchestration stop
```

## Dépannage

- Si Compose signale un secret manquant, vérifier que `.env` existe et que les champs ont été générés.
- Si Spark échoue au premier lancement, vérifier l'accès réseau nécessaire au téléchargement des dépendances Maven configurées dans `spark/conf/spark-defaults.conf`.
- Si `docker compose` répond `Set PSEUDO_SALT in .env` (ou un autre secret), le `.env` est incomplet : régénérer avec le script ou ajouter la variable.
- Si Bronze existait déjà avant cette version (non partitionné), supprimer `data/delta/bronze` et `data/delta/checkpoints` : Kafka conserve tout, Bronze se reconstruit par rejeu.
- Si Silver ne démarre pas, vérifier que Bronze a créé `data/delta/bronze/events/_delta_log/` et que `data/raw/parcelles.csv` existe.
- Ne pas supprimer les volumes Docker pour résoudre un problème sans sauvegarder les données, car cela efface notamment Kafka et PostgreSQL.



# codespace


java -version || sudo apt-get install -y default-jre-headless



# 1. Java 17
sudo apt-get update && sudo apt-get install -y openjdk-17-jdk-headless
ls /usr/lib/jvm        # note le nom exact du dossier java-17-...
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PATH=$JAVA_HOME/bin:$PATH
export SPARK_LOCAL_IP=127.0.0.1
java -version          # doit afficher 17, sinon corrige JAVA_HOME avec le nom vu juste avant

# 2. Python 3.11 dans un environnement isolé
pip install uv
uv venv --python 3.11 .venv
source .venv/bin/activate
python --version       # doit afficher 3.11.x
uv pip install -r requirements.txt mlflow-skinny

