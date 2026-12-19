# AgriData : exécution locale de A à Z

Du démarrage de Kafka jusqu'aux recommandations d'irrigation, en local avec Docker. Toutes les commandes se lancent depuis la **racine du dépôt**, dans PowerShell (Windows) ; sous Linux/macOS, seule la génération des secrets (étape 1) change.

```
simulateur -> Kafka -> Bronze -> Silver -> Gold -> features -> entraînement (MLflow) -> recommandations J+1
```

## 0. Prérequis

- Git et Docker Desktop démarré (backend WSL 2 sous Windows).
- 16 Go de RAM disponibles et plusieurs Go de disque (réduire le volume à l'étape 2 si besoin).
- Le code à jour, avec la partie ML (`spark/jobs/features.py`, `spark/jobs/train.py`) :

```powershell
git pull
git status --short
```

## 1. Secrets locaux (une seule fois)

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\generate-dev-secrets.ps1
```

Le script crée `.env` (jamais commité) et refuse d'écraser un `.env` existant. S'il en existe déjà un ancien, vérifier qu'il contient `PSEUDO_SALT` (voir `.env.example`).

Sous Linux/macOS :

```bash
cp .env.example .env
for k in POSTGRES_PASSWORD NIFI_PASSWORD AIRFLOW_SECRET_KEY AIRFLOW_ADMIN_PASSWORD SUPERSET_SECRET_KEY GRAFANA_PASSWORD PSEUDO_SALT; do
  sed -i "s|^$k=.*|$k=$(openssl rand -hex 24)|" .env
done
sed -i "s|^AIRFLOW_FERNET_KEY=.*|AIRFLOW_FERNET_KEY=$(python3 -c 'import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())')|" .env
```

## 2. (Optionnel) Réduire le volume de données

Par défaut : 9 mois d'historique, 9 parcelles par combinaison zone/culture, 2 capteurs par parcelle, soit environ 5,7 millions de mesures. Pour un démarrage plus léger, modifier dans `.env` avant de lancer :

```
SENSOR_HISTORY_MONTHS=4
PARCELS_PER_COMBINATION=3
```

Garder au moins ~3 mois : `train.py` exige 10 jours minimum, et les métriques sont plus stables avec davantage d'historique.

## 3. Démarrer la chaîne d'ingestion

```powershell
docker compose --profile core --profile ingest --profile lake --profile orchestration up -d --build
```

Le premier démarrage est long (build de l'image Spark, téléchargement des jars Maven). Les services : Kafka, simulateur (météo réelle + capteurs), `spark-bronze`, Airflow, MLflow.

Suivre la publication de l'historique :

```powershell
docker compose logs -f simulator
```

Attendre `Replay terminé : ... messages dans capteurs`, puis `Mode live : ...`. Quitter avec `Ctrl+C` (les conteneurs continuent de tourner).

Vérifier que Bronze a bien consommé les messages :

```powershell
docker compose logs --tail 20 spark-bronze
Test-Path .\data\delta\bronze\events\_delta_log
```

La deuxième commande doit répondre `True`. Si Bronze est vide, attendre encore un peu : il consomme Kafka par lots de 30 secondes.

## 4. Silver et Gold

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/silver.py
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/gold.py
```

Silver nettoie et valide (rapport qualité dans `data/reports/quality/silver-validation.html`). Gold produit `data/delta/gold/daily_parcel` (une ligne par parcelle et par jour) et le cube analytique. Le DAG Airflow `agridata_daily` (<http://localhost:8080>, utilisateur `agridata-admin`, mot de passe `AIRFLOW_ADMIN_PASSWORD` dans `.env`) enchaîne les mêmes étapes chaque jour.

## 5. Machine learning

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/features.py
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/train.py
```

- `features.py` lit `gold/daily_parcel` et écrit `gold/ml_features` : cible `irrigate_next_day`, lags, fenêtres glissantes et météo de J+1 jouant le rôle d'une prévision.
- `train.py` entraîne un GBT MLlib avec un découpage temporel (les 20 % de jours les plus récents servent de test), le compare à la règle « humidité minimale du jour sous le seuil », enregistre le run dans MLflow et écrit `gold/irrigation_recommendations` (probabilité et rang par parcelle pour demain).

Sorties attendues (ordre de grandeur sur le sample de 9 mois) :

| | AUC-PR | Précision | Rappel | F1 |
|---|---|---|---|---|
| Règle « humidité min < seuil » | 0,68 | 0,52 | 0,96 | 0,68 |
| GBT | 0,95 | 0,87 | 0,91 | 0,89 |

Options de `train.py` :

| Option | Effet |
|---|---|
| `--model rf` | RandomForest au lieu du GBT |
| `--no-forecast` | retire `rain_next_day` et `et0_next_day` (ablation) |
| `--exclude var1,var2` | retire des variables |
| `--threshold 0.4` | seuil de décision pour « irriguer » |
| `--test-fraction 0.3` | part des derniers jours réservée au test |
| `--no-mlflow` | pas de suivi MLflow |

Exemple d'ablation sans prévision météo :

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /opt/spark/work/jobs/train.py --no-forecast
```

### Voir les résultats

- **MLflow** : <http://localhost:5000>, expérience `agridata-irrigation` (métriques, `feature_importances.json`, modèle).
- **Recommandations** : table Delta `data/delta/gold/irrigation_recommendations` (une ligne par parcelle, avec `probability_irrigate`, `recommend_irrigation` et `priority_rank`). Le top 10 des parcelles à irriguer s'affiche aussi à la fin de `train.py`. La prévision de météo du lendemain n'est pas disponible pour le dernier jour : le score suppose « pas de pluie » (`forecast_missing = 1`) en attendant une vraie prévision.

## 6. Test rapide sans Docker (sur le CSV sample)

Utile pour vérifier la partie ML seule, sans Kafka ni Delta, avec `data/sample/gold_daily.csv`.

Prérequis : **Java 17** (Spark 3.5.3 ne fonctionne pas avec Java 23 et plus) et **Python 3.11** (pas 3.14).

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt mlflow-skinny
mkdir C:\temp\ml
python spark/jobs/features.py --input-format csv --format parquet --gold-daily data/sample/gold_daily.csv --output C:/temp/ml/features
python spark/jobs/train.py --format parquet --features C:/temp/ml/features --recommendations C:/temp/ml/recs --model-path C:/temp/ml/model --no-mlflow
```

Sous Linux/macOS, remplacer par `/tmp/ml/...` et `source .venv/bin/activate`. Sous Windows, Spark demande en général `winutils.exe` et `HADOOP_HOME` ; si l'erreur apparaît, préférer WSL ou la voie Docker ci-dessus.

Tests automatiques (Spark local, Java requis) :

```powershell
python -m pytest -q
```

## 7. Arrêter et nettoyer

Arrêter sans perdre les données (Kafka, PostgreSQL, MLflow restent dans leurs volumes) :

```powershell
docker compose --profile core --profile ingest --profile lake --profile orchestration stop
```

Ne pas lancer `docker compose down -v` sans sauvegarde : il efface Kafka, PostgreSQL et l'historique MLflow.

## 8. Dépannage

- **`Set PSEUDO_SALT in .env`** (ou un autre secret) : `.env` est incomplet, régénérer ou ajouter la variable.
- **Spark échoue au premier lancement** : vérifier l'accès réseau pour les dépendances Maven (`spark/conf/spark-defaults.conf`).
- **`silver.py` ne trouve pas Bronze** : attendre que `data/delta/bronze/events/_delta_log/` existe et que `data/raw/parcelles.csv` soit généré.
- **`features.py` ne trouve pas `daily_parcel`** : `gold.py` n'a pas tourné ou a échoué.
- **`train.py` : « Pas assez de jours »** : historique trop court, augmenter `SENSOR_HISTORY_MONTHS` puis rejouer le pipeline.
- **MLflow indisponible** : `train.py` continue sans suivi et le dit (`ATTENTION : MLflow indisponible`), le modèle reste sauvegardé dans `data/models/irrigation_classifier`. Vérifier que le profil `orchestration` est lancé.
- **Pas assez de mémoire** : baisser `PARCELS_PER_COMBINATION` ou `SENSOR_HISTORY_MONTHS`.
- **Recommencer à zéro (données seulement)** : supprimer `data/delta/` et `data/models/` après `docker compose stop`, Bronze se reconstruit par rejeu depuis Kafka.