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

Par défaut, le simulateur génère 9 mois calendaires, 9 parcelles par combinaison zone/culture et 2 capteurs par parcelle, soit environ 5,7 millions de mesures. Le premier démarrage peut prendre du temps et nécessiter plusieurs Go d'espace disque. Pour un démarrage réduit, modifier `SENSOR_HISTORY_MONTHS` et/ou `PARCELS_PER_COMBINATION` dans `.env` avant de lancer Compose.

## Démarrer la chaîne

```powershell
docker compose --profile core --profile ingest --profile lake --profile orchestration up -d --build
```

Le service `simulator` génère les parcelles et les fichiers historiques/courants, rejoue l'historique dans le topic Kafka `capteurs`, puis republie un lot courant toutes les 15 minutes. `spark-bronze` consomme les topics `capteurs` et `meteo` et écrit les événements reçus dans Delta Bronze.

Pour suivre les journaux :

```powershell
docker compose logs -f simulator spark-bronze airflow
```

Airflow est disponible sur <http://localhost:8080>. Le DAG `agridata_daily` attend Bronze, exécute Silver avec ses contrôles Great Expectations, puis construit Gold. Pour le déclencher sans attendre sa prochaine échéance quotidienne :

```powershell
docker compose exec airflow airflow dags trigger agridata_daily
```

## Vérifier les sorties

Les fichiers Delta sont sous `data/delta/` :

- `bronze/events` : enveloppes Kafka brutes avec topic, partition, offset et horodatages.
- `silver/measurements` : mesures capteurs nettoyées et enrichies.
- `silver/weather` : événements météo, vide tant que NiFi ne publie pas dans `meteo`.
- `rejects/measurements` : mesures rejetées avec les règles en échec.
- `gold/daily_parcel` : agrégats journaliers par parcelle.
- `data/reports/quality/silver-validation.json` : résultat Great Expectations.

Pour arrêter les services sans supprimer les données persistantes :

```powershell
docker compose --profile core --profile ingest --profile lake --profile orchestration stop
```

## Dépannage

- Si Compose signale un secret manquant, vérifier que `.env` existe et que les champs ont été générés.
- Si Spark échoue au premier lancement, vérifier l'accès réseau nécessaire au téléchargement des dépendances Maven configurées dans `spark/conf/spark-defaults.conf`.
- Si Silver ne démarre pas, vérifier que Bronze a créé `data/delta/bronze/events/_delta_log/` et que `data/raw/parcelles.csv` existe.
- Ne pas supprimer les volumes Docker pour résoudre un problème sans sauvegarder les données, car cela efface notamment Kafka et PostgreSQL.
