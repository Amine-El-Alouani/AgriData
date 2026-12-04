# AgriData

Squelette d'un projet Big Data réalisé en binôme sur 10 jours. L'objectif est de recommander chaque jour, à horizon 24 h, les parcelles à irriguer.

Architecture cible : Kappa et médaillon (Bronze, Silver, Gold), avec Kafka, Spark Structured Streaming, Delta Lake, qualité, orchestration, MLflow, BI et gouvernance. La recommandation d'irrigation et les pipelines Big Data ne sont pas encore implémentés.

## Démarrage local

1. Copier `.env.example` vers `.env` et remplacer les valeurs de démonstration.
2. Démarrer les profils nécessaires, par exemple :

   ```powershell
   docker compose --profile core --profile ingest --profile lake up -d
   ```

Profils disponibles : `core`, `ingest`, `lake`, `orchestration`, `bi` et `gov`. Les services sont reliés au réseau Docker `agridata`.

Les services et fichiers sont des bases de travail : les pipelines, schémas complets, règles de qualité, connexions et configurations de production restent à compléter.

Contrats Kafka prévus : `capteurs` (`sensor_id`, `parcel_id`, `ts`, `soil_moisture`, `soil_temp`, `schema_version`) et `meteo` (`zone`, `ts`, `temp`, `rain`, `radiation`, `et0`). Les scripts actuels écrivent des CSV et ne publient pas encore dans Kafka.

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

## État d'avancement et reprise

### Déjà réalisé

- Structure initiale du projet, profils Docker Compose (`core`, `ingest`, `lake`, `orchestration`, `bi`, `gov`), réseau local unique et `.env.example`. `.gitignore` exclut le fichier `.env`.
- Référentiels dans `config/zones.csv` et `config/cultures.csv`, préremplis avec des valeurs de démonstration espagnoles; elles doivent être remplacées ou validées avant tout usage agronomique réel.
- `simulator/parcels_generator.py` lit les deux référentiels et génère toutes les combinaisons zone/culture dans `data/raw/parcelles.csv`.
- `simulator/sensor_simulator.py` lit les référentiels et les parcelles, puis produit un lot de mesures dans `data/raw/capteurs.csv`. Sa graine aléatoire et les bornes de génération sont configurables en CLI.
- `download_weather.py` lit les coordonnées de `zones.csv`, interroge l'API historique Open-Meteo et écrit un fichier CSV par zone dans `data/raw/meteo/`. La fenêtre par défaut est calculée automatiquement : fin à aujourd'hui moins 6 jours, début neuf mois calendaires avant la fin. TLS reste vérifié avec le bundle CA de `certifi`, personnalisable avec `SSL_CERT_FILE` ou `--ca-bundle`.
- Le service Compose `simulator` exécute successivement le générateur de parcelles et le simulateur. Il faut d'abord renseigner les CSV de configuration.
- `nifi/flows/meteo-template.json` décrit les entrées, la fenêtre et le plan des processeurs, et les conteneurs NiFi et simulateur ont accès aux fichiers sous `/config`.
- Trois tests automatisés couvrent la fenêtre de dates, l'utilisation de noms de zone/culture configurés et le téléchargement météo avec une réponse HTTP simulée.
- `pytest.ini` ajoute la racine du projet et `simulator/` au chemin d'import de pytest; les imports des tests restent inchangés. Le contenu vide des CSV n'était pas la cause du `ModuleNotFoundError`.

### À poursuivre

1. Renseigner les deux CSV avec les zones, coordonnées, climats et cultures du jeu de données choisi.
2. Construire et importer le flux NiFi au format natif NiFi : le JSON actuel est un descripteur de flux, pas un export directement importable.
3. Relier la simulation et l'ingestion à Kafka ; les scripts actuels produisent seulement des CSV.
4. Implémenter les traitements Spark/Delta Bronze, Silver et Gold, la validation Great Expectations, le DAG Airflow et le suivi MLflow.
5. Ajouter les tests d'intégration et valider le téléchargement réel Open-Meteo avec les coordonnées configurées.

### Vérifications effectuées

```powershell
python -m pytest -q
docker compose --profile ingest config --quiet
```

Les appels Open-Meteo des tests sont simulés. Le script CLI a aussi été exécuté avec succès contre l'API réelle pour les trois zones configurées; les résultats sont dans `data/raw/meteo/`.
