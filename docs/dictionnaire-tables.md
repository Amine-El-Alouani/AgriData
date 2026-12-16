# Dictionnaire des tables

Les chemins sont relatifs à `data/delta/`. Les tables sont écrites en Delta Lake.

## Bronze

Chemin : `bronze/events`, partitionné par `source`.

| Colonne | Type Spark | Description |
| --- | --- | --- |
| `source` | string | Topic Kafka d'origine (`capteurs` ou `meteo`). |
| `message_key` | string | Clé Kafka du message, si fournie. |
| `payload` | string | JSON brut reçu, conservé sans transformation. |
| `partition` | integer | Partition Kafka source. |
| `offset` | long | Offset Kafka source, utile au rejeu et à la traçabilité. |
| `event_time` | timestamp | Horodatage Kafka du message. |
| `ingested_at` | timestamp | Horodatage de capture par Spark. |

## Silver

### Mesures

Chemin : `silver/measurements`, partitionné par `day`. Mesures valides, dédupliquées, enrichies depuis `data/raw/parcelles.csv`. L'exploitant est pseudonymisé et la position des parcelles n'est pas conservée.

| Colonne | Type | Description |
| --- | --- | --- |
| `sensor_id`, `parcel_id` | string | Identifiants du capteur et de la parcelle. |
| `ts` | timestamp | Date/heure de la mesure (UTC). |
| `day` | date | Jour de la mesure (clé de partition). |
| `soil_moisture`, `soil_temp`, `irrigation_mm` | double | Humidité (%), température du sol (°C), eau apportée à cet instant (mm, simulée, identique sur les capteurs d'une même parcelle). |
| `schema_version` | string | Version du contrat capteur. |
| `event_time`, `ingested_at` | timestamp | Horodatage Kafka et capture Spark. |
| `zone`, `culture`, `type_sol` | string | Attributs de la parcelle. |
| `exploitant_id` | string | Pseudonyme de l'exploitant : 16 premiers caractères de SHA-256(sel + nom normalisé). |
| `seuil_humidite`, `eau_besoin_mm_jour` | double | Références de culture configurées. |

### Météo

Chemin : `silver/weather`; une ligne par zone et par jour (dernier message reçu en cas de doublon).

| Colonne | Type | Description |
| --- | --- | --- |
| `zone` | string | Zone météorologique. |
| `ts` | date | Jour du relevé. |
| `temp`, `rain`, `radiation`, `et0` | double | Température, pluie, rayonnement solaire et évapotranspiration de référence. |

## Rejets

Chemin : `rejects/measurements`. Mêmes colonnes que les mesures Silver, plus `payload` (message brut, pour le diagnostic) et `quality_errors` (règles en échec séparées par `|`) :
`soil_moisture_range`, `soil_temp_range`, `sensor_id_and_timestamp_required`, `sensor_timestamp_unique`, `known_parcel_required`, `freshness_under_limit`.

La fraîcheur (retard < 30 min) ne s'applique pas au rejeu de l'historique (message publié plus d'une heure après la mesure). Rapports : `data/reports/quality/silver-validation.html` et `silver-summary.json`.

## Gold

### `gold/daily_parcel`

Une ligne par jour et par parcelle.

| Colonne | Type | Description |
| --- | --- | --- |
| `day` | date | Jour agrégé. |
| `parcel_id`, `culture`, `zone`, `type_sol`, `exploitant_id` | string | Dimensions de la parcelle (exploitant pseudonymisé). |
| `soil_moisture_avg`, `soil_moisture_min`, `soil_moisture_max` | double | Humidité moyenne, minimale et maximale du jour (%). |
| `soil_temp_avg` | double | Température moyenne du sol. |
| `seuil_humidite` | double | Seuil d'humidité de la culture. |
| `below_threshold` | boolean | `soil_moisture_min < seuil_humidite` (base de la cible ML). |
| `air_temp_c`, `rain_mm`, `et0_mm`, `radiation` | double | Météo journalière de la zone. |
| `water_need_mm` | double | Besoin en eau indicatif de la culture. |
| `irrigation_mm` | double | Eau apportée dans la journée : max par pas de temps (même volume sur chaque capteur), puis somme sur le jour. 0 si aucune irrigation. |
| `water_balance_mm` | double | Pluie + irrigation - ET0. |
| `sensor_count`, `reading_count` | long | Capteurs distincts et nombre de mesures valides du jour. |

### `gold/cube_irrigation`

Résultat de `spark/sql/cube.sql` : `GROUP BY CUBE (day, parcel_id, culture, zone)`. `grouping_level` (GROUPING_ID) vaut 0 pour le niveau le plus fin et 15 pour le total général; une dimension agrégée est NULL. Mesures : humidité moyenne et minimale, pluie et ETP **moyennes** (valeurs de zone : une somme les compterait une fois par parcelle), eau apportée **totale**.

Le volume d'irrigation est une variable synthétique du simulateur, pas une mesure de terrain.
