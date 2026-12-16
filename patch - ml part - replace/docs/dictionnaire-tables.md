# Dictionnaire des tables

Les chemins sont relatifs à `data/delta/`. Les tables sont écrites en Delta Lake.

## Bronze

Chemin : `bronze/events`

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

Chemin : `silver/measurements`

Contient les mesures capteurs valides, dédupliquées et enrichies depuis `data/raw/parcelles.csv`.

| Colonne | Type source | Description |
| --- | --- | --- |
| `sensor_id`, `parcel_id` | string | Identifiants du capteur et de la parcelle. |
| `ts` | timestamp | Date/heure de la mesure. |
| `soil_moisture`, `soil_temp`, `irrigation_mm` | double | Humidité en pourcentage, température en °C et volume d'irrigation simulé à cette mesure. |
| `schema_version` | string | Version du contrat capteur. |
| `event_time`, `ingested_at` | timestamp | Horodatage Kafka et capture Spark. |
| `zone`, `culture` | string | Attributs de la parcelle. |
| `seuil_humidite`, `eau_besoin_mm_jour` | double | Références de culture configurées. |

### Météo

Chemin : `silver/weather`; une ligne par zone et par jour.

| Colonne | Type source | Description |
| --- | --- | --- |
| `zone` | string | Zone météorologique. |
| `ts` | date | Jour du relevé. |
| `temp`, `rain`, `radiation`, `et0` | double | Température, pluie, rayonnement solaire et évapotranspiration de référence. |

## Rejets

Chemin : `rejects/measurements`. Même schéma que les mesures Silver, avec `quality_errors` contenant une ou plusieurs règles en échec : plage d'humidité, plage de température, identifiants/horodatage obligatoires, unicité capteur-horodatage, parcelle connue et fraîcheur sous 30 minutes.

Le rapport Great Expectations est écrit sous `data/reports/quality/silver-validation.json`.

## Gold

Chemin : `gold/daily_parcel`; une ligne par jour, parcelle, culture et zone.

| Colonne | Type | Description |
| --- | --- | --- |
| `day` | date | Jour agrégé. |
| `parcel_id`, `culture`, `zone` | string | Dimensions de la parcelle. |
| `soil_moisture_avg`, `soil_moisture_min` | double | Humidité moyenne et minimale du jour. |
| `soil_moisture_last` | double | Dernière humidité mesurée du jour (utilisée par les features ML). |
| `rain_mm`, `et0_mm` | double | Pluie et ET0 journalières de la zone. |
| `water_need_mm` | double | Besoin en eau indicatif de la culture. |
| `irrigation_mm` | double | Volume d'irrigation simulé, agrégé par parcelle et par jour. |
| `water_balance_mm` | double | Pluie plus irrigation simulée moins ET0. |
| `sensor_count` | long | Nombre de capteurs observés pour la parcelle ce jour-là. |

Le volume d'irrigation est une variable synthétique du simulateur, pas une mesure de terrain. Le cube `GROUP BY CUBE` reste à construire à partir de cette table par le membre 2.
