-- Cube analytique : GROUP BY CUBE sur jour, parcelle, culture, zone (16 niveaux d'agrégation).
-- grouping_level = GROUPING_ID : 0 = niveau le plus fin (jour + parcelle + culture + zone), 15 = total général.
-- La pluie et l'ETP sont des valeurs de zone : on en fait la MOYENNE (une somme compterait la même pluie
-- autant de fois que la zone a de parcelles). L'eau apportée (irrigation) est propre à chaque parcelle : SOMME.
SELECT
    day, parcel_id, culture, zone,
    GROUPING_ID(day, parcel_id, culture, zone) AS grouping_level,
    COUNT(*)                         AS parcel_days,
    ROUND(AVG(soil_moisture_avg), 2) AS soil_moisture_avg,
    ROUND(MIN(soil_moisture_min), 2) AS soil_moisture_min,
    ROUND(AVG(rain_mm), 2)           AS rain_mm_avg,
    ROUND(AVG(et0_mm), 2)            AS et0_mm_avg,
    ROUND(SUM(irrigation_mm), 2)     AS irrigation_mm_total
FROM daily_parcel
GROUP BY CUBE (day, parcel_id, culture, zone)
