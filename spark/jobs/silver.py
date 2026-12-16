from __future__ import annotations
"""Bronze -> Silver (incrémental, à reprise sur échec) avec contrôles de qualité.

Principe Kappa : Silver est lu en flux depuis Bronze avec un checkpoint (trigger availableNow).
Chaque exécution ne traite que les nouveaux événements Bronze ; --full-refresh efface Silver et le
checkpoint pour tout recalculer depuis le début (démonstration du rejeu après changement de règle).

Pour chaque micro-lot : typage, six règles de qualité (Great Expectations pour le rapport, colonne
`quality_errors` pour le tri), pseudonymisation de l'exploitant, lignes invalides vers la table de rejets.
"""

import argparse
import html
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

import transforms as tf


def table_exists(path: str, fmt: str) -> bool:
    return os.path.isdir(os.path.join(path, "_delta_log")) if fmt == "delta" else os.path.isdir(path)


def read_bronze_stream(spark, path: str, fmt: str, max_bytes: str):
    if fmt == "delta":
        return spark.readStream.format("delta").option("maxBytesPerTrigger", max_bytes).load(path)
    schema = spark.read.format(fmt).load(path).schema  # variante de test sans Delta
    return spark.readStream.format(fmt).schema(schema).option("maxFilesPerTrigger", 1).load(path)


def run_great_expectations(checked) -> list[dict]:
    """Les six règles d'entrée de Silver sous forme d'attentes Great Expectations (évaluées une seule fois)."""
    from great_expectations.dataset import SparkDFDataset

    dataset = SparkDFDataset(checked.select("soil_moisture", "soil_temp", "sensor_id", "ts", "zone", "freshness_ok"))
    results = [
        dataset.expect_column_values_to_be_between("soil_moisture", min_value=0, max_value=100),
        dataset.expect_column_values_to_be_between("soil_temp", min_value=-10, max_value=60),
        dataset.expect_column_values_to_not_be_null("sensor_id"),
        dataset.expect_column_values_to_not_be_null("ts"),
        dataset.expect_compound_columns_to_be_unique(column_list=["sensor_id", "ts"]),
        dataset.expect_column_values_to_not_be_null("zone"),  # capteur rattaché à une parcelle connue
        dataset.expect_column_values_to_be_in_set("freshness_ok", [True]),
    ]
    summary = []
    for result in results:
        config = result.expectation_config
        column = config.kwargs.get("column") or ",".join(config.kwargs.get("column_list", []))
        summary.append({
            "expectation": config.expectation_type, "column": column, "success": bool(result.success),
            "unexpected_count": int((result.result or {}).get("unexpected_count") or 0),
        })
    return summary


def write_reports(report_dir: Path, batches: list[dict]) -> dict:
    totals: dict[str, int] = {}
    for batch in batches:
        for key, value in batch["counts"].items():
            totals[key] = totals.get(key, 0) + value
    total, rejected = totals.get("total", 0), totals.get("rejected", 0)
    summary = {
        "run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "batches": len(batches), "totals": totals,
        "reject_rate": round(rejected / total, 6) if total else 0.0,
        "great_expectations": [{"batch_id": b["batch_id"], "results": b["ge"]} for b in batches if b["ge"]],
    }
    report_dir.mkdir(parents=True, exist_ok=True)
    (report_dir / "silver-summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    rules = "".join(f"<tr><td>{html.escape(rule)}</td><td>{totals.get(rule, 0)}</td></tr>" for rule in tf.RULE_NAMES)
    expectations: dict[tuple[str, str], list[int]] = {}
    for batch in batches:
        for item in batch["ge"]:
            key = (item["expectation"], item["column"])
            counts = expectations.setdefault(key, [0, 0])
            counts[0] += item["unexpected_count"]
            counts[1] += 0 if item["success"] else 1
    ge_rows = "".join(
        f"<tr><td>{html.escape(name)}</td><td>{html.escape(column)}</td><td>{unexpected}</td><td>{failed_batches}</td></tr>"
        for (name, column), (unexpected, failed_batches) in expectations.items())
    (report_dir / "silver-validation.html").write_text(f"""<!doctype html><meta charset="utf-8">
<title>Contrôles qualité Silver</title>
<style>body{{font-family:sans-serif;margin:2rem}}table{{border-collapse:collapse;margin:1rem 0}}td,th{{border:1px solid #bbb;padding:.3rem .7rem}}</style>
<h1>Contrôles qualité à l'entrée de Silver</h1>
<p>Exécution : {summary['run_at']} — {total} mesures, {rejected} rejetées ({summary['reject_rate']:.2%}), {len(batches)} micro-lots.</p>
<h2>Lignes rejetées par règle</h2><table><tr><th>Règle</th><th>Lignes</th></tr>{rules}</table>
<h2>Great Expectations (cumul des micro-lots)</h2>
<table><tr><th>Attente</th><th>Colonne</th><th>Valeurs inattendues</th><th>Lots en échec</th></tr>{ge_rows}</table>
""", encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Bronze vers Silver Delta (incrémental)")
    parser.add_argument("--bronze", default="/data/delta/bronze/events")
    parser.add_argument("--parcels", default="/data/raw/parcelles.csv")
    parser.add_argument("--silver", default="/data/delta/silver/measurements")
    parser.add_argument("--weather-silver", default="/data/delta/silver/weather")
    parser.add_argument("--rejects", default="/data/delta/rejects/measurements")
    parser.add_argument("--checkpoint", default="/data/delta/checkpoints/silver")
    parser.add_argument("--report-dir", default="/data/reports/quality")
    parser.add_argument("--max-lag-minutes", type=int, default=30)
    parser.add_argument("--replay-threshold-hours", type=int, default=1)
    parser.add_argument("--max-bytes-per-trigger", default="256m", help="Taille maximale d'un micro-lot Silver")
    parser.add_argument("--full-refresh", action="store_true", help="Tout recalculer depuis Bronze (rejeu)")
    parser.add_argument("--skip-ge", action="store_true", help="Ne pas exécuter Great Expectations")
    parser.add_argument("--format", default="delta", help=argparse.SUPPRESS)  # « parquet » dans les tests
    args = parser.parse_args()

    salt = os.environ.get("PSEUDO_SALT")
    if not salt:
        raise SystemExit("PSEUDO_SALT manquant : défini dans .env (secret de pseudonymisation).")
    fmt = args.format

    if args.full_refresh:
        for path in (args.silver, args.rejects, args.weather_silver, args.checkpoint):
            shutil.rmtree(path, ignore_errors=True)
        print("Full refresh : Silver, rejets et checkpoint supprimés.", flush=True)

    spark = SparkSession.builder.appName("agridata-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    parcels = tf.prepare_parcels(spark.read.option("header", True).csv(args.parcels), salt).cache()
    batches: list[dict] = []

    def process(batch, batch_id: int) -> None:
        if batch.isEmpty():
            return
        checked = tf.validate_measurements(tf.parse_sensor_events(batch), parcels,
                                           args.max_lag_minutes, args.replay_threshold_hours).persist()
        try:
            counts = tf.rule_failure_counts(checked)
            ge = [] if args.skip_ge else run_great_expectations(checked)
            accepted, rejects = tf.split_valid(checked)
            if table_exists(args.silver, fmt):
                # Doublons avec des lignes déjà en Silver (micro-lots précédents) : lecture limitée aux jours concernés.
                days = [row["day"] for row in accepted.select("day").distinct().collect()]
                existing = spark.read.format(fmt).load(args.silver).filter(F.col("day").isin(days)) \
                    .select("sensor_id", "ts")
                duplicates = accepted.join(existing, ["sensor_id", "ts"], "left_semi")
                accepted = accepted.join(existing, ["sensor_id", "ts"], "left_anti")
                late_dups = (duplicates.withColumn("payload", F.lit(None).cast("string"))
                             .withColumn("quality_errors", F.lit("sensor_timestamp_unique"))
                             .select(*tf.REJECT_COLUMNS))
                counts["cross_batch_duplicates"] = late_dups.count()
                counts["rejected"] += counts["cross_batch_duplicates"]
                rejects = rejects.unionByName(late_dups)
            # txnAppId/txnVersion : écriture Delta idempotente si le lot est rejoué après un incident.
            (rejects.coalesce(1).write.format(fmt).mode("append")
             .option("txnAppId", "agridata-silver-rejects").option("txnVersion", batch_id).save(args.rejects))
            (accepted.repartition("day").write.format(fmt).mode("append").partitionBy("day")
             .option("txnAppId", "agridata-silver-measurements").option("txnVersion", batch_id).save(args.silver))
            batches.append({"batch_id": batch_id, "counts": counts, "ge": ge})
            print(f"Lot {batch_id} : {counts['total']} lignes, {counts['rejected']} rejetées", flush=True)
        finally:
            checked.unpersist()

    query = (read_bronze_stream(spark, args.bronze, fmt, args.max_bytes_per_trigger)
             .writeStream.foreachBatch(process)
             .option("checkpointLocation", args.checkpoint)
             .trigger(availableNow=True).start())
    query.awaitTermination()

    # Météo : petite table, reconstruite à chaque exécution (Bronze est partitionné par source).
    weather = tf.parse_weather(spark.read.format(fmt).load(args.bronze))
    weather.write.format(fmt).mode("overwrite").option("overwriteSchema", "true").save(args.weather_silver)

    summary = write_reports(Path(args.report_dir), batches)
    print(f"Silver terminé : {summary['totals'].get('total', 0)} lignes lues, "
          f"{summary['totals'].get('rejected', 0)} rejetées ({summary['reject_rate']:.2%}).", flush=True)


if __name__ == "__main__":
    main()

