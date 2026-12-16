from __future__ import annotations
"""Droit à l'effacement : supprime un exploitant des tables Delta (Silver, rejets, Gold).

L'identité n'existe qu'en clair dans data/raw/parcelles.csv (fichier source) : Kafka et Bronze ne
contiennent que des identifiants de capteurs et de parcelles. Dans le lac, l'exploitant n'apparaît que
sous forme de pseudonyme ; on calcule ce pseudonyme à partir du nom et du sel, puis on supprime les lignes.

  spark-submit gdpr_erase.py --exploitant "Alice Martin 03" --dry-run
  spark-submit gdpr_erase.py --exploitant "Alice Martin 03" --vacuum
"""

import argparse
import os

from pyspark.sql import SparkSession

import transforms as tf

TABLES = {
    "silver.measurements": "/data/delta/silver/measurements",
    "rejects.measurements": "/data/delta/rejects/measurements",
    "gold.daily_parcel": "/data/delta/gold/daily_parcel",
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Effacement RGPD d'un exploitant (tables Delta)")
    parser.add_argument("--exploitant", required=True, help="Nom exact tel qu'il figure dans parcelles.csv")
    parser.add_argument("--dry-run", action="store_true", help="Compter sans supprimer")
    parser.add_argument("--vacuum", action="store_true",
                        help="Supprimer aussi physiquement les anciennes versions (sinon le time travel les conserve)")
    args = parser.parse_args()
    salt = os.environ.get("PSEUDO_SALT")
    if not salt:
        raise SystemExit("PSEUDO_SALT manquant.")
    pseudonym = tf.pseudonym_py(args.exploitant, salt)

    spark = SparkSession.builder.appName("agridata-gdpr-erase").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if args.vacuum:
        spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    for name, path in TABLES.items():
        if not os.path.isdir(os.path.join(path, "_delta_log")):
            print(f"{name} : table absente, ignorée.")
            continue
        target = f"delta.`{path}`"
        before = spark.sql(f"SELECT COUNT(*) FROM {target} WHERE exploitant_id = '{pseudonym}'").first()[0]
        if not args.dry_run and before:
            spark.sql(f"DELETE FROM {target} WHERE exploitant_id = '{pseudonym}'")
            if args.vacuum:
                spark.sql(f"VACUUM {target} RETAIN 0 HOURS")
        after = before if args.dry_run else spark.sql(
            f"SELECT COUNT(*) FROM {target} WHERE exploitant_id = '{pseudonym}'").first()[0]
        print(f"{name} : {before} lignes pour le pseudonyme {pseudonym} -> {after} après "
              f"{'(simulation)' if args.dry_run else 'suppression'}.")


if __name__ == "__main__":
    main()

