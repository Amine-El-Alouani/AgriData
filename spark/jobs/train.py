"""Entraîne le modèle « faut-il irriguer demain ? », le suit dans MLflow et score le dernier jour.

Découpage temporel (les derniers jours servent de test), poids de classes, comparaison avec la règle
de base « humidité minimale du jour sous le seuil de la culture ». Sortie : table de recommandations J+1.
"""

import argparse
import json
import os
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

LABEL = "irrigate_next_day"
CATEGORICAL = ["culture", "zone", "type_sol"]
NUMERIC = [
    "soil_moisture_avg", "soil_moisture_min", "soil_moisture_max", "soil_temp_avg", "moisture_min_lag1",
    "moisture_delta_1d", "moisture_avg_roll3", "moisture_avg_roll7", "seuil_humidite", "gap_to_threshold",
    "water_need_mm", "irrigation_mm", "irrigated_today", "irrigation_days_3d", "irrigation_days_7d",
    "rain_mm", "rain_sum_3d", "rain_sum_7d", "et0_mm", "et0_sum_3d", "air_temp_c", "radiation",
    "rain_next_day", "et0_next_day",
]
FORECAST = ["rain_next_day", "et0_next_day"]


def class_metrics(df: DataFrame, score_col: str, threshold: float) -> dict:
    """Précision, rappel et F1 de la classe « irriguer » pour un seuil donné."""
    counts = df.select(
        F.sum(((F.col(score_col) >= threshold) & (F.col(LABEL) == 1)).cast("int")).alias("tp"),
        F.sum(((F.col(score_col) >= threshold) & (F.col(LABEL) == 0)).cast("int")).alias("fp"),
        F.sum(((F.col(score_col) < threshold) & (F.col(LABEL) == 1)).cast("int")).alias("fn"),
    ).first()
    tp, fp, fn = (counts[k] or 0 for k in ("tp", "fp", "fn"))
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"precision": precision, "recall": recall, "f1": f1}


def auc(df: DataFrame, score_col: str, metric: str) -> float:
    return BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol=score_col, metricName=metric).evaluate(df)


def feature_importances(model, sample: DataFrame) -> dict:
    """Importance par variable d'origine (les colonnes one-hot sont regroupées sous le nom de la variable)."""
    attrs = model.transform(sample).schema["features"].metadata["ml_attr"]["attrs"]
    slots = sorted((a for group in attrs.values() for a in group), key=lambda a: a["idx"])
    values = model.stages[-1].featureImportances.toArray()
    result: dict = {}
    for slot in slots:
        name = slot["name"].split("_oh_")[0] if "_oh" in slot["name"] else slot["name"]
        result[name] = result.get(name, 0.0) + float(values[slot["idx"]])
    return dict(sorted(result.items(), key=lambda kv: -kv[1]))


def init_mlflow(uri: str, experiment: str):
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "1")
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "10")
    try:
        import mlflow

        mlflow.set_tracking_uri(uri)
        mlflow.set_experiment(experiment)
        return mlflow
    except Exception as exc:  # MLflow absent ou injoignable : on continue sans suivi
        print(f"[train] ATTENTION : MLflow indisponible ({exc}); suivi désactivé pour ce run.", flush=True)
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Entraînement ML AgriData")
    parser.add_argument("--features", default="/data/delta/gold/ml_features")
    parser.add_argument("--recommendations", default="/data/delta/gold/irrigation_recommendations")
    parser.add_argument("--model-path", default="/data/models/irrigation_classifier")
    parser.add_argument("--format", choices=("delta", "parquet"), default="delta")
    parser.add_argument("--model", choices=("gbt", "rf"), default="gbt")
    parser.add_argument("--exclude", default="", help="variables à retirer, séparées par des virgules")
    parser.add_argument("--no-forecast", action="store_true", help="retire rain_next_day et et0_next_day")
    parser.add_argument("--test-fraction", type=float, default=0.2, help="part des derniers jours réservée au test")
    parser.add_argument("--threshold", type=float, default=0.5)
    parser.add_argument("--mlflow-uri", default=os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    parser.add_argument("--experiment", default="agridata-irrigation")
    parser.add_argument("--no-mlflow", action="store_true")
    parser.add_argument("--require-mlflow", action="store_true", help="échouer si le run n'est pas enregistré dans MLflow")
    parser.add_argument("--metrics-out", default="/data/reports/ml/metrics.json", help="métriques lues par Grafana")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    dropped = {c.strip() for c in args.exclude.split(",") if c.strip()} | (set(FORECAST) if args.no_forecast else set())
    unknown = dropped - set(NUMERIC + CATEGORICAL)
    if unknown:
        raise SystemExit(f"Variables inconnues dans --exclude : {sorted(unknown)}")
    numeric = [c for c in NUMERIC if c not in dropped]
    categorical = [c for c in CATEGORICAL if c not in dropped]

    spark = SparkSession.builder.appName("agridata-train").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    data = spark.read.format(args.format).load(args.features)
    last_day = data.agg(F.max("day")).first()[0]
    to_score = data.filter(F.col("day") == last_day)
    labeled = data.filter(F.col(LABEL).isNotNull()).dropna(subset=numeric)

    # Découpage temporel : jamais de jours de test antérieurs à des jours d'entraînement
    days = [r["day"] for r in labeled.select("day").distinct().orderBy("day").collect()]
    if len(days) < 10:
        raise SystemExit(f"Pas assez de jours ({len(days)}) pour un découpage temporel ; générer plus d'historique.")
    cutoff = days[int(len(days) * (1 - args.test_fraction))]
    train, test = labeled.filter(F.col("day") < cutoff), labeled.filter(F.col("day") >= cutoff).cache()

    n_train = train.count()
    n_pos = train.filter(F.col(LABEL) == 1).count()
    weights = {1.0: n_train / (2 * max(n_pos, 1)), 0.0: n_train / (2 * max(n_train - n_pos, 1))}
    train = train.withColumn("weight", F.when(F.col(LABEL) == 1, weights[1.0]).otherwise(weights[0.0]))
    n_test = test.count()
    print(f"[train] train {n_train} lignes (positifs {n_pos / n_train:.3f}), test {n_test} lignes, test à partir du {cutoff}", flush=True)

    stages = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in categorical]
    stages.append(OneHotEncoder(inputCols=[f"{c}_idx" for c in categorical], outputCols=[f"{c}_oh" for c in categorical]))
    stages.append(VectorAssembler(inputCols=numeric + [f"{c}_oh" for c in categorical], outputCol="features", handleInvalid="keep"))
    if args.model == "gbt":
        stages.append(GBTClassifier(labelCol=LABEL, featuresCol="features", weightCol="weight", maxIter=50, maxDepth=5, seed=args.seed))
    else:
        stages.append(RandomForestClassifier(labelCol=LABEL, featuresCol="features", weightCol="weight", numTrees=100, maxDepth=8, seed=args.seed))
    model = Pipeline(stages=stages).fit(train)

    def with_probability(df: DataFrame) -> DataFrame:
        return model.transform(df).withColumn("probability_irrigate", vector_to_array("probability")[1])

    scored_test = with_probability(test).withColumn("baseline_score", -F.col("gap_to_threshold")).cache()
    metrics = {
        "auc_roc": auc(scored_test, "probability_irrigate", "areaUnderROC"),
        "auc_pr": auc(scored_test, "probability_irrigate", "areaUnderPR"),
        "baseline_auc_roc": auc(scored_test, "baseline_score", "areaUnderROC"),
        "baseline_auc_pr": auc(scored_test, "baseline_score", "areaUnderPR"),
        "positive_rate_test": test.filter(F.col(LABEL) == 1).count() / max(n_test, 1),
    }
    metrics.update(class_metrics(scored_test, "probability_irrigate", args.threshold))
    # Règle de base : irriguer si l'humidité minimale du jour est sous le seuil (-gap > 0)
    metrics.update({f"baseline_{k}": v for k, v in class_metrics(scored_test, "baseline_score", 1e-9).items()})
    for name, value in metrics.items():
        print(f"[train] {name:>20} = {value:.4f}", flush=True)

    importances = feature_importances(model, test.limit(50))
    print("[train] variables les plus utiles :", ", ".join(f"{k}={v:.3f}" for k, v in list(importances.items())[:8]), flush=True)

    model.write().overwrite().save(args.model_path)
    tracked = False
    if not args.no_mlflow and (mlflow := init_mlflow(args.mlflow_uri, args.experiment)):
        try:
            with mlflow.start_run(run_name=f"{args.model}-test-from-{cutoff}"):
                mlflow.log_params({"model": args.model, "cutoff_day": str(cutoff), "threshold": args.threshold,
                                   "n_train": n_train, "n_numeric": len(numeric), "excluded": ",".join(sorted(dropped)) or "none",
                                   "class_weight_pos": round(weights[1.0], 4), "class_weight_neg": round(weights[0.0], 4)})
                mlflow.log_metrics(metrics)
                mlflow.log_dict(importances, "feature_importances.json")
                mlflow.spark.log_model(model, artifact_path="model")
            tracked = True
            print(f"[train] run MLflow enregistré sur {args.mlflow_uri}", flush=True)
        except Exception as exc:
            print(f"[train] ATTENTION : échec du log MLflow ({exc}); le modèle reste dans {args.model_path}", flush=True)

    if args.require_mlflow and not tracked:
        raise SystemExit("[train] ÉCHEC : run non enregistré dans MLflow (--require-mlflow).")

    # Recommandations pour le lendemain du dernier jour observé
    if to_score.count():
        recs = (
            with_probability(to_score)
            .withColumn("target_day", F.date_add("day", 1))
            .withColumn("recommend_irrigation", F.col("probability_irrigate") >= args.threshold)
            .withColumn("priority_rank", F.row_number().over(Window.orderBy(F.col("probability_irrigate").desc())))
            .select("target_day", "parcel_id", "culture", "zone", "soil_moisture_min", "seuil_humidite",
                    "rain_next_day", "forecast_missing", "probability_irrigate", "recommend_irrigation", "priority_rank")
        )
        recs.write.format(args.format).mode("overwrite").option("overwriteSchema", "true").save(args.recommendations)
        if to_score.filter(F.col("forecast_missing") == 1).count():
            print("[train] NB : prévision de météo J+1 indisponible pour le dernier jour -> hypothèse sans pluie.", flush=True)
        recs.orderBy("priority_rank").show(10, truncate=False)
        metrics["recommended_parcels"] = recs.filter("recommend_irrigation").count()

    try:
        report = Path(args.metrics_out)
        report.parent.mkdir(parents=True, exist_ok=True)
        report.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    except OSError as exc:  # hors Docker, /data n'est pas forcément inscriptible
        print(f"[train] ATTENTION : métriques non écrites dans {args.metrics_out} ({exc})", flush=True)


if __name__ == "__main__":
    main()
