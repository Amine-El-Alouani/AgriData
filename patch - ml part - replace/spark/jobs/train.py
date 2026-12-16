"""Entraîne le modèle « irrigation demain ? », le suit dans MLflow et score le dernier jour.

Découpage temporel (les derniers jours servent de test), poids de classes, comparaison avec la règle
de base « humidité du jour < seuil de la culture ». Sortie : table de recommandations pour J+1.
"""

import argparse
import os

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

LABEL = "irrigate_next_day"
CATEGORICAL = ["culture", "zone"]
NUMERIC = [
    "soil_moisture_avg", "soil_moisture_min", "soil_moisture_last", "moisture_last_lag1", "moisture_delta_1d",
    "moisture_avg_roll3", "moisture_avg_roll7", "seuil_humidite", "gap_to_threshold", "water_need_mm",
    "irrigated_today", "irrigation_days_3d", "irrigation_days_7d", "rain_mm", "rain_sum_3d",
    "et0_mm", "et0_sum_3d", "temp_c", "radiation", "weather_missing",
]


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
    evaluator = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol=score_col, metricName=metric)
    return evaluator.evaluate(df)


def init_mlflow(uri: str, experiment: str):
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_MAX_RETRIES", "1")
    os.environ.setdefault("MLFLOW_HTTP_REQUEST_TIMEOUT", "10")
    try:
        import mlflow

        mlflow.set_tracking_uri(uri)
        mlflow.set_experiment(experiment)
        return mlflow
    except Exception as exc:  # MLflow absent ou injoignable : on continue sans suivi
        print(f"[train] ATTENTION : MLflow indisponible ({exc}); suivi désactivé pour ce run.")
        return None


def main() -> None:
    parser = argparse.ArgumentParser(description="Entraînement ML AgriData")
    parser.add_argument("--features", default="/data/delta/gold/ml_features")
    parser.add_argument("--recommendations", default="/data/delta/gold/irrigation_recommendations")
    parser.add_argument("--model-path", default="/data/models/irrigation_classifier")
    parser.add_argument("--format", choices=("delta", "parquet"), default="delta")
    parser.add_argument("--model", choices=("gbt", "rf"), default="gbt")
    parser.add_argument("--test-fraction", type=float, default=0.2, help="part des derniers jours réservée au test")
    parser.add_argument("--threshold", type=float, default=0.5)
    parser.add_argument("--mlflow-uri", default=os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    parser.add_argument("--experiment", default="agridata-irrigation")
    parser.add_argument("--no-mlflow", action="store_true")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("agridata-train").getOrCreate()
    data = spark.read.format(args.format).load(args.features)
    labeled = data.filter(F.col(LABEL).isNotNull()).dropna(subset=NUMERIC)
    to_score = data.filter(F.col(LABEL).isNull())

    # Découpage temporel : jamais de jours de test antérieurs à des jours d'entraînement
    days = [r["day"] for r in labeled.select("day").distinct().orderBy("day").collect()]
    if len(days) < 10:
        raise SystemExit(f"Pas assez de jours ({len(days)}) pour un découpage temporel ; générer plus d'historique.")
    cutoff = days[int(len(days) * (1 - args.test_fraction))]
    train, test = labeled.filter(F.col("day") < cutoff), labeled.filter(F.col("day") >= cutoff)

    n_train = train.count()
    n_pos = train.filter(F.col(LABEL) == 1).count()
    n_neg = n_train - n_pos
    weights = {1.0: n_train / (2 * max(n_pos, 1)), 0.0: n_train / (2 * max(n_neg, 1))}
    weight_col = F.when(F.col(LABEL) == 1, weights[1.0]).otherwise(weights[0.0])
    train = train.withColumn("weight", weight_col)
    print(f"[train] train {n_train} lignes (positifs {n_pos / n_train:.3f}), test {test.count()} lignes, coupure au {cutoff}")

    stages = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CATEGORICAL]
    stages.append(OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL], outputCols=[f"{c}_oh" for c in CATEGORICAL]))
    stages.append(VectorAssembler(inputCols=NUMERIC + [f"{c}_oh" for c in CATEGORICAL], outputCol="features", handleInvalid="keep"))
    if args.model == "gbt":
        classifier = GBTClassifier(labelCol=LABEL, featuresCol="features", weightCol="weight", maxIter=50, maxDepth=5, seed=args.seed)
    else:
        classifier = RandomForestClassifier(labelCol=LABEL, featuresCol="features", weightCol="weight", numTrees=100, maxDepth=8, seed=args.seed)
    stages.append(classifier)
    model = Pipeline(stages=stages).fit(train)

    def with_probability(df: DataFrame) -> DataFrame:
        return model.transform(df).withColumn("probability_irrigate", vector_to_array("probability")[1])

    scored_test = with_probability(test).withColumn("baseline_score", -F.col("gap_to_threshold"))
    metrics = {
        "auc_roc": auc(scored_test, "probability_irrigate", "areaUnderROC"),
        "auc_pr": auc(scored_test, "probability_irrigate", "areaUnderPR"),
        "baseline_auc_roc": auc(scored_test, "baseline_score", "areaUnderROC"),
        "baseline_auc_pr": auc(scored_test, "baseline_score", "areaUnderPR"),
        "positive_rate_test": test.filter(F.col(LABEL) == 1).count() / max(test.count(), 1),
    }
    for name, value in class_metrics(scored_test, "probability_irrigate", args.threshold).items():
        metrics[name] = value
    # Règle de base : irriguer si l'humidité du jour est sous le seuil (gap < 0  <=>  -gap > 0)
    for name, value in class_metrics(scored_test, "baseline_score", 1e-9).items():
        metrics[f"baseline_{name}"] = value
    for name, value in metrics.items():
        print(f"[train] {name:>22} = {value:.4f}")

    assembler = model.stages[len(CATEGORICAL) + 1]
    importances = dict(zip(assembler.getInputCols(), [float(x) for x in model.stages[-1].featureImportances.toArray()[: len(assembler.getInputCols())]]))
    top = sorted(importances.items(), key=lambda kv: -kv[1])[:8]
    print("[train] features les plus utiles :", ", ".join(f"{k}={v:.3f}" for k, v in top))

    model.write().overwrite().save(args.model_path)
    if not args.no_mlflow and (mlflow := init_mlflow(args.mlflow_uri, args.experiment)):
        try:
            with mlflow.start_run(run_name=f"{args.model}-cutoff-{cutoff}"):
                mlflow.log_params({"model": args.model, "cutoff_day": str(cutoff), "threshold": args.threshold,
                                   "n_train": n_train, "n_features": len(NUMERIC), "class_weight_pos": weights[1.0],
                                   "class_weight_neg": weights[0.0]})
                mlflow.log_metrics(metrics)
                mlflow.log_dict(importances, "feature_importances.json")
                mlflow.spark.log_model(model, artifact_path="model")
            print(f"[train] run MLflow enregistré sur {args.mlflow_uri}")
        except Exception as exc:
            print(f"[train] ATTENTION : échec du log MLflow ({exc}); le modèle reste sauvegardé dans {args.model_path}")

    # Recommandations pour le lendemain du dernier jour observé
    if to_score.count():
        recs = (
            with_probability(to_score)
            .withColumn("target_day", F.date_add("day", 1))
            .withColumn("recommend_irrigation", F.col("probability_irrigate") >= args.threshold)
            .withColumn("priority_rank", F.row_number().over(Window.orderBy(F.col("probability_irrigate").desc())))
            .select("target_day", "parcel_id", "culture", "zone", "soil_moisture_last", "seuil_humidite",
                    "probability_irrigate", "recommend_irrigation", "priority_rank")
        )
        recs.write.format(args.format).mode("overwrite").option("overwriteSchema", "true").save(args.recommendations)
        recs.orderBy("priority_rank").show(10, truncate=False)


if __name__ == "__main__":
    main()
