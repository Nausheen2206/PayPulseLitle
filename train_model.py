import json
from pathlib import Path

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (
    OneHotEncoder,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


TRANSACTIONS_PATH = Path("data/gold/transactions")
MODEL_ROOT = Path("models")
METRICS_PATH = Path("data/ml_metrics.json")
PREDICTIONS_PATH = Path("data/ml_test_predictions")

CATEGORICAL_FEATURES = ["bank", "rail"]
NUMERIC_FEATURES = [
    "amount",
    "hour",
    "is_new_device_numeric",
    "bank_recent_failure_rate",
]
FEATURE_INPUTS = CATEGORICAL_FEATURES + NUMERIC_FEATURES
FORBIDDEN_FEATURES = {
    "response_time_ms",
    "bank_response_time_ms",
    "error_code",
    "bank_error_code",
    "bank_status",
    "response_time",
    "failed",
    "label",
}


def build_pipeline(classifier, use_scaler):
    if FORBIDDEN_FEATURES.intersection(FEATURE_INPUTS):
        raise AssertionError("A response outcome or label leaked into ML features")
    stages = [
        StringIndexer(
            inputCols=CATEGORICAL_FEATURES,
            outputCols=["bank_index", "rail_index"],
            handleInvalid="keep",
        ),
        OneHotEncoder(
            inputCols=["bank_index", "rail_index"],
            outputCols=["bank_one_hot", "rail_one_hot"],
            handleInvalid="keep",
        ),
        VectorAssembler(
            inputCols=[
                "bank_one_hot",
                "rail_one_hot",
                *NUMERIC_FEATURES,
            ],
            outputCol="raw_features",
            handleInvalid="error",
        ),
    ]
    if use_scaler:
        stages.append(
            StandardScaler(
                inputCol="raw_features",
                outputCol="features",
                withMean=False,
                withStd=True,
            )
        )
    else:
        stages.append(
            VectorAssembler(
                inputCols=["raw_features"],
                outputCol="features",
            )
        )
    stages.append(classifier)
    return Pipeline(stages=stages)


def confusion_metrics(predictions):
    counts = {
        (row["label"], row["prediction"]): row["count"]
        for row in (
            predictions.groupBy("label", "prediction")
            .count()
            .collect()
        )
    }
    true_positive = int(counts.get((1.0, 1.0), 0))
    true_negative = int(counts.get((0.0, 0.0), 0))
    false_positive = int(counts.get((0.0, 1.0), 0))
    false_negative = int(counts.get((1.0, 0.0), 0))
    recall = (
        true_positive / (true_positive + false_negative)
        if true_positive + false_negative
        else 0.0
    )
    precision = (
        true_positive / (true_positive + false_positive)
        if true_positive + false_positive
        else 0.0
    )
    return {
        "confusion_matrix": {
            "true_negative": true_negative,
            "false_positive": false_positive,
            "false_negative": false_negative,
            "true_positive": true_positive,
        },
        "recall": recall,
        "precision": precision,
    }


def score_model(model, frame, evaluator, name, split_name):
    predictions = model.transform(frame).cache()
    try:
        metrics = {
            "roc_auc": evaluator.setMetricName("areaUnderROC").evaluate(predictions),
            "pr_auc": evaluator.setMetricName("areaUnderPR").evaluate(predictions),
            **confusion_metrics(predictions),
        }
        print(
            f"[{name}/{split_name}] ROC-AUC={metrics['roc_auc']:.4f}, "
            f"PR-AUC={metrics['pr_auc']:.4f}, "
            f"recall={metrics['recall']:.4f}, "
            f"confusion={metrics['confusion_matrix']}"
        )
        return metrics, predictions
    finally:
        predictions.unpersist()


def main():
    if not TRANSACTIONS_PATH.is_dir():
        raise FileNotFoundError(
            f"Gold training data is missing: {TRANSACTIONS_PATH}; run etl.py first."
        )

    spark = (
        SparkSession.builder.master("local[4]")
        .appName("paypulse_failure_prediction")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    data = (
        spark.read.parquet(TRANSACTIONS_PATH.as_posix())
        .filter(F.col("failed").isNotNull())
        .filter(
            F.col("event_time").isNotNull()
            & F.col("amount").isNotNull()
            & (F.col("amount") > 0)
            & F.col("bank").isNotNull()
            & F.col("rail").isNotNull()
            & F.col("hour").isNotNull()
            & F.col("bank_recent_failure_rate").isNotNull()
        )
        .withColumn("label", F.col("failed").cast("double"))
        .withColumn("is_new_device_numeric", F.col("is_new_device").cast("double"))
        .fillna({"is_new_device_numeric": 0.0})
        .select(
            "event_time",
            "transaction_id",
            "label",
            *FEATURE_INPUTS,
        )
        .cache()
    )
    total = data.count()
    positive = data.filter(F.col("label") == 1.0).count()
    if positive == 0 or positive == total:
        raise ValueError(
            f"Training requires both successful and failed outcomes; "
            f"found {positive} positive labels in {total} records."
        )

    cutoffs = data.select(
        F.col("event_time").cast("long").alias("event_epoch")
    ).approxQuantile("event_epoch", [0.70, 0.85], 0.001)
    if len(cutoffs) != 2 or cutoffs[0] >= cutoffs[1]:
        raise ValueError("Could not create chronological train/validation/test splits")
    train_cutoff, validation_cutoff = cutoffs

    train = data.filter(F.col("event_time").cast("long") < train_cutoff).cache()
    validation = data.filter(
        (F.col("event_time").cast("long") >= train_cutoff)
        & (F.col("event_time").cast("long") < validation_cutoff)
    ).cache()
    test = data.filter(F.col("event_time").cast("long") >= validation_cutoff).cache()
    train_count = train.count()
    validation_count = validation.count()
    test_count = test.count()
    if min(train_count, validation_count, test_count) == 0:
        raise ValueError(
            "Time-based split produced an empty partition; "
            f"train={train_count}, validation={validation_count}, test={test_count}."
        )

    train_positive = train.filter(F.col("label") == 1.0).count()
    train_negative = train_count - train_positive
    if min(train_positive, train_negative) == 0:
        raise ValueError(
            "Training partition must contain both classes for class weighting."
        )
    weighted_train = train.withColumn(
        "class_weight",
        F.when(
            F.col("label") == 1.0,
            F.lit(train_count / (2.0 * train_positive)),
        ).otherwise(F.lit(train_count / (2.0 * train_negative))),
    ).cache()

    print(
        f"Time split: train={train_count}, validation={validation_count}, "
        f"test={test_count}; training failures={train_positive}, "
        f"successes={train_negative}"
    )

    models = {
        "logistic_regression": build_pipeline(
            LogisticRegression(
                labelCol="label",
                featuresCol="features",
                weightCol="class_weight",
                maxIter=50,
                regParam=0.01,
            ),
            use_scaler=True,
        ),
        "gbt": build_pipeline(
            GBTClassifier(
                labelCol="label",
                featuresCol="features",
                weightCol="class_weight",
                maxIter=30,
                maxDepth=5,
                seed=42,
            ),
            use_scaler=False,
        ),
    }
    evaluator = BinaryClassificationEvaluator(
        labelCol="label",
        rawPredictionCol="rawPrediction",
    )
    results = {}
    fitted_models = {}
    validation_predictions = {}

    for name, pipeline in models.items():
        model = pipeline.fit(weighted_train)
        fitted_models[name] = model
        validation_metrics, predictions = score_model(
            model, validation, evaluator, name, "validation"
        )
        results[name] = {"validation": validation_metrics}
        validation_predictions[name] = predictions

    selected_model_name = max(
        results,
        key=lambda name: results[name]["validation"]["pr_auc"],
    )
    MODEL_ROOT.mkdir(parents=True, exist_ok=True)
    for name, model in fitted_models.items():
        model_path = MODEL_ROOT / name
        model.write().overwrite().save(model_path.as_posix())
        PipelineModel.load(model_path.as_posix())

    selected_path = MODEL_ROOT / "selected_pipeline"
    fitted_models[selected_model_name].write().overwrite().save(
        selected_path.as_posix()
    )
    PipelineModel.load(selected_path.as_posix())

    selected_test_predictions = None
    for name, model in fitted_models.items():
        test_metrics, predictions = score_model(model, test, evaluator, name, "test")
        results[name]["test"] = test_metrics
        if name == selected_model_name:
            selected_test_predictions = predictions

    if selected_test_predictions is not None:
        selected_test_predictions.select(
            "transaction_id",
            "event_time",
            "label",
            "prediction",
            "probability",
            "bank",
            "rail",
            "amount",
            "hour",
            "is_new_device_numeric",
            "bank_recent_failure_rate",
        ).write.mode("overwrite").parquet(PREDICTIONS_PATH.as_posix())

    report = {
        "selected_model": selected_model_name,
        "feature_columns": FEATURE_INPUTS,
        "excluded_outcome_columns": sorted(FORBIDDEN_FEATURES),
        "time_cutoffs_epoch_seconds": {
            "train_before": int(train_cutoff),
            "validation_before": int(validation_cutoff),
        },
        "row_counts": {
            "total": total,
            "train": train_count,
            "validation": validation_count,
            "test": test_count,
            "train_failures": train_positive,
            "train_successes": train_negative,
        },
        "models": results,
    }
    METRICS_PATH.parent.mkdir(parents=True, exist_ok=True)
    METRICS_PATH.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"Selected model: {selected_model_name}")
    print(f"Model metrics written to {METRICS_PATH}")

    weighted_train.unpersist()
    train.unpersist()
    validation.unpersist()
    test.unpersist()
    data.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
