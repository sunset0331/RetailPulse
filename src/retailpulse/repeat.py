"""
Will a customer buy again in the next 28 days?

  train  features as of 29 Jul 2020, label = bought anything from 29 Jul to 25 Aug
  test   features as of 26 Aug 2020, label = bought anything from 26 Aug to 22 Sep

(split.classifier_windows, on the full data.) Every customer with a purchase before the
window is in it, with no sampling, so the base rate and the probabilities are the real ones.

Models, all scored on the test window only:
  recency rule            score = -recency_days: what a CRM team would use without a model
  logistic regression     on standardised features, counts and money as log(1 + x)
  gradient-boosted trees  on the raw features (trees need neither scaling nor logs)
Both models are Spark MLlib, and their settings are fixed in advance: nothing is tuned on
the test window.

Metrics:
  ROC-AUC          the chance that a random buyer is ranked above a random non-buyer
  PR-AUC           area under the precision-recall curve (Spark's, by trapezoids); a
                   random ranking scores the base rate
  top-decile lift  the buy rate among the tenth ranked highest, over the base rate
  Brier score      mean squared error of the predicted probabilities
  calibration      in each tenth of the ranking, the mean predicted probability against
                   the observed buy rate; ECE is their gap, weighted by size
The rule ranks customers but gives no probabilities, so it has no Brier score or
calibration. Ties in the ranking (many customers share a recency) are broken by customer
id, so they fall into deciles arbitrarily but always the same way.

No class weights or resampling: they would distort the probabilities that calibration
checks.
"""

from __future__ import annotations

from typing import Dict, List, Tuple

from retailpulse import features

LOGGED: List[str] = features.COUNTS + features.MONEY
LOGISTIC_INPUTS: List[str] = [f"log_{c}" for c in LOGGED] + features.RATES
GBT = dict(maxIter=100, maxDepth=5, stepSize=0.1, subsamplingRate=0.8, seed=42)
DECILES = 10


def dataset(tx, articles, window):
    """Features as of the window's start, with its label."""
    feats = features.as_of(tx, articles, window.history_end)
    return feats.join(features.labels(feats, tx, window), "customer_id")


def with_logs(df):
    from pyspark.sql import functions as F

    return df.select("*", *[F.log1p(F.col(c).cast("double")).alias(f"log_{c}") for c in LOGGED])


def fit_logistic(train):
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import LogisticRegression
    from pyspark.ml.feature import StandardScaler, VectorAssembler

    return Pipeline(stages=[
        VectorAssembler(inputCols=LOGISTIC_INPUTS, outputCol="raw"),
        StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
        LogisticRegression(labelCol="bought", featuresCol="features", maxIter=100),
    ]).fit(with_logs(train))


def fit_gbt(train):
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import GBTClassifier
    from pyspark.ml.feature import VectorAssembler

    return Pipeline(stages=[
        VectorAssembler(inputCols=features.FEATURES, outputCol="features"),
        GBTClassifier(labelCol="bought", featuresCol="features", **GBT),
    ]).fit(train)


def scored(model, df, logs: bool = False):
    """customer_id, bought and score = the predicted probability of buying."""
    from pyspark.ml.functions import vector_to_array

    out = model.transform(with_logs(df) if logs else df)
    return out.select("customer_id", "bought", vector_to_array("probability")[1].alias("score"))


def recency_rule(df):
    from pyspark.sql import functions as F

    return df.select("customer_id", "bought", (-F.col("recency_days").cast("double")).alias("score"))


def deciles(scored_df) -> "pd.DataFrame":  # noqa: F821
    """Customers, buyers and mean score in each tenth of the ranking, highest scores first."""
    from pyspark.sql import Window, functions as F

    n = scored_df.count()
    rank = F.row_number().over(Window.orderBy(F.desc("score"), F.col("customer_id")))
    ranked = scored_df.withColumn("decile", F.floor((rank - 1) * DECILES / F.lit(n)).cast("int") + 1)
    return (ranked.groupBy("decile").agg(F.count(F.lit(1)).alias("customers"), F.sum("bought").alias("buyers"),
                                         F.mean("score").alias("mean_score"))
            .orderBy("decile").toPandas())


def evaluate(scored_df, probabilities: bool = True) -> Tuple[Dict, "pd.DataFrame"]:  # noqa: F821
    from pyspark.ml.evaluation import BinaryClassificationEvaluator
    from pyspark.sql import functions as F

    ev = lambda metric: BinaryClassificationEvaluator(  # noqa: E731
        rawPredictionCol="score", labelCol="bought", metricName=metric, numBins=0).evaluate(scored_df)
    table = deciles(scored_df)
    table["buy_rate"] = table.buyers / table.customers
    base = table.buyers.sum() / table.customers.sum()
    metrics = {"roc_auc": round(ev("areaUnderROC"), 4), "pr_auc": round(ev("areaUnderPR"), 4),
               "base_rate": round(float(base), 4),
               "top_decile_lift": round(float(table.buy_rate.iloc[0] / base), 2)}
    if probabilities:
        brier = scored_df.select(F.mean((F.col("score") - F.col("bought")) ** 2)).first()[0]
        gap = (table.mean_score - table.buy_rate).abs() * table.customers / table.customers.sum()
        metrics.update({"brier": round(float(brier), 4), "ece": round(float(gap.sum()), 4)})
    else:
        table["mean_score"] = float("nan")
    return metrics, table.round(4)


def importances(gbt_model, logistic_model) -> "pd.DataFrame":  # noqa: F821
    """GBT feature importances (sum to 1) and logistic coefficients on standardised inputs."""
    import pandas as pd

    gbt = gbt_model.stages[-1].featureImportances.toArray()
    coef = logistic_model.stages[-1].coefficients.toArray()
    lr_names = [c[4:] if c.startswith("log_") else c for c in LOGISTIC_INPUTS]
    table = pd.DataFrame({"feature": features.FEATURES, "gbt_importance": gbt})
    table = table.merge(pd.DataFrame({"feature": lr_names, "logistic_coefficient": coef}), on="feature")
    return table.sort_values("gbt_importance", ascending=False).round(4)
