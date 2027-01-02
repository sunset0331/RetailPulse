# RetailPulse: plan

A data platform on H&M's real retail data. It covers data warehousing, big data processing and data mining end to end, on free infrastructure.

Agreed 2026-12-21. It replaces the earlier Olist analytics idea. Olist's 125 MB, 97 % one-time buyers and single-item orders are too small for Spark or Kafka and too thin for mining.

## Data

[H&M Personalized Fashion Recommendations](https://www.kaggle.com/competitions/h-and-m-personalized-fashion-recommendations) (Kaggle, 2022):

| File | Contents |
|---|---|
| `transactions_train.csv` | 31.8 million purchases, Sep 2018 to Sep 2020: date, customer, article, price, sales channel |
| `customers.csv` | 1.37 million customers: age, club membership, news frequency, postal code (hashed) |
| `articles.csv` | 105,542 articles in a 6-level hierarchy (index → section → department → product group → product type → product), colours and text descriptions |
| `images/` | one photo per article |

It is competition data:
- Accept the rules once on Kaggle (account firefox0331).
- Never commit the data. The code downloads it.
- Use it non-commercially and credit H&M and Kaggle.

## Architecture

```
          batch (Spark on Kaggle / Databricks Free)                streaming (Codespaces)
CSV ──► bronze (Delta) ──► silver (Delta) ──► gold (Delta)       Kafka ──► Structured Streaming
          raw, typed         cleaned,            star-schema       replay       windows + watermarks
          partitioned        conformed           inputs              │              │
                                                    │                └──► Redis (serving) ◄── recommendations
                                                    ▼
                                       dbt on DuckDB: star schema, tests, SCD2, OLAP
                                                    │
                                 analysis ── mining (Spark MLlib) ── Tableau Public
                                                    ▲
                                 Airflow DAG: ingest → transform → test → mine → refresh
```

## Concepts and where each shows

| Area | Implementation |
|---|---|
| Data lake / lakehouse | Bronze / silver / gold layers in Delta Lake: ACID writes, time travel, schema evolution, `MERGE` upserts, Parquet partitioned by month |
| Big data processing | PySpark: partitioning, broadcast joins, skew from very popular articles, caching, Adaptive Query Execution (AQE), and reading the Spark UI. One explicit MapReduce job (RDD map / reduceByKey) counts articles bought together |
| ETL vs ELT | ETL: Python cleaning before load where it fits. ELT: raw data loaded first, then transformed in the warehouse with dbt. The README explains when to use which |
| Dimensional modelling | Kimball star schema with the grain stated for every table. `fact_sales` is one row per purchase line. Dimensions: customer, article (the product hierarchy as drill-down levels), channel, date |
| SCD type 2 | dbt snapshots on customers and articles. The data is a single snapshot, so the mechanism is shown on a documented fixture |
| Data quality | dbt tests (unique, not null, relationships, accepted values) plus reconciliation of raw and warehouse row counts and revenue totals |
| OLAP | Roll-up, drill-down, slice, dice and pivot, using `ROLLUP`, `CUBE` and `GROUPING SETS` over the product hierarchy and time |
| Lineage and docs | dbt docs site with the lineage graph |
| Streaming | Purchases replayed in event-time order into Kafka (Redpanda), then Spark Structured Streaming computes trending articles per hour (event-time windows, watermarks, late data), sinking to Delta and Redis |
| NoSQL serving / lambda architecture | Redis holds trending items and per-customer recommendations; the batch layer and the speed layer feed it |
| Orchestration | Airflow DAG with retries and data-quality gates |
| Association rules | FP-Growth (Spark MLlib) on baskets (purchases by one customer on one day), at product-type level |
| Clustering | K-means customer segments on recency, frequency, monetary value and category mix |
| Classification | Will a customer buy again in the next 4 weeks? Time-based split, no leakage |
| Recommendation | ALS (Spark MLlib) and an "often bought together" model against a popularity baseline, scored with MAP@12 on the final week (the competition's metric, so the score has public reference points) |
| Forecasting | Weekly sales per department, with a rolling-origin backtest against seasonal naive |
| Text mining | TF-IDF on article descriptions to find similar items |
| Anomaly detection | Unusual sales spikes per article or department |
| BI | Tableau Public dashboard: the user publishes it from prepared extracts and a build guide |

## Infrastructure (free)

- **Spark batch:** Kaggle CPU kernels (4 cores, 30 GB RAM, competition data attached), or Databricks Free Edition (serverless; limits apply).
- **Kafka, Redis and Airflow:** GitHub Codespaces. It gives Docker in the cloud, with 120 core-hours a month free (about 30 hours on 4 cores).
- **The Mac (8 GB):** code, tests on small samples, dbt on DuckDB over sampled gold tables. Nothing heavy.

## Phases (each one finished on its own)

1. **Lakehouse and warehouse: done** (PRs #1 to #5, December 2026).
   - **Lakehouse and warehouse:** bronze and silver with Spark and Delta, the dbt star schema with 35 tests, SCD2 on fixtures, OLAP, five business analyses.
   - **Experiments:** the Spark and Delta experiments and the MapReduce co-occurrence.
   - **Output:** eight charts, Tableau extracts with a build guide, the architecture and lineage docs.
   - **Changes from the plan:**
     - The gold layer became the dbt star schema in DuckDB, read from silver through `delta_scan`, instead of a third Delta layer.
     - RFM became a dbt model.
     - Z-ordering is reported as giving no speed-up at this size.
   - **Open:** publishing the dashboard on Tableau Public (the user's step, with `docs/tableau_guide.md`).
2. **Mining: done** (agreed 2026-12-26, finished 2027-01-02; write-up in [`mining.md`](mining.md)). One Kaggle CPU kernel, `retailpulse-mining`, rebuilds bronze and silver from the CSVs and then mines, so every result traces to one commit. The Mac only runs unit tests on hand-built data where the answer is known.
   - **One time split for everything.** The data ends on Tuesday 22 September 2020. No model sees the period it is scored on:

     | Use | Learns from | Scored on |
     |---|---|---|
     | Recommender, tuning | before 9 Sep | 9 to 15 Sep |
     | Recommender, final score | before 16 Sep | 16 to 22 Sep, scored once, never tuned on |
     | Repeat-purchase classifier, training | history before 29 Jul | bought from 29 Jul to 25 Aug? |
     | Repeat-purchase classifier, test | history before 26 Aug | bought from 26 Aug to 22 Sep? |
     | Forecast | each origin sees only its past | the next 1 to 4 weeks, over the last 12 weeks |

   - **Part 1, basket rules: done.** FP-Growth on the customer-day baskets at product-type level, with support, confidence, lift and 3-item sets. Two checks: its pair counts must equal Phase 1's MapReduce counts exactly, and rules mined on the first year are measured again on the second.
   - **Part 2, segments and repeat purchase: done.** One point-in-time feature builder (features as of a date, from purchases before it, with a test that later purchases change nothing). K-means segments chosen by silhouette and compared with the dbt RFM segments. A will-they-buy-again-in-4-weeks classifier (logistic regression and gradient-boosted trees) against a recency-only rule, scored with ROC-AUC, PR-AUC, calibration and top-decile lift.
   - **Part 3, recommender: done** (results in `outputs/mining/recommend/`). Popularity, the customer's recent items, items bought together with them, ALS on implicit feedback, and TF-IDF similar items, each alone and blended, scored with MAP@12 and split by new, lapsed and active customers.
     - **Change from the plan:** similar items come from exact cosine (a sparse matrix product), not LSH. The TF-IDF vectors hold about 20 terms in 65,536 dimensions, so random projections put almost every article within a few thousandths of the others, and Spark's bucketed random projection (which ORs its hash tables) cannot keep neighbours together without pairing most unrelated articles.
     - **Result:** on the final week the blend scores MAP@12 0.0273 (repurchase alone 0.0263, popularity 0.0088); almost all of the signal is in active buyers.
   - **Part 4, forecast and anomalies: done** (results in `outputs/mining/forecast/`). Spark condenses the lines into weekly department series; pandas and scikit-learn model them, because the result is small. Gradient boosting with lags against naive and seasonal naive, with WAPE and MASE per horizon. Robust z-scores (median and MAD) flag unusual weeks, checked against the calendar; unexplained ones are labelled so.
     - **Result:** 251 of 299 departments (99.5 % of units). Gradient boosting has the lowest WAPE at every horizon (19.7 % one week ahead, 30.6 % four weeks ahead, against 22.2 % and 44.3 % for naive). The only company-wide unusual week is Black Friday 2019.
     - **Limit:** the score compares a week with its neighbours, so it finds one-week spikes. The two-week summer sales (the largest weeks in both years) and the spring-2020 closures move sales over several weeks and are not flagged; a seasonal baseline or level-shift test would be needed for those.
   - **Part 5, docs: done.** `docs/mining.md`, the README section with charts, and this plan.
   - **Left out on purpose:** a learning-to-rank model (the competition winners' approach; it would double Part 3) and product images (they need a GPU).
3. **Streaming and orchestration.** Kafka replay, Structured Streaming, Redis serving, and the Airflow DAG.
