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

1. **Lakehouse and warehouse.** Ingestion to bronze, silver and gold with Spark and Delta, the dbt star schema, tests, SCD2, OLAP, the business analysis, and Tableau extracts with a build guide.
2. **Mining.** Association rules, segments, the repeat-purchase classifier, the recommender with MAP@12, the forecast, text similarity and anomaly detection.
3. **Streaming and orchestration.** Kafka replay, Structured Streaming, Redis serving, and the Airflow DAG.

## Open before Phase 1

- Accept the competition rules on Kaggle with the firefox0331 account: kaggle.com/competitions/h-and-m-personalized-fashion-recommendations/rules. Until then, downloads return "You don't have access".
- Confirm the repo name (RetailPulse) and creating it as a public GitHub repo.
