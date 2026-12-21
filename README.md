# RetailPulse

A data platform on H&M's real retail data: 31.8 million purchases by 1.37 million customers of 105,542 articles, 2018 to 2020. It covers data warehousing, big data processing and data mining end to end, on free infrastructure:

- **Lakehouse:** bronze, silver and gold Delta Lake layers, built with Spark.
- **Warehouse:** a Kimball star schema built with dbt.
- **Data quality** checks.
- **OLAP** queries.
- **Streaming** with Kafka and Spark Structured Streaming.
- **Data mining** with Spark MLlib, including a recommender scored with the competition's own metric.

The full plan, with each concept and where it is implemented, is in [`docs/plan.md`](docs/plan.md).

| Phase | Contents | Status |
|---|---|---|
| 1. Lakehouse and warehouse | Spark + Delta ingestion (bronze → silver → gold), dbt star schema, tests, SCD2, OLAP, analysis, Tableau extracts | in progress |
| 2. Mining | association rules, segments, repeat-purchase classifier, recommender (MAP@12), forecast, text similarity, anomalies | planned |
| 3. Streaming and orchestration | Kafka replay, Structured Streaming, Redis serving, Airflow | planned |

## Data

[H&M Personalized Fashion Recommendations](https://www.kaggle.com/competitions/h-and-m-personalized-fashion-recommendations), Kaggle, 2022.
- The data belongs to H&M and is used here non-commercially under the competition's rules.
- It is never stored in this repository. Accept the rules on Kaggle, then download it with the Kaggle API.

Two findings from profiling the files shape the cleaning rules:
- **Unknown postcode.** One hashed postcode is shared by 120,303 customers (8.8 %). That is a placeholder for an unknown postcode, not a place.
- **Names repeat in the product hierarchy.** 22 department names are each used by several department numbers, so every hierarchy level is keyed by its code, not its name.

## Run the tests

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest          # local Spark on tiny fixtures; needs Java 17 or later
```
