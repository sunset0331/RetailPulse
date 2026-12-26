# RetailPulse

A data platform on H&M's real retail data: **31,788,324 purchases** by 1.37 million customers of 105,542 articles, September 2018 to September 2020. It takes the data from raw files to a tested Kimball star schema:
- **Lakehouse:** Spark and Delta Lake, in bronze and silver layers.
- **Warehouse:** dbt on DuckDB.
- **On top:** OLAP queries, business analysis and charts, plus extracts for a Tableau Public dashboard.

It runs on free infrastructure, and every number below comes from a committed result file produced at a recorded commit.

| Phase | Contents | Status |
|---|---|---|
| 1. Lakehouse and warehouse | Spark + Delta ingestion, dbt star schema with 35 tests, SCD2, OLAP, Spark and Delta experiments, business analysis, charts, Tableau extracts | **Done** |
| 2. Mining | association rules, segments, repeat-purchase classifier, recommender (MAP@12), forecast, text similarity, anomalies | planned |
| 3. Streaming and orchestration | Kafka replay, Structured Streaming, Redis serving, Airflow | planned |

## Results at a glance

**The pipeline, on the full data** (Kaggle CPU kernel, 4 cores; about 25 minutes from CSV to the tested warehouse):

| Step | Result |
|---|---|
| Bronze (raw Delta tables) | 31,788,324 rows loaded in 2.1 min, every column kept as written |
| Silver (cleaned) | 28,813,419 purchase lines; their units add up exactly to the bronze row count |
| Warehouse (dbt on DuckDB) | the star schema built in **32 s**; **all 45 dbt nodes pass**, 35 of them data tests |

**What the data says:**

- **Channel 2 is almost certainly online.**
  - From 25 March to 5 May 2020 it carried over 99.9 % of revenue, against a usual 74 %. H&M never says which channel is which.
  - Over the two years it carries 76 % of revenue, and its customers spend 2.1 times as much each.
- **Ladieswear is 66 % of revenue.** One section, Womens Everyday Collection, is 20 %.
- **RFM:** "Champions" are 27.5 % of customers and 67.4 % of revenue; "hibernating" customers are 29.6 % and 5.4 %.
- **Year over year (Oct 2019 to Sep 2020 against the year before):**
  - Sport grew 2 %, while Ladieswear, Menswear and Divided fell 10 to 14 %.
  - Baby/Children fell 62 %. That drop is large enough to need explaining (an assortment or catalogue change is as likely as demand), so it is reported, not interpreted.
- **Bikini tops and swimwear bottoms** share a basket 12 times more often than chance. Dresses and trousers share one less often than chance, a hint that one is bought instead of the other.

![Weekly revenue and channel 2's share](outputs/charts/weekly_sales.png)

![Revenue down the product hierarchy](outputs/charts/product_hierarchy.png)

**Spark and Delta Lake, measured on 28.8 million lines:**
- partition pruning reads 16 of 400 files;
- broadcasting the article table makes the join 3.9 times faster;
- caching turns 50 s of repeated work into 0.7 s;
- salting evens out the shuffle (largest partition over median: 1.19 to 1.04);
- `OPTIMIZE` compacts 400 files into 25.

Z-ordering did not speed up a lookup at this size, which is also a result (see [architecture](docs/architecture.md#limits)).

![Spark and Delta Lake experiments](outputs/charts/spark_concepts.png)

More charts: [channel by age band](outputs/charts/channel_by_age.png), [cohort retention](outputs/charts/cohort_retention.png), [RFM segments](outputs/charts/rfm_segments.png), [year-over-year growth](outputs/charts/yoy_growth.png), [product types bought together](outputs/charts/bought_together.png).

## Data

[H&M Personalized Fashion Recommendations](https://www.kaggle.com/competitions/h-and-m-personalized-fashion-recommendations), Kaggle, 2022.
- The data belongs to H&M and is used here non-commercially under the competition's rules.
- It is never stored in this repository. Accept the rules on Kaggle, then download it with the Kaggle API.
- Prices are H&M's scaled values, so revenue is relative, not money.

## Run the tests

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest          # local Spark on tiny fixtures; needs Java 17 or later
```
