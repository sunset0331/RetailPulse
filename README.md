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

## Architecture

```mermaid
flowchart LR
  raw["Kaggle CSVs<br/><small>3.5 GB</small>"] --> bronze["bronze<br/><small>Delta, raw strings</small>"]
  bronze --> silver["silver<br/><small>Delta, cleaned</small>"]
  silver -- "delta_scan" --> marts["star schema<br/><small>dbt on DuckDB</small>"]
  marts --> analyses["OLAP, business,<br/>Tableau extracts"] --> charts["charts,<br/>dashboard"]
```

Spark cleans the data before it reaches the warehouse (**ETL**). dbt models it inside the warehouse (**ELT**), reading the silver Delta tables in place through their transaction log.

More detail:
- [`docs/architecture.md`](docs/architecture.md): the layers, why each step sits where it does, the design decisions and their trade-offs.
- [`docs/lineage.md`](docs/lineage.md): the warehouse lineage generated from dbt's manifest.

## Every concept, and where it is

| Concept | In this project | Code |
|---|---|---|
| Lakehouse layers | bronze (raw strings, lineage columns, month partitions) and silver (typed, cleaned) as Delta tables | [`bronze.py`](src/retailpulse/bronze.py), [`silver.py`](src/retailpulse/silver.py) |
| Data profiling | every cleaning rule comes from measuring the real files first | [`profile.py`](src/retailpulse/profile.py), [results](outputs/bronze/bronze_profile.json) |
| ETL and ELT | Spark transforms before the warehouse; dbt transforms inside it | [architecture](docs/architecture.md#etl-and-elt-here) |
| Kimball star schema | `fact_sales` at purchase-line grain; date (role-playing, retail week), customer, article (hierarchy) and channel dimensions; surrogate keys; unknown members | [`warehouse/models/marts/`](warehouse/models/marts/) |
| Slowly changing dimension, type 2 | a dbt snapshot of customer attributes; a test records a simulated change | [`customers_snapshot.yml`](warehouse/snapshots/customers_snapshot.yml) |
| Data quality | 35 dbt tests (keys, relationships, accepted values, reconciliation with silver, one name per hierarchy code) | [`schema.yml`](warehouse/models/marts/schema.yml), [`warehouse/tests/`](warehouse/tests/) |
| OLAP | roll-up and drill-down, cube, grouping sets, slice, dice and pivot | [`warehouse/analyses/olap_*`](warehouse/analyses/) |
| Partition pruning, broadcast joins, skew, AQE, caching | measured, with the plan and files touched recorded | [`concepts.py`](src/retailpulse/concepts.py) |
| MapReduce | product types bought together, counted with RDD `map` and `reduceByKey` | [`concepts.py`](src/retailpulse/concepts.py) |
| Delta Lake | idempotent month loads, time travel, history, schema enforcement and evolution, `MERGE`, `OPTIMIZE` with Z-order | [`delta_features.py`](src/retailpulse/delta_features.py) |
| RFM segmentation | one tested model, with deterministic quintiles | [`customer_rfm.sql`](warehouse/models/marts/customer_rfm.sql) |
| Visualisation | eight charts in a validated palette; a Tableau Public dashboard guide | [`charts.py`](src/retailpulse/charts.py), [`tableau_guide.md`](docs/tableau_guide.md) |

## Data quality

- **Reconciliation:**
  - the silver lines' units add up to the bronze row count;
  - lines, units and revenue in `fact_sales` match silver exactly (a dbt test).
- **Every hierarchy code carries one name,** while names may repeat across codes, as they do in H&M's data.
- **No fact row falls back to an unknown member;** a warning test watches for it.
- **Reproducibility:**
  - every result records the commit that produced it;
  - RFM quintiles give tied customers one score;
  - outputs are sorted with tie-breakers.

## Data

[H&M Personalized Fashion Recommendations](https://www.kaggle.com/competitions/h-and-m-personalized-fashion-recommendations), Kaggle, 2022.
- The data belongs to H&M and is used here non-commercially under the competition's rules.
- It is never stored in this repository. Accept the rules on Kaggle, then download it with the Kaggle API.
- Prices are H&M's scaled values, so revenue is relative, not money.

## Reproduce

**The full pipeline** runs on a Kaggle CPU kernel (free; the competition data is attached there). To use your own account, set `KAGGLE_OWNER` and change the owner in `kaggle/lakehouse/kernel-metadata.json`:

```bash
kaggle/package_code.sh                                   # upload the committed code as a private dataset
kaggle datasets version -p dist/retailpulse-src -m code
kaggle kernels push -p kaggle/lakehouse                  # bronze, silver, warehouse (STEPS in run.py)
kaggle kernels output firefox0331/retailpulse-lakehouse -p results/
```

The steps can also run one by one on any machine with Java 17 or later and enough memory:

```bash
python scripts/run_bronze.py    --raw <folder with the CSVs> --lake lake --out outputs/bronze
python scripts/run_silver.py    --lake lake --out outputs/silver
python scripts/run_warehouse.py --lake lake --duckdb retailpulse.duckdb --out outputs/warehouse
python scripts/run_concepts.py  --lake lake --out outputs/concepts
```

**On a laptop:** tests, charts and the lineage diagram.

```bash
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest                    # 25 tests: Spark, Delta, dbt and charts on small fixtures
.venv/bin/python scripts/make_charts.py       # outputs/charts from the committed result tables
.venv/bin/dbt parse --project-dir warehouse --profiles-dir warehouse && .venv/bin/python scripts/lineage_diagram.py
```

## Repository layout

```
src/retailpulse/   Spark session, bronze, profile, silver, the Spark and Delta experiments, charts
warehouse/         dbt project: staging views, star schema, customer_rfm, snapshot, tests, analyses
scripts/           runners for each step, charts and the lineage diagram
kaggle/            the Kaggle kernel and code packaging
tests/             pytest suite on fixtures shaped like the real files
outputs/           committed results: profiles, warehouse tables, experiment results, charts, Tableau extracts
docs/              plan, architecture, lineage, Tableau guide
```

## Docs

- [`docs/plan.md`](docs/plan.md): the plan for all three phases.
- [`docs/architecture.md`](docs/architecture.md): layers, ETL and ELT, design decisions, limits.
- [`docs/lineage.md`](docs/lineage.md): the warehouse lineage, generated from dbt.
- [`docs/tableau_guide.md`](docs/tableau_guide.md): building and publishing the dashboard.
