# Architecture

How RetailPulse moves 31.8 million H&M purchases from CSV files to a tested star schema, and why it is built this way.

```mermaid
flowchart LR
  raw["Kaggle CSVs<br/><small>3 files, 3.5 GB<br/>never committed</small>"]
  subgraph spark["Spark + Delta Lake (lakehouse)"]
    bronze["bronze<br/><small>raw strings, lineage,<br/>month partitions</small>"]
    silver["silver<br/><small>typed, cleaned,<br/>28.8M purchase lines</small>"]
  end
  subgraph duck["DuckDB + dbt (warehouse)"]
    staging["staging views"]
    marts["star schema<br/><small>fact_sales + 4 dimensions,<br/>customer_rfm</small>"]
    snap["customer snapshot<br/><small>SCD type 2</small>"]
  end
  out["analyses<br/><small>OLAP, business,<br/>Tableau extracts</small>"]
  charts["charts and<br/>Tableau Public"]
  raw --> bronze --> silver -- "delta_scan<br/>(reads the Delta log)" --> staging --> marts --> out --> charts
  silver --> snap
```

One Kaggle CPU kernel (4 cores, 31 GB RAM) runs the whole chain in about 25 minutes: [`kaggle/lakehouse/run.py`](../kaggle/lakehouse/run.py). Every result records the code commit that produced it.

## Layers

**Raw.**
- The competition's three CSVs, downloaded with the Kaggle API.
- They are never committed: the data belongs to H&M, and `.gitignore` blocks data files.

**Bronze** ([`bronze.py`](../src/retailpulse/bronze.py)): the files as they arrived, in Delta tables.
- **Every column is a string.** Article ids keep their leading zeros, and Spark reads the 3.5 GB file once instead of a second time to guess types.
- **Each row carries lineage:** its source file, load time and batch id.
- **Transactions are partitioned by month,** and a month reloads with `replaceWhere`, so a retry cannot duplicate rows.

**Silver** ([`silver.py`](../src/retailpulse/silver.py)): typed and cleaned. Every rule comes from profiling the real files:

| Finding in the data | Rule |
|---|---|
| 5,518,813 rows repeat another exactly (one line 569 times) | identical rows become one line with a quantity; the units reconcile with bronze |
| one hashed postcode covers 120,303 customers (8.8 %); the next covers 0.019 % | a postcode shared by more than 0.5 % and at least 1,000 customers means "unknown" |
| 22 department names are shared by several department numbers | every hierarchy level is identified by its code |
| code -1 means "Unknown" (121 articles have no product type) | kept as an explicit unknown member |
| the 99.99th percentile of quantity is 10 units | 20 units or more is a bulk line (767 lines) |

**Warehouse** ([`warehouse/`](../warehouse/)): dbt builds the dimensional model inside DuckDB.
- **Staging views** list their columns explicitly, as a contract with silver.
- **`fact_sales`:** one row per purchase line (customer, article, price, channel, day), with additive measures.
- **Dimensions:**
  - date: a role-playing calendar with the Wednesday-to-Tuesday retail week;
  - customer;
  - article: the full product hierarchy;
  - channel.
- **Every dimension has an integer surrogate key and an unknown member (-1),** so no fact row drops out of a join.
- **Two more tables:** `customer_rfm` defines the RFM scores once; `customers_snapshot` keeps type 2 history of customer attributes.
- **Tests:** 35 data tests ([lineage and tests per model](lineage.md)). They include a reconciliation of lines, units and revenue between silver and the fact table.

## ETL and ELT here

Both patterns are used, each where it fits.

- **ETL: transform before the warehouse.**
  - Spark cleans the data on its way from the raw files to silver, before DuckDB sees it.
  - This is row-level work on the full 31.8 million rows: typing, collapsing repeated rows into quantities, placeholder rules.
  - That is a job for a distributed engine, and the warehouse should receive clean, conformed data.
- **ELT: transform inside the warehouse.**
  - dbt models silver into the star schema, RFM scores and analyses with SQL, where the data already sits.
  - Modelling is where requirements change most. Keeping it in versioned, tested, documented SQL lets an analyst read and change it.
  - DuckDB builds the whole schema in 32 seconds.
- **No copy between the two.** dbt reads the silver Delta tables in place through DuckDB's `delta_scan`. It follows the Delta transaction log, so it never reads files an overwrite replaced. Reading the Parquet files directly does read them; the test in [`tests/test_spark_delta.py`](../tests/test_spark_delta.py) shows the difference.

## Design decisions

| Decision | Why | Trade-off |
|---|---|---|
| Delta Lake, not plain Parquet | ACID writes, time travel, `replaceWhere` for idempotent month loads, schema enforcement, `MERGE` | Needs the Delta jars in Spark, and a Delta reader elsewhere |
| DuckDB for the warehouse, not Spark SQL | One machine models 28.8M lines in 32 s; dbt-duckdb is light; the same dbt models run on Spark or Databricks through their adapters | One machine's memory is the ceiling |
| Surrogate keys from `row_number()` over the natural key | Deterministic for a full rebuild | An incremental load would shift keys; hash keys would be stable |
| Unknown members (-1) instead of dropping rows | Facts never vanish from joins; a test warns if one is ever used | One extra row per dimension |
| Repeated rows become quantity | A repeat is another unit of the same purchase; the units reconcile exactly | A true duplicate row cannot be told apart from a second unit |
| RFM scores by percent rank, not `ntile()` | `ntile()` split tied customers by row order, so segments changed between runs | Ties share a score, so quintiles are not exactly equal in size |
| Analysis outputs sorted with tie-breakers | The same build gives the same files | None |

## Where it runs

| Work | Where | Why |
|---|---|---|
| Full pipeline on 31.8M rows | Kaggle CPU kernel, 4 cores, 31 GB | Free, and far more memory than the laptop |
| Tests (Spark, dbt, charts) | The laptop, on fixtures shaped like the real files | Fast feedback; the fixtures carry the real quirks (quoted commas, placeholder postcode, repeated rows) |
| Charts | The laptop, from the committed result tables | The result tables are small |
| Dashboard | Tableau Public, from the extracts | Free and public |

## Limits

- **SCD type 2 is shown on fixtures.** H&M's files are a single snapshot, so every real customer has one version. The test simulates a change.
- **Prices are H&M's scaled values,** so revenue is relative, not money.
- **Which channel is online** is inferred, not documented: channel 2 carried over 99.9 % of revenue during the spring 2020 lockdown.
- **Spark ran in local mode.** Timings understate what a cluster would show, so the experiments also record plans, files read and partition sizes ([results](../outputs/concepts/concepts.json)).
- **Z-ordering did not speed up a customer lookup.** After compaction each month is one file, and Z-order can only skip files when a partition spans several.
