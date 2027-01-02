# Mining

Phase 2: what the 28.8 million purchase lines say about baskets, customers, what they will buy next and how sales move week to week. Every number here comes from a committed result file in [`outputs/mining/`](../outputs/mining/), produced by the Kaggle kernel at a recorded commit.

```mermaid
flowchart LR
  silver["silver<br/><small>28.8M purchase lines,<br/>articles</small>"]
  split["one time split<br/><small>split.py</small>"]
  rules["basket rules<br/><small>FP-Growth</small>"]
  feats["customer features<br/><small>as of a date</small>"]
  seg["segments<br/><small>RFM, K-means</small>"]
  rep["buy again?<br/><small>logistic, GBT</small>"]
  rec["recommenders<br/><small>MAP@12</small>"]
  fc["weekly forecast<br/><small>and unusual weeks</small>"]
  silver --> rules
  silver --> split --> feats --> seg
  feats --> rep
  split --> rec
  silver --> fc
```

One CPU kernel, [`kaggle/mining/run.py`](../kaggle/mining/run.py), rebuilds bronze and silver from the CSVs and then runs [`scripts/run_mining.py`](../scripts/run_mining.py). Each step reads only the silver tables, so a step can be rerun alone (`MINING_STEPS`); rerunning one step reproduced the others' files byte for byte.

## One time split

No model sees the period it is scored on ([`split.py`](../src/retailpulse/split.py)). The data ends on Tuesday 22 September 2020, and every window is counted back from that day:

| Use | Learns from | Scored on |
|---|---|---|
| Recommender, tuning | purchases before 9 Sep | 9 to 15 Sep |
| Recommender, final | purchases before 16 Sep | 16 to 22 Sep, scored once |
| Repeat purchase, training | history before 29 Jul | bought from 29 Jul to 25 Aug? |
| Repeat purchase, test | history before 26 Aug | bought from 26 Aug to 22 Sep? |
| Forecast | each origin sees only its past | 1 to 4 weeks ahead, over the last 12 weeks |

## 1. Basket rules

[`rules.py`](../src/retailpulse/rules.py), results in [`outputs/mining/rules/`](../outputs/mining/rules/).

A basket is one customer's purchases on one day, the same definition as Phase 1's MapReduce job, and the items are product types (130). FP-Growth (Spark MLlib) mines them at a minimum support of 0.1 % of baskets.

- **9,080,179 baskets**, 2.2 product types each on average; 44 % hold a single type.
- **2,935 rules** from 1,225 frequent item sets of up to 5 types.
- **Two implementations agree:** FP-Growth's pair counts equal Phase 1's MapReduce counts on all 25 pairs compared, and on the basket count.
- **Strongest pair:** swimwear bottom → bikini top, confidence 79 %, lift 12.1.
- **What a second item adds** (improvement: the rule's confidence minus the best shorter rule's). 44 % of rules with 3 or more items beat their best shorter rule by at least 5 points. Swimwear bottom + T-shirt → shorts reaches 33 %, against 14 % for T-shirt → shorts alone (+20 points).
- **Rules last:** rules mined on the first year, measured on the second, keep their lift ranking (rank correlation 0.988), and 97.8 % stay on the same side of 1. Every rule in at least 0.2 % of first-year baskets is still frequent in the second year; the 51 that crossed 1 were within 0.31 of it.

![Basket rules](../outputs/charts/basket_rules.png)

## 2. Customer segments and repeat purchase

[`features.py`](../src/retailpulse/features.py), [`segments.py`](../src/retailpulse/segments.py), [`repeat.py`](../src/retailpulse/repeat.py); results in [`outputs/mining/segments/`](../outputs/mining/segments/) and [`repeat/`](../outputs/mining/repeat/).

**Point-in-time features.** Every customer feature is computed as of a date, from purchases strictly before it: recency, tenure, purchase days (all, last 30 and 90), units, revenue, the channel 2 share and the index-group mix. A test checks that purchases on or after the date change nothing. The customers table is left out: it is one snapshot from the end of the data, so its club status and "active" flag may already reflect what is being predicted.

**Segments.**
- **The dbt RFM model, rebuilt in Spark, gives exactly the same segment counts over all 1,362,281 customers** (for example 374,158 Champions and 403,562 Hibernating in both).
- **K-means picks k = 6** (silhouette 0.429; 0.32 to 0.40 for the other k from 3 to 8). The clusters split by what and where people buy, not by RFM (adjusted Rand index 0.28):

| Cluster | Customers | Revenue | Days since last buy (median) | Purchase days (median) |
|---|---|---|---|---|
| 1. Ladieswear, both channels | 33 % | 80 % | 39 | 12 |
| 2. Ladieswear, mostly channel 2 | 29 % | 9 % | 257 | 1 |
| 3. Ladieswear, mostly channel 1 | 17 % | 5 % | 277 | 2 |
| 4. Divided, both channels | 14 % | 4 % | 269 | 1 |
| 5. Menswear, both channels | 4 % | 1 % | 370 | 1 |
| 6. Baby/Children, both channels | 4 % | 1 % | 644 | 1 |

Cluster 1 is 76 % RFM Champions. Clusters 2 to 6 are mostly one-off buyers that RFM files together as Hibernating or Need attention; here they separate by category and channel.

![Customer segments](../outputs/charts/customer_segments.png)

**Will a customer buy again in the next 28 days?** Trained on features as of 29 July 2020, scored once on 1,339,660 customers as of 26 August (15.7 % bought). No class weights or resampling, so the probabilities stay real.

| Model | ROC-AUC | PR-AUC | Top-decile lift | Brier | Calibration error (ECE) |
|---|---|---|---|---|---|
| Recency rule | 0.776 | 0.356 | 2.64 | – | – |
| Logistic regression | 0.822 | 0.493 | 3.51 | 0.104 | 0.009 |
| Gradient-boosted trees | **0.825** | **0.498** | **3.53** | 0.103 | 0.006 |

In the top tenth of the trees' ranking, 55 % bought, against 41.5 % for the recency rule. Purchase days carry most of the signal (54 % of the trees' importance). The probabilities are close to right: in 8 of 10 deciles the mean prediction is within a point of the buy rate, and the largest gap is in the top decile, where the trees predict 57.6 % and 55.5 % bought (logistic regression: 58.5 % against 55.2 %).

![Repeat purchase](../outputs/charts/repeat_purchase.png)

## 3. Recommenders

[`recommend.py`](../src/retailpulse/recommend.py), results in [`outputs/mining/recommend/`](../outputs/mining/recommend/).

Twelve articles per customer for a week, scored with MAP@12, the competition's metric, over the customers who bought in the week. Each list is filled to 12 with popularity, so the models compare like with like.

| Model | How it recommends |
|---|---|
| Popularity | the articles sold most in the last week |
| Repurchase | the customer's articles from their last 4 weeks, most recent first |
| Bought together | articles sharing customer-day baskets with theirs (pairs from the last 8 weeks), leaving out what they have |
| ALS | Spark MLlib on implicit feedback (units bought), last 12 weeks, rank 64, scoring only articles sold in the last 2 weeks |
| Similar text | TF-IDF on each article's name, type, colour, pattern, section and description; exact cosine from a sparse matrix product |
| Blend | weighted reciprocal-rank fusion; weights found by coordinate search on the tuning week |

**Final week, 16 to 22 September 2020, 68,984 buyers** (blend weights from the tuning week: repurchase 4, bought together 1, ALS 0.25, similar text 0.25):

| Model | MAP@12 | Active buyers (45 %) | Lapsed (47 %) | New (8 %) |
|---|---|---|---|---|
| Popularity | 0.0088 | 0.0091 | 0.0085 | 0.0079 |
| Repurchase | 0.0263 | 0.0480 | 0.0085 | 0.0079 |
| Bought together | 0.0120 | 0.0162 | 0.0085 | 0.0079 |
| ALS | 0.0145 | 0.0231 | 0.0073 | 0.0079 |
| Similar text | 0.0100 | 0.0118 | 0.0085 | 0.0079 |
| **Blend** | **0.0273** | **0.0516** | 0.0073 | 0.0079 |

- **People buy the same articles again:** repurchase alone is three times popularity, and the blend adds about 4 % on top. The tuning week gave 0.0269 for the same blend, so the weights did not overfit.
- **Almost all of the signal is in active buyers** (bought in the 4 weeks before). Lapsed and new buyers score at popularity level: there is too little recent history to personalise from.
- **ALS beat popularity for lapsed buyers on the tuning week and lost on the final week,** so they are not routed differently: choosing on the final week would be tuning on the test.

![Recommenders](../outputs/charts/recommender_results.png)

## 4. Weekly forecast and unusual weeks

[`forecast.py`](../src/retailpulse/forecast.py), results in [`outputs/mining/forecast/`](../outputs/mining/forecast/).

Units per department and retail week (Wednesday to Tuesday), condensed with Spark: 251 of 299 departments sell in at least 90 % of the 104 weeks and cover 99.5 % of units. The series are small, so pandas and scikit-learn model them.

**Backtest:** from each of the last 12 weeks, knowing only the weeks up to it, predict 1 to 4 weeks ahead. WAPE is total absolute error over total units; MASE is error over the department's own week-to-week change (below 1 beats a one-week naive forecast).

| Weeks ahead | Gradient boosting | Naive (last week) | Seasonal naive (a year ago) |
|---|---|---|---|
| 1 | **19.7 %** (MASE 0.58) | 22.2 % | 37.6 % |
| 2 | **26.5 %** | 32.3 % | 38.0 % |
| 3 | **30.7 %** | 38.4 % | 37.5 % |
| 4 | **30.6 %** (MASE 0.87) | 44.3 % | 36.4 % |

Gradient boosting (one model per horizon on log units: the last 4 weeks, the year-ago week and its neighbours, 4- and 8-week means, week of year, department) is best at every horizon. The same week a year earlier is a weak baseline here: 2020 differs too much from 2019 (store closures, Baby/Children down 62 %, assortment changes).

**Unusual weeks:** a robust z-score for each department-week against the median of its 8 neighbouring weeks, scaled by the MAD. 1.1 % of department-weeks pass |z| ≥ 3.5. The only company-wide week (at least 10 % of departments) is **Black Friday 2019**: 80 departments, all up. Black Friday 2018 lifts sales too but reaches 8 % of departments.

![Weekly forecast](../outputs/charts/weekly_forecast.png)

## Changes from the plan, and limits

- **Similar articles use exact cosine, not LSH.** The TF-IDF vectors hold about 20 terms in 65,536 dimensions, so random projections put almost every article within a few thousandths of the others. Spark's bucketed random projection ORs its hash tables and cannot keep neighbours together without pairing most unrelated articles, so the join would approach the full cross product. The exact product over the ~50,000 articles involved takes under a minute.
- **The unusual-week score finds one-week spikes.** The two-week summer sales in late June (the largest weeks of both years) and the spring-2020 closures move sales over several weeks, so their neighbours move too and they are not flagged. A seasonal baseline or a level-shift test would be needed for those.
- **Left out on purpose:** a learning-to-rank recommender (the competition winners' approach; it would double the recommender work) and product images (they need a GPU).
- **The recommender's final week is the last week of the competition's training data,** not its hidden test week, so the MAP@12 here is comparable in kind, not directly to the leaderboard.

## Reproduce

```bash
kaggle/package_code.sh && kaggle datasets version -p dist/retailpulse-src -m code
kaggle kernels push -p kaggle/mining            # MINING_STEPS in kaggle/mining/run.py picks the steps (None = all)
```

Or on any machine with Java 17+, after bronze and silver:

```bash
python scripts/run_mining.py --lake lake --out outputs/mining --steps rules,segments,repeat,recommend,forecast
```
