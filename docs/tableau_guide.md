# Building the RetailPulse dashboard in Tableau Public

This guide builds a five-view dashboard from the warehouse's extracts and publishes it to Tableau Public, which is free. Allow about an hour the first time.

The extracts are in [`outputs/tableau/`](../outputs/tableau/). They are made by `scripts/run_warehouse.py` from the full star schema: the queries are `warehouse/analyses/tableau_*.sql`. Each one is pre-aggregated, so Tableau never has to handle 28.8 million rows, and its measures are additive: summing them along any dimension is correct.

| File | Grain | Columns |
|---|---|---|
| `tableau_sales_monthly.csv` | month × index group × section × garment group × channel × age band | `lines`, `units`, `revenue` |
| `tableau_top_articles.csv` | one row per article, the 500 with the most revenue | hierarchy, colour, `units`, `revenue`, `buyers`, first and last sale |
| `tableau_rfm_by_age.csv` | RFM segment × age band | `customers`, `revenue` |

Prices are H&M's scaled values, so revenue is in those units, not in a currency.

## 1. Install and connect

1. Install **Tableau Public** (the free desktop app) from [public.tableau.com](https://public.tableau.com) and sign in, or create a profile. Publishing goes to that profile.
2. **Connect → To a File → Text file** and open `outputs/tableau/tableau_sales_monthly.csv`.
3. Add the other two files as their own data sources: **Data → New Data Source → Text file**. Keep them separate, because their grains differ.
4. In the sales source, `year_month` arrives as text. Create a calculated field **Month**: `DATEPARSE("yyyy-MM", [year_month])`.
5. Build the product hierarchy: drag **section_name** onto **index_group_name** in the Data pane and name it *Product*, then drag **garment_group_name** into it. Tableau then shows `+` / `−` drill controls on any view that uses it.

## 2. Five sheets

Use the README's colours so the dashboard matches the charts:
- Channel 1 is `#257de0` (blue) and Channel 2 is `#f47230` (orange). Set them with **Color → Edit Colors**.
- Use one blue ramp for magnitudes.

**Sheet 1: Monthly revenue by channel** (sales source)
1. Columns: **Month**, as continuous month (green pill). Rows: **SUM(revenue)**. Color: **channel_name**.
2. Mark type: Line.
3. Add an annotation on spring 2020 (**right-click → Annotate → Area**). From late March to early May, channel 2 carries almost all revenue (see the weekly chart in the README).

**Sheet 2: Revenue by product hierarchy** (sales source)
1. Mark type: Square, which makes a treemap. Size: **SUM(revenue)**. Color: **index_group_name**. Label: **Product** hierarchy, then click `+` to drill to sections.
2. Tooltip: add **SUM(units)**.

**Sheet 3: Revenue by age band and channel** (sales source)
1. Rows: **age_band**. Order it 16-24, 25-34, … 65+, UNKNOWN: right-click the pill → **Sort → Manual**.
2. Columns: **channel_name**. Color and Label: **SUM(revenue)**, with a sequential blue palette. Mark type: Square, which makes a heatmap.

**Sheet 4: RFM segments** (RFM source)
1. Rows: **segment**. Columns: **SUM(customers)** and **SUM(revenue)**, side by side.
2. On each, **Quick Table Calculation → Percent of Total**. This reads like the README chart: Champions are about 28 % of customers and 68 % of revenue.
3. Filter: **age_band**, shown as a dropdown.

**Sheet 5: Best sellers** (top articles source)
1. Rows: **prod_name**, **product_type_name**, **colour_group_name**. Text: **SUM(revenue)**, **SUM(units)**, **SUM(buyers)**.
2. Sort by revenue, descending. Add a filter on **index_group_name**.

## 3. Dashboard

1. **New Dashboard**, size **Automatic**. Add a title text box: *RetailPulse: two years of H&M sales*.
2. Layout:
   - Sheet 1 across the top.
   - Sheets 2 and 3 side by side in the middle.
   - Sheets 4 and 5 at the bottom.
3. **Filters:**
   - Show **index_group_name** and **channel_name** from Sheet 1.
   - For each, choose **Apply to Worksheets → All Using This Data Source**.
   - For the best sellers, **Data → Edit Blend Relationships** links `index_group_name` across sources, so the index-group filter reaches Sheet 5 too.
4. **Actions:** **Dashboard → Actions → Add Action → Filter**. Use the treemap (Sheet 2) as the source, *on select*, targeting Sheets 1 and 3. Clicking an index group then filters the trend and the heatmap.
5. Add a footer text box:
   - Data: the H&M Personalized Fashion Recommendations competition (Kaggle, 2022), used non-commercially.
   - Prices are H&M's scaled values.
   - Built from the RetailPulse warehouse.

## 4. Publish

1. **File → Save to Tableau Public As…**, name it *RetailPulse – H&M sales dashboard*, and sign in when asked.
2. On the web page that opens:
   - Check that the profile shows it as visible.
   - Copy the link.
3. Add the link to the README's dashboard line.

To refresh after a new warehouse build, replace the CSVs in `outputs/tableau/`, reopen the workbook, use **Data → Refresh**, and publish again under the same name.
