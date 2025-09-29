# Airbnb Data Insights: An End‑to‑End Big Data Pipeline (Databricks + Spark)

> Course: **Big Data Engineering** • Team: **Abhijit Zende (09), Rahil Kothari (02), Sharvin Shinde (46), Saksham Agarwal (13)**

A Databricks notebook that builds a small but complete big‑data workflow on the **Airbnb Open Data**: ingest ➜ clean & standardize ➜ persist as **Delta Lake** ➜ analyze with **Spark SQL / PySpark** ➜ visualize with **Matplotlib**.

---

## ✨ What this project demonstrates
- **Databricks-native pipeline** using `spark.table(...)`, **PySpark DataFrame API**, **Spark SQL**, and **Delta tables**.
- **Schema standardization & robust type casting** for messy CSV data (currency strings, missing values, etc.).
- **Analytical queries at scale** (window functions, grouping, ranking) on the cleaned table.
- **Quick visual insights** by converting Spark DataFrames to Pandas for plotting.

---

## 📦 Repository contents
- `BDE_AirBnbAnalysis_FinalAssignment.ipynb` — main Databricks notebook (exported to Jupyter `.ipynb`).
- `compressed_data.csv.gz` — compressed sample Airbnb dataset (CSV).

> The notebook expects a Databricks table named **`workspace.default.airbnb_open_data`** as the *raw* source and creates **`workspace.default.airbnb_open_data_clean`** as the *cleaned* Delta table. Adjust catalog/schema names as needed.

---

## 🧰 Tech stack
- **Databricks Runtime** (Spark pre-configured)
- **Apache Spark / PySpark**
- **Delta Lake** (managed tables via `saveAsTable`)
- **Spark SQL**
- **Pandas + Matplotlib** (for lightweight plotting)

---

## 🗄️ Dataset (key fields)
Raw CSV (first row inspected) includes columns like:
```
id, NAME, host id, host_identity_verified, host name, neighbourhood group, neighbourhood, lat, long, country, country code, instant_bookable, cancellation_policy, room type, Construction year, price, service fee, minimum nights, number of reviews, last review, reviews per month, review rate number, ...
```
Standardized to snake_case in the pipeline, e.g.:
```
id, name, host_id, host_identity_verified, host_name, neighbourhood_group, neighbourhood, lat, long, country, country_code, instant_bookable, cancellation_policy, room_type, construction_year, price, service_fee, minimum_nights, number_of_reviews, last_review, reviews_per_month, review_rate_number, ...
```

Commonly used fields in analysis:
- `price`, `minimum_nights`, `number_of_reviews`, `reviews_per_month`, `availability_365`
- `room_type`, `neighbourhood`, `neighbourhood_group`
- `host_name`, `id`, `name`, `country`

---

## 🧹 Data cleaning & standardization
From the notebook:
- **Column names** → lower‑case + snake_case.
- **De‑duplication** → `dropDuplicates()`.
- **Null handling** → drop rows missing **`name`**, **`price`**, **`room_type`**.
- **Currency parsing** → strip `$` and commas from `price`, then **safe cast** to `double` using `try_cast` via `expr`.
- **Type casting** (safe):  
  - `minimum_nights` → `int`  
  - `number_of_reviews` → `int`  
  - `reviews_per_month` → `double`  
  - `availability_365` → `int`
- **Schema check** with `printSchema()` and sample preview with `show(...)`.

The cleaned frame is persisted as a **Delta table**:
```python
df_clean.write.format("delta").mode("overwrite")     .saveAsTable("workspace.default.airbnb_open_data_clean")
```

---

## 🔎 Analytical queries & transformations
The notebook runs a set of SQL/PySpark analyses on the cleaned table:

1. **Average price by room type**
   ```sql
   SELECT room_type, ROUND(AVG(price), 2) AS avg_price
   FROM workspace.default.airbnb_open_data_clean
   WHERE room_type IS NOT NULL
   GROUP BY room_type
   ORDER BY avg_price DESC;
   ```

2. **Top 10 neighbourhoods by number of listings**
   ```sql
   SELECT neighbourhood, COUNT(*) AS total_listings
   FROM workspace.default.airbnb_open_data_clean
   WHERE neighbourhood IS NOT NULL
   GROUP BY neighbourhood
   ORDER BY total_listings DESC
   LIMIT 10;
   ```

3. **Avg reviews/month by neighbourhood group**
   ```sql
   SELECT neighbourhood_group, ROUND(AVG(reviews_per_month), 2) AS avg_reviews
   FROM workspace.default.airbnb_open_data_clean
   WHERE neighbourhood_group IS NOT NULL
   GROUP BY neighbourhood_group
   ORDER BY avg_reviews DESC
   LIMIT 10;
   ```

4. **Price banding for distribution**
   ```sql
   SELECT CASE
            WHEN price < 50 THEN 'Budget'
            WHEN price BETWEEN 50 AND 150 THEN 'Mid-range'
            WHEN price BETWEEN 150 AND 300 THEN 'Premium'
            ELSE 'Luxury'
          END AS price_category,
          COUNT(*) AS count_listings
   FROM workspace.default.airbnb_open_data_clean
   GROUP BY price_category
   ORDER BY count_listings DESC;
   ```

5. **Availability (0–365 days) vs average price**
   ```sql
   SELECT availability_365, ROUND(AVG(price), 2) AS avg_price
   FROM workspace.default.airbnb_open_data_clean
   GROUP BY availability_365
   ORDER BY availability_365 ASC;
   ```

6. **Top 10 hosts by number of listings**
   ```sql
   SELECT host_name, COUNT(*) AS listings_count
   FROM workspace.default.airbnb_open_data_clean
   GROUP BY host_name
   ORDER BY listings_count DESC
   LIMIT 10;
   ```

7. **Window function example — top 5 priciest listings per room type**
   ```sql
   SELECT *
   FROM (
     SELECT room_type, name, price,
            RANK() OVER (PARTITION BY room_type ORDER BY price DESC) AS price_rank
     FROM workspace.default.airbnb_open_data_clean
     WHERE name IS NOT NULL
   ) ranked
   WHERE price_rank <= 5
   ORDER BY room_type, price_rank;
   ```

---

## 📊 Visualization pattern
For quick charts the notebook converts Spark → Pandas → Matplotlib, e.g.:
```python
df = spark.sql("SELECT room_type, ROUND(AVG(price),2) AS avg_price ...")
pdf = df.toPandas()

import matplotlib.pyplot as plt
plt.figure(figsize=(7,5))
plt.bar(pdf["room_type"], pdf["avg_price"])
plt.title("Average Price by Room Type")
plt.xlabel("Room Type"); plt.ylabel("Average Price"); plt.grid(axis="y")
plt.show()
```

---

## 🚀 How to run

### Option A — **Databricks (recommended)**
1. **Import** `BDE_AirBnbAnalysis_FinalAssignment.ipynb` into your Databricks workspace.
2. **Upload** `compressed_data.csv.gz` to DBFS (e.g., `/FileStore/airbnb/`).
3. **Create the *raw* table** (adjust catalog/schema if not using `workspace.default`):
   ```sql
   CREATE TABLE workspace.default.airbnb_open_data
   USING CSV
   OPTIONS (header = true, inferSchema = true)
   LOCATION 'dbfs:/FileStore/airbnb/compressed_data.csv.gz';
   ```
4. **Attach & run** the notebook on any Databricks Runtime with Spark.
5. The notebook writes **`workspace.default.airbnb_open_data_clean`** as a Delta table. Explore with SQL UI or continue in Python.

> If your workspace uses Unity Catalog with a different catalog/schema, replace `workspace.default` accordingly (e.g., `main.default`, `catalog.schema`).

### Option B — **Local PySpark (for learning/testing)**
> The notebook assumes a Databricks `spark` session. To run locally, create one explicitly and replace the `spark.table(...)` read with a CSV read.

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("AirbnbPipeline").getOrCreate()

df_raw = spark.read.option("header", True).option("inferSchema", True) \
    .csv("compressed_data.csv.gz")  # local path
# ... then continue with the same cleaning & analysis steps ...
```

To persist locally as Delta, set a local path and use:
```python
df_clean.write.format("delta").mode("overwrite").save("delta/airbnb_open_data_clean")
```

---

## 🧪 Reproducibility tips
- Keep cluster runtime consistent; enable **Auto Optimize**/**Delta** features if available.
- Use **safe casting** (already in notebook) to avoid pipeline breaks on bad rows.
- Consider **caching** heavily reused intermediate frames for larger runs.
- For multi‑file raw data, switch to **Auto Loader** or a manifest‑based `LOAD DATA` flow.

---

## 🔮 Future extensions
- Enrich with **geospatial** features (distance to city center, POIs).
- Add **time‑series** analysis on `last_review` for seasonal trends.
- Build **price recommendation** with Spark MLlib + **MLflow** tracking.
- Serve dashboards via **Databricks SQL** or **Power BI**/**Tableau** on Delta tables.
- Replace CSV with a **Bronze/Silver/Gold** medallion architecture.

---

## 👥 Authors
- **Abhijit Zende** — Roll 09  
- **Rahil Kothari** — Roll 02  
- **Sharvin Shinde** — Roll 46  
- **Saksham Agarwal** — Roll 13

---

## 📄 License
Educational use only. Please cite the authors when reusing the notebook or parts of this pipeline.
