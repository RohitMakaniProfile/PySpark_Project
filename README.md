# Retail Sales ETL Pipeline with PySpark

This project is an end‑to‑end **ETL pipeline** built with **PySpark** that processes online retail transaction data into a clean, analytics‑ready Parquet dataset. The pipeline shows how to structure a PySpark project, use a custom Spark bootstrap (`start_spark`), and apply Log4j logging from Python. [web:47][web:123]

---

## Project Overview

The goal is to transform raw e‑commerce order data into a curated dataset that can be used for analytics such as revenue trends, product performance, and customer behaviour. The pipeline:

- Reads raw **orders** and **customers** CSV files.
- Cleans and enriches the orders (type casting, date parsing, filtering bad data).
- Joins customer information onto each order.
- Writes partitioned **Parquet** output by `order_year` and `order_month`. [web:112][web:121]

This is a realistic data engineering project suitable for portfolios and interviews.

---

## Tech Stack

- **Language:** Python 3.x
- **Engine:** Apache Spark (PySpark)
- **Data Format:** CSV (raw), Parquet (processed)
- **Logging:** Log4j via a small Python wrapper
- **Environment:** macOS + virtualenv (but works on Linux/Windows with minor path changes) [web:80]

---

## Project Structure

retail_etl_pipeline/
├── configs/ # (optional) ETL configs, not used yet
├── data/
│ ├── raw/
│ │ ├── orders.csv # Raw retail orders (Databricks/UCI-style)​
│ │ └── customers.csv # Sample customer master data
│ └── processed/
│ └── sales/ # Partitioned Parquet output (created by the job)
├── dependencies/
│ ├── init.py
│ ├── logging.py # Log4j wrapper for Spark logs
│ └── spark.py # start_spark helper (SparkSession + logger)​
├── jobs/
│ └── retail_etl.py # Main ETL job (orders + customers)
├── tests/ # (placeholder for future unit tests)
├── venv/ # Local virtualenv (ignored by git)
├── .gitignore
└── README.md



---

## Data Flow

### 1. Extract

**Input:**

- `data/raw/orders.csv`  
  Columns (from Databricks retail sample):  
  `InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country`. [web:47][web:108]

- `data/raw/customers.csv`  
  Example columns:  
  `CustomerID, Country, CustomerName`.

The ETL job reads both with `header=true` and `inferSchema=true`. [web:80]

### 2. Transform

Core transformation logic is in `clean_orders(df)`:

- Casts:
  - `Quantity` → integer.
  - `UnitPrice` → double (float).  
- Parses and enriches dates:
  - `InvoiceDateTS = to_timestamp(InvoiceDate, "yyyy-MM-dd HH:mm:ss")`.
  - `order_date = to_date(InvoiceDateTS)`. [web:107]
- Filters bad data:
  - Removes rows with `Quantity <= 0` or `UnitPrice <= 0`. [web:110]
- Business metrics:
  - `total_amount = Quantity * UnitPrice`.
  - Adds `order_year` and `order_month` from `order_date` for partitioning. [web:118]

Then `retail_etl.py`:

- Joins `clean_df` (orders) with `customers_df` on `CustomerID` using a left join.
- Carefully selects final columns to avoid duplicate `Country` names and provide:
  - Core order info.
  - Customer name.
  - Time and revenue metrics.

### 3. Load

The final DataFrame is written to partitioned Parquet:

(
enriched_df.write
.mode("overwrite")
.partitionBy("order_year", "order_month")
.parquet("data/processed/sales")
)



This produces a layout like:

data/processed/sales/
├── order_year=2010/
│ └── order_month=12/
│ └── part-*.snappy.parquet
└── _SUCCESS



Partitioning by year and month improves query performance in downstream tools and is standard practice for large datasets. [web:112][web:121]

---
## How to Run Locally

### 1. Setup environment
From project root
python3 -m venv venv
source venv/bin/activate

pip install pyspark


Ensure Java (JDK 17) is installed and visible:


On macOS with Homebrew you can use OpenJDK 17 and set `JAVA_HOME` accordingly. [web:86][web:92]

### 2. Prepare data

Place your raw datasets under `data/raw/`:

- `orders.csv` – Databricks/Online Retail formatted CSV. [web:47][web:108]  
- `customers.csv` – small CSV mapping `CustomerID` to `CustomerName` (and optionally `Country`).

### 3. Run the ETL job

From project root:

`
### Local/DEBUG mode (uses start_spark helper)

DEBUG=1 python jobs/retail_etl.py

Logs will show:

- Spark starting.
- How many orders and customers were loaded.
- Final ETL revenue summary, e.g. `ETL complete, revenue=...`.

### 4. Inspect the output

python - << 'EOF'
from dependencies.spark import start_spark

spark, log, _ = start_spark(app_name="CheckOutput", files=[])
df = spark.read.parquet("data/processed/sales")
print("Row count:", df.count())
df.printSchema()
df.show(5, truncate=False)
spark.stop()
EOF

You should see columns:

`CustomerID, InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, Country, InvoiceDateTS, order_date, total_amount, CustomerName, order_year, order_month`.

---

## Example Analytics

Once the ETL has run, you can use the processed Parquet dataset for analysis:

- **Top 10 products by revenue:**

df.groupBy("Description")
.agg(sum("total_amount").alias("sales"))
.orderBy(desc("sales"))
.show(10, truncate=False)


- **Revenue by country:**

df.groupBy("Country")
.agg(sum("total_amount").alias("sales"))
.orderBy(desc("sales"))
.show()


- **Monthly revenue trend:**

df.groupBy("order_year", "order_month")
.agg(sum("total_amount").alias("sales"))
.orderBy("order_year", "order_month")
.show()


These queries are typical of Databricks and Kaggle analyses on the same dataset. [web:106][web:109][web:110]

---

## Logging and Spark Bootstrap

The project includes a reusable Spark bootstrap pattern:

- `dependencies/spark.py`:
  - Detects local vs cluster mode (using `DEBUG` and `__main__.__file__`).
  - Configures `SparkSession` accordingly.
  - Attaches a Log4j logger. [web:14][web:123]

- `dependencies/logging.py`:
  - `Log4j` wrapper class that lets you call `log.info()`, `log.warn()`, `log.error()` from Python while writing into the Spark driver logs. [web:1]

This pattern lets you reuse the same helper across different ETL jobs without rewriting Spark setup each time.

---

## Possible Extensions

Ideas to grow this into an even stronger portfolio project:

- Add **pytest** unit tests for `clean_orders(df)` using small in‑memory DataFrames.
- Introduce a `configs/etl_config.json` to parameterize input/output paths, and read it via `SparkFiles` in `start_spark`. [web:14]
- Build a simple BI dashboard or notebook that reads `data/processed/sales` and shows:
  - Revenue by month.
  - Top customers.
  - Most frequently purchased items (market basket prep). [web:110][web:125]
- Containerize the job with Docker and run it via `spark-submit` in a small cluster or Databricks. [web:123][web:144]

---

## References

- Online Retail dataset (UCI / Databricks sample) for transactional e‑commerce data. [web:106][web:108][web:116]  
- Best practices for structuring PySpark ETL projects. [web:123][web:144]  
- Spark documentation for `partitionBy` and Parquet writing. [web:80][web:121]


