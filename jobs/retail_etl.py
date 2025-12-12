import os
import sys

# 1. GET THE PROJECT ROOT DIRECTORY
project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# 2. ADD IT TO PYTHON'S PATH
sys.path.append(project_root)

# 3. NOW IMPORT DEPENDENCIES
from pyspark.sql.functions import *
from dependencies.spark import start_spark

def clean_orders(df):
    """
    Clean and enrich orders data.
    """
    return (
        df
        .withColumn("Quantity", col("Quantity").cast("int"))
        .withColumn("UnitPrice", col("UnitPrice").cast("double"))
        .withColumn("InvoiceDateTS", to_timestamp(col("InvoiceDate"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("order_date", to_date(col("InvoiceDateTS")))
        .filter(col("Quantity") > 0)
        .filter(col("UnitPrice") > 0)
        .withColumn("total_amount", col("Quantity") * col("UnitPrice"))
        .withColumn("order_year", year(col("order_date")))
        .withColumn("order_month", month(col("order_date")))
    )

def main():
    spark, log, _ = start_spark(
        app_name="RetailSalesETL",
        files=[]
    )

    log.info("=== Retail ETL starting ===")

    # Read Orders
    orders_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("data/raw/orders.csv")
    )

    # Read Customers
    customers_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("data/raw/customers.csv")
    )

    log.info(f"Loaded {orders_df.count()} orders, {customers_df.count()} customers")

    clean_df = clean_orders(orders_df)

    # --- THE FIX IS HERE ---
    # We drop 'Country' from the customers dataframe BEFORE joining.
    # This prevents the "COLUMN_ALREADY_EXISTS" error.
    customers_df_no_country = customers_df.drop("Country")

    # Join 
    enriched_df = clean_df.join(customers_df_no_country, "CustomerID", "left")

    # Debug print
    print("Columns to write:", enriched_df.columns)

    # Write result
    (
        enriched_df.write
        .mode("overwrite")
        .partitionBy("order_year", "order_month")
        .parquet("data/processed/sales")
    )

    # Calculate Revenue
    # Check if we have data to avoid index out of bounds error
    if enriched_df.count() > 0:
        revenue = (
            enriched_df
            .agg(round(sum("total_amount"), 2).alias("rev"))
            .collect()[0]["rev"]
        )
        log.info(f"ETL complete, revenue={revenue}")
    else:
        log.warn("ETL complete but no data rows found.")

    spark.stop()

if __name__ == "__main__":
    main()