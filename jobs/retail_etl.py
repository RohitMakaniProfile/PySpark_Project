import os
import sys

# Add project root so "dependencies" can be imported
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql.functions import *
from dependencies.spark import start_spark


def clean_orders(df):
    """
    Clean and enrich orders data.
    Input columns (from 2010-12-01.csv):
    ['InvoiceNo', 'StockCode', 'Description', 'Quantity',
     'InvoiceDate', 'UnitPrice', 'CustomerID', 'Country']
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

    orders_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("data/raw/orders.csv")
    )

    customers_df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("data/raw/customers.csv")
    )

    log.info(f"Loaded {orders_df.count()} orders, {customers_df.count()} customers")

    clean_df = clean_orders(orders_df)

    # Rename customers.Country so it does not clash
    customers_df = customers_df.withColumnRenamed("Country", "CustomerCountry")

    # Join and select only one country plus customer name
    enriched_df = (
        clean_df.join(customers_df, "CustomerID", "left")
        .select(
            "CustomerID",
            "InvoiceNo",
            "StockCode",
            "Description",
            "Quantity",
            "InvoiceDate",
            "UnitPrice",
            "Country",          # from orders
            "InvoiceDateTS",
            "order_date",
            "total_amount",
            "order_year",
            "order_month",
            "CustomerName"      # from customers
        )
    )

    # Write partitioned output
    (
        enriched_df.write
        .mode("overwrite")
        .partitionBy("order_year", "order_month")
        .parquet("data/processed/sales")
    )

    revenue = (
        enriched_df
        .agg(round(sum("total_amount"), 2).alias("rev"))
        .collect()[0]["rev"]
    )
    log.info(f"ETL complete, revenue={revenue}")

    spark.stop()


if __name__ == "__main__":
    main()
