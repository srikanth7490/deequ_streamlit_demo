# dq_engine.py

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pydeequ.analyzers import (
    AnalysisRunner,
    AnalyzerContext,
    Size,
    Completeness,
    ApproxCountDistinct,
    Mean,
    Minimum,
    Maximum,
)
from pydeequ.checks import Check, CheckLevel
from pydeequ.verification import VerificationSuite, VerificationResult
import pandas as pd

# Ensure PySpark workers use the same interpreter as the driver (this venv)
_venv_python = sys.executable
os.environ.setdefault("PYSPARK_PYTHON", _venv_python)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", _venv_python)


def get_spark():
    """
    Create or get a SparkSession configured for Deequ.
    """
    spark = (
        SparkSession.builder
        .appName("LocalDeequDemo")
        .master("local[*]")
        # Match the Spark 3.5 runtime bundled with PySpark 3.5.x
        .config("spark.jars.packages", "com.amazon.deequ:deequ:2.0.13-spark-3.5")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def create_sample_tables(spark):
    """
    Create several sample Spark DataFrames that act like tables.
    Returns a dict: {table_name: DataFrame}
    """

    customers = spark.createDataFrame(
        [
            (1, "Alice", 25, "US"),
            (2, "Bob", None, "US"),
            (3, "Cara", 40, "CA"),
            (4, None, 32, "US"),
            (5, "Dan", 22, None),
            (6, "Eve", 28, "DE"),
            (7, "Frank", -5, "US"),
            (8, "Grace", 35, "UK"),
        ],
        ["customer_id", "name", "age", "country"],
    )

    orders = spark.createDataFrame(
        [
            (101, 1, 50.0, "2025-11-01", "PAID", "USD"),
            (102, 1, 75.5, "2025-11-02", "PAID", "USD"),
            (103, 2, 0.0, "2025-11-03", "FAILED", "USD"),
            (104, 3, None, "2025-11-04", "PENDING", "USD"),
            (105, 999, 30.0, "2025-11-05", "PAID", "USD"),  # bad FK
            (106, 4, -10.0, "2025-11-06", "PAID", "USD"),
            (107, 5, 120.0, "2025-11-07", "PAID", "CAD"),
            (108, 6, 60.0, "2025-11-07", "SHIPPED", "USD"),
        ],
        ["order_id", "customer_id", "amount", "order_date", "status", "currency"],
    )

    products = spark.createDataFrame(
        [
            (10, "Widget", "A"),
            (11, "Gadget", "B"),
            (12, "Widget", "A"),
            (13, None, "C"),
            (14, "Bolt", "hardware"),
            (15, "Sprocket", "hardware"),
        ],
        ["product_id", "name", "category"],
    )

    order_items = spark.createDataFrame(
        [
            (1001, 101, 10, 2, 25.0),
            (1002, 101, 11, 1, 15.0),
            (1003, 102, 10, 3, 20.0),
            (1004, 103, 12, 0, 45.0),  # bad quantity
            (1005, 104, 13, 1, None),
            (1006, 105, 14, 5, 5.0),
            (1007, 106, 99, 1, 12.0),  # missing product
            (1008, 107, 15, -1, 60.0),  # negative quantity
        ],
        ["item_id", "order_id", "product_id", "quantity", "unit_price"],
    )

    payments = spark.createDataFrame(
        [
            (5001, 101, 50.0, "CARD", "SETTLED"),
            (5002, 102, 75.5, "CARD", "SETTLED"),
            (5003, 103, 0.0, "ACH", "FAILED"),
            (5004, 104, 60.0, "CARD", "PENDING"),
            (5005, 105, 30.0, "CARD", "SETTLED"),
            (5006, 106, -10.0, "CARD", "REFUNDED"),
            (5007, 107, 120.0, "WIRE", "SETTLED"),
            (5008, 108, 60.0, "CARD", "SETTLED"),
        ],
        ["payment_id", "order_id", "amount", "method", "status"],
    )

    shipments = spark.createDataFrame(
        [
            (9001, 101, "UPS", "DELIVERED", "2025-11-05"),
            (9002, 102, "UPS", "IN_TRANSIT", None),
            (9003, 103, "FedEx", "CANCELLED", None),
            (9004, 104, "DHL", "PENDING", None),
            (9005, 105, "USPS", "DELIVERED", "2025-11-09"),
            (9006, 106, "USPS", "PENDING", None),
            (9007, 107, "DHL", "DELIVERED", "2025-11-10"),
            (9008, 108, None, "DELIVERED", "2025-11-11"),
        ],
        ["shipment_id", "order_id", "carrier", "status", "delivered_date"],
    )

    return {
        "customers": customers,
        "orders": orders,
        "products": products,
        "order_items": order_items,
        "payments": payments,
        "shipments": shipments,
    }


def run_deequ_checks(df, table_name: str):
    """
    Run some example Deequ checks on a DataFrame.
    Returns:
      - check_result_df: pandas.DataFrame of rule results
      - metrics_df: pandas.DataFrame of metrics (size, completeness, etc.)
    """
    spark = df.sparkSession

    # ----- Metrics (AnalysisRunner) -----
    analyzers = [Size()]
    columns = set(df.columns)

    if "customer_id" in columns:
        analyzers.append(Completeness("customer_id"))
        analyzers.append(ApproxCountDistinct("customer_id"))
    if "order_id" in columns:
        analyzers.append(Completeness("order_id"))
        analyzers.append(ApproxCountDistinct("order_id"))
    if "name" in columns:
        analyzers.append(Completeness("name"))
        analyzers.append(ApproxCountDistinct("name"))
    if "country" in columns:
        analyzers.append(Completeness("country"))
        analyzers.append(ApproxCountDistinct("country"))
    if "status" in columns:
        analyzers.append(Completeness("status"))
        analyzers.append(ApproxCountDistinct("status"))
    if "amount" in columns:
        analyzers.append(Mean("amount"))
        analyzers.append(Minimum("amount"))
        analyzers.append(Maximum("amount"))
    if "quantity" in columns:
        analyzers.append(Mean("quantity"))
        analyzers.append(Minimum("quantity"))
    if "unit_price" in columns:
        analyzers.append(Mean("unit_price"))
        analyzers.append(Minimum("unit_price"))
        analyzers.append(Maximum("unit_price"))
    if "age" in columns:
        analyzers.append(Mean("age"))
        analyzers.append(Minimum("age"))

    runner = AnalysisRunner(spark).onData(df)
    for a in analyzers:
        runner = runner.addAnalyzer(a)

    analysis_result = runner.run()

    metrics_df_spark = AnalyzerContext.successMetricsAsDataFrame(spark, analysis_result)
    metrics_df = metrics_df_spark.toPandas()
    metrics_df["table_name"] = table_name

    # ----- Checks (rules) -----
    check = Check(spark, CheckLevel.Warning, f"{table_name}_quality_check").hasSize(
        lambda x: x >= 1, f"{table_name}_not_empty"
    )

    status_allowlist = {
        "orders": ["PAID", "FAILED", "PENDING", "SHIPPED"],
        "payments": ["SETTLED", "PENDING", "FAILED", "REFUNDED"],
        "shipments": ["DELIVERED", "IN_TRANSIT", "PENDING", "CANCELLED"],
    }.get(table_name)

    if "customer_id" in columns:
        check = check.isComplete("customer_id").isUnique("customer_id").isNonNegative("customer_id")
    if "order_id" in columns:
        check = check.isComplete("order_id").isNonNegative("order_id")
    if "product_id" in columns:
        check = check.isNonNegative("product_id")
    if "item_id" in columns:
        check = check.isUnique("item_id")
    if "payment_id" in columns:
        check = check.isUnique("payment_id")
    if "shipment_id" in columns:
        check = check.isUnique("shipment_id")
    if "name" in columns:
        check = check.isComplete("name")
    if "country" in columns:
        check = check.isContainedIn("country", ["US", "CA", "DE", "UK"])
    if "age" in columns:
        check = check.isNonNegative("age")
    if "amount" in columns:
        check = check.isNonNegative("amount")
    if "quantity" in columns:
        check = check.isNonNegative("quantity")
    if "unit_price" in columns:
        check = check.isNonNegative("unit_price")
    if "status" in columns and status_allowlist:
        check = check.isContainedIn("status", status_allowlist)
    if "currency" in columns:
        check = check.isContainedIn("currency", ["USD", "CAD"])
    if "method" in columns:
        check = check.isContainedIn("method", ["CARD", "ACH", "WIRE"])
    if "order_date" in columns:
        check = check.isComplete("order_date")
    if "carrier" in columns:
        check = check.isComplete("carrier")
    if "delivered_date" in columns:
        check = check.isComplete("delivered_date")

    verification_result = (
        VerificationSuite(spark)
        .onData(df)
        .addCheck(check)
        .run()
    )

    check_result_df_spark = VerificationResult.checkResultsAsDataFrame(spark, verification_result)
    check_result_df = check_result_df_spark.toPandas()
    check_result_df["table_name"] = table_name

    return check_result_df, metrics_df


def run_all_tables():
    """
    Create Spark, build sample tables, and run Deequ on all of them.
    Returns:
      - all_checks_df (Pandas)
      - all_metrics_df (Pandas)
    """
    spark = get_spark()
    tables = create_sample_tables(spark)

    all_checks = []
    all_metrics = []

    # Collect example offending IDs per table/issue
    offenders_rows = []

    for name, df in tables.items():
        check_df, metrics_df = run_deequ_checks(df, name)
        all_checks.append(check_df)
        all_metrics.append(metrics_df)

        # Heuristic, table-specific offenders for most important constraints
        if name == "customers":
            pk = "customer_id"
            neg_age_ids = (
                df.where(F.col("age") < 0)
                .select(pk)
                .toPandas()[pk]
                .tolist()
            )
            if neg_age_ids:
                offenders_rows.append(
                    {
                        "table_name": name,
                        "issue": "age_non_negative",
                        "column": "age",
                        "offending_ids": neg_age_ids,
                    }
                )

            missing_name_ids = (
                df.where(F.col("name").isNull())
                .select(pk)
                .toPandas()[pk]
                .tolist()
            )
            if missing_name_ids:
                offenders_rows.append(
                    {
                        "table_name": name,
                        "issue": "name_completeness",
                        "column": "name",
                        "offending_ids": missing_name_ids,
                    }
                )

        if name == "orders":
            pk = "order_id"
            neg_amount_ids = (
                df.where(F.col("amount") < 0)
                .select(pk)
                .toPandas()[pk]
                .tolist()
            )
            if neg_amount_ids:
                offenders_rows.append(
                    {
                        "table_name": name,
                        "issue": "amount_non_negative",
                        "column": "amount",
                        "offending_ids": neg_amount_ids,
                    }
                )

            missing_amount_ids = (
                df.where(F.col("amount").isNull())
                .select(pk)
                .toPandas()[pk]
                .tolist()
            )
            if missing_amount_ids:
                offenders_rows.append(
                    {
                        "table_name": name,
                        "issue": "amount_completeness",
                        "column": "amount",
                        "offending_ids": missing_amount_ids,
                    }
                )

        if name == "order_items":
            pk = "item_id"
            bad_qty_ids = (
                df.where(F.col("quantity") <= 0)
                .select(pk)
                .toPandas()[pk]
                .tolist()
            )
            if bad_qty_ids:
                offenders_rows.append(
                    {
                        "table_name": name,
                        "issue": "quantity_non_negative",
                        "column": "quantity",
                        "offending_ids": bad_qty_ids,
                    }
                )

        if name == "payments":
            pk = "payment_id"
            neg_amount_ids = (
                df.where(F.col("amount") < 0)
                .select(pk)
                .toPandas()[pk]
                .tolist()
            )
            if neg_amount_ids:
                offenders_rows.append(
                    {
                        "table_name": name,
                        "issue": "amount_non_negative",
                        "column": "amount",
                        "offending_ids": neg_amount_ids,
                    }
                )

        if name == "shipments":
            pk = "shipment_id"
            missing_carrier_ids = (
                df.where(F.col("carrier").isNull())
                .select(pk)
                .toPandas()[pk]
                .tolist()
            )
            if missing_carrier_ids:
                offenders_rows.append(
                    {
                        "table_name": name,
                        "issue": "carrier_completeness",
                        "column": "carrier",
                        "offending_ids": missing_carrier_ids,
                    }
                )

    all_checks_df = pd.concat(all_checks, ignore_index=True)
    all_metrics_df = pd.concat(all_metrics, ignore_index=True)
    offenders_df = pd.DataFrame(offenders_rows) if offenders_rows else pd.DataFrame(
        columns=["table_name", "issue", "column", "offending_ids"]
    )
    return all_checks_df, all_metrics_df, offenders_df
