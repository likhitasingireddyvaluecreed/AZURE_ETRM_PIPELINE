
import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    sum,
    count,
    when,
    round
)


def main():

    # Get pipeline parameters
    parser = argparse.ArgumentParser()

    parser.add_argument("--run-date", required=True)
    parser.add_argument("--ingestion-run-id", required=True)
    parser.add_argument("--storage-account", required=True)

    args = parser.parse_args()

    spark = SparkSession.builder.appName(
        "ETRM_Gold_Transformation"
    ).getOrCreate()

    container = "etrm"
    account = args.storage_account
    run_date = args.run_date
    run_id = args.ingestion_run_id

    base_path = (
        f"abfss://{container}@{account}.dfs.core.windows.net"
    )

    # Read Silver data
    silver_trades_path = (
        f"{base_path}/silver/valid/trades/"
        f"ingestion_date={run_date}/run_id={run_id}"
    )

    silver_commodities_path = (
        f"{base_path}/silver/valid/commodities/"
        f"ingestion_date={run_date}/run_id={run_id}"
    )

    trades = spark.read.parquet(silver_trades_path)
    commodities = spark.read.parquet(silver_commodities_path)

    # Prepare completed trades
    trades = (
        trades
        .filter(col("status") == "COMPLETED")
        .withColumn("trade_date", col("trade_date").cast("date"))
        .withColumn(
            "trade_value",
            col("quantity") * col("price")
        )
    )

    # Fail rather than silently produce incomplete date summaries
    if trades.filter(col("trade_date").isNull()).limit(1).count() > 0:
        raise ValueError(
            "Gold transformation failed: completed trades contain invalid trade dates."
        )

    # Join commodity names with trades
    trades = trades.join(
        commodities.select("commodity_id", "commodity_name"),
        on="commodity_id",
        how="inner"
    )

    # --------------------------------
    # 1. Daily Trade Summary
    # --------------------------------

    daily_trade_summary = (
        trades
        .groupBy("trade_date")
        .agg(
            count("*").alias("completed_trade_count"),

            sum(
                when(col("trade_type") == "BUY", col("quantity"))
                .otherwise(0)
            ).alias("total_buy_quantity"),

            sum(
                when(col("trade_type") == "SELL", col("quantity"))
                .otherwise(0)
            ).alias("total_sell_quantity"),

            sum("quantity").alias("total_trade_quantity"),

            sum("trade_value").alias("total_trade_value")
        )
        .orderBy("trade_date")
    )

    # --------------------------------
    # 2. Commodity Summary
    # --------------------------------

    commodity_summary = (
        trades
        .groupBy("commodity_id", "commodity_name")
        .agg(
            count("*").alias("completed_trade_count"),

            sum("quantity").alias("total_quantity"),

            sum("trade_value").alias("total_trade_value"),

            sum(
                when(col("trade_type") == "BUY", col("quantity"))
                .otherwise(0)
            ).alias("buy_quantity"),

            sum(
                when(col("trade_type") == "SELL", col("quantity"))
                .otherwise(0)
            ).alias("sell_quantity")
        )
        .withColumn(
            "weighted_avg_trade_price",
            round(
                col("total_trade_value") / col("total_quantity"),
                2
            )
        )
        .orderBy("commodity_id")
    )

    # --------------------------------
    # Write Gold outputs to ADLS
    # --------------------------------

    gold_path = f"{base_path}/gold"

    partition_path = (
        f"ingestion_date={run_date}/run_id={run_id}"
    )

    # Write daily summary
    (
        daily_trade_summary.write
        .mode("overwrite")
        .parquet(
            f"{gold_path}/daily_trade_summary/{partition_path}"
        )
    )

    # Write commodity summary
    (
        commodity_summary.write
        .mode("overwrite")
        .parquet(
            f"{gold_path}/commodity_summary/{partition_path}"
        )
    )

    print("Gold transformation completed.")

    print(
        "Daily summary records:",
        daily_trade_summary.count()
    )

    print(
        "Commodity summary records:",
        commodity_summary.count()
    )

    spark.stop()


if __name__ == "__main__":
    main()
