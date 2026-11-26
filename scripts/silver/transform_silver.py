
import argparse

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    upper,
    when,
    count,
    concat_ws,
    array,
    to_date,
    lit
)
from pyspark.sql.window import Window


# --------------------------------
# 1. Read CSV files
# --------------------------------

def read_csv(spark, path):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(path)
    )


# --------------------------------
# 2. Clean reference data
# --------------------------------

def clean_reference_data(df, id_column):

    df = df.withColumn(
        id_column,
        trim(col(id_column))
    )

    duplicate_window = Window.partitionBy(id_column)

    df = df.withColumn(
        "reference_id_count",
        count("*").over(duplicate_window)
    )

    df = df.withColumn(
        "quarantine_reason",
        concat_ws(
            " | ",
            array(
                when(
                    col(id_column).isNull()
                    | (col(id_column) == ""),
                    f"Missing {id_column}"
                ),
                when(
                    col(id_column).isNotNull()
                    & (col(id_column) != "")
                    & (col("reference_id_count") > 1),
                    f"Duplicate {id_column}"
                )
            )
        )
    )

    valid_data = (
        df.filter(col("quarantine_reason") == "")
        .drop("reference_id_count", "quarantine_reason")
    )

    quarantine_data = (
        df.filter(col("quarantine_reason") != "")
        .drop("reference_id_count")
    )

    return valid_data, quarantine_data


# --------------------------------
# 3. Validate trade records
# --------------------------------

def validate_trades(
    trades,
    commodity_ids,
    counterparty_ids
):

    # Standardize columns
    trades = (
        trades
        .withColumn("trade_id", trim(col("trade_id")))
        .withColumn("commodity_id", trim(col("commodity_id")))
        .withColumn("counterparty_id", trim(col("counterparty_id")))
        .withColumn("trade_type", upper(trim(col("trade_type"))))
        .withColumn("status", upper(trim(col("status"))))
        .withColumn("trade_date_raw", col("trade_date"))
        .withColumn("trade_date", to_date(col("trade_date")))
        .withColumn("quantity", col("quantity").cast("double"))
        .withColumn("price", col("price").cast("double"))
    )

    # Identify duplicate trade IDs
    duplicate_window = Window.partitionBy("trade_id")

    trades = trades.withColumn(
        "trade_id_count",
        count("*").over(duplicate_window)
    )

    # Validate reference IDs
    valid_commodity = (
        col("commodity_id").isNotNull()
        & (col("commodity_id") != "")
        & col("commodity_id").isin(commodity_ids)
        if commodity_ids else lit(False)
    )

    valid_counterparty = (
        col("counterparty_id").isNotNull()
        & (col("counterparty_id") != "")
        & col("counterparty_id").isin(counterparty_ids)
        if counterparty_ids else lit(False)
    )

    # Build validation reasons
    trades = trades.withColumn(
        "quarantine_reason",
        concat_ws(
            " | ",
            array(
                when(
                    col("trade_id").isNull()
                    | (col("trade_id") == ""),
                    "Missing trade_id"
                ),
                when(
                    col("trade_id").isNotNull()
                    & (col("trade_id") != "")
                    & (col("trade_id_count") > 1),
                    "Duplicate trade_id"
                ),
                when(
                    col("trade_date").isNull(),
                    "Invalid trade_date"
                ),
                when(
                    col("quantity").isNull()
                    | (col("quantity") <= 0),
                    "Invalid quantity"
                ),
                when(
                    col("price").isNull()
                    | (col("price") <= 0),
                    "Invalid price"
                ),
                when(
                    ~valid_commodity,
                    "Invalid commodity_id"
                ),
                when(
                    ~valid_counterparty,
                    "Invalid counterparty_id"
                ),
                when(
                    col("trade_type").isNull()
                    | (~col("trade_type").isin("BUY", "SELL")),
                    "Invalid trade_type"
                ),
                when(
                    col("status").isNull()
                    | (~col("status").isin(
                        "COMPLETED",
                        "PENDING",
                        "CANCELLED"
                    )),
                    "Invalid status"
                )
            )
        )
    )

    # Separate valid and quarantined records
    valid_trades = (
        trades
        .filter(col("quarantine_reason") == "")
        .drop(
            "trade_id_count",
            "quarantine_reason",
            "trade_date_raw"
        )
    )

    quarantine_trades = (
        trades
        .filter(col("quarantine_reason") != "")
        .drop("trade_id_count")
    )

    return valid_trades, quarantine_trades


# --------------------------------
# 4. Write Parquet output
# --------------------------------

def write_parquet(df, path):

    (
        df.write
        .mode("overwrite")
        .parquet(path)
    )


# --------------------------------
# 5. Main transformation
# --------------------------------

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--run-date", required=True)
    parser.add_argument("--bronze-run-id", required=True)
    parser.add_argument("--storage-account", required=True)

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("ETRM_Silver_Transformation")
        .getOrCreate()
    )

    try:

        container = "etrm"
        account = args.storage_account
        run_date = args.run_date
        run_id = args.bronze_run_id

        base_path = (
            f"abfss://{container}@{account}.dfs.core.windows.net"
        )

        # --------------------------------
        # Read Bronze data
        # --------------------------------

        bronze_path = (
            f"{base_path}/bronze"
            f"/{{table}}/ingestion_date={run_date}"
            f"/run_id={run_id}/{{table}}.csv"
        )

        trades = read_csv(
            spark,
            bronze_path.format(table="trades")
        )

        commodities = read_csv(
            spark,
            bronze_path.format(table="commodities")
        )

        counterparties = read_csv(
            spark,
            bronze_path.format(table="counterparties")
        )

        # --------------------------------
        # Clean reference data
        # --------------------------------

        valid_commodities, quarantine_commodities = (
            clean_reference_data(commodities, "commodity_id")
        )

        valid_counterparties, quarantine_counterparties = (
            clean_reference_data(counterparties, "counterparty_id")
        )

        commodity_ids = [
            row["commodity_id"]
            for row in valid_commodities.select("commodity_id").collect()
        ]

        counterparty_ids = [
            row["counterparty_id"]
            for row in valid_counterparties.select("counterparty_id").collect()
        ]

        # --------------------------------
        # Validate trades
        # --------------------------------

        valid_trades, quarantine_trades = validate_trades(
            trades,
            commodity_ids,
            counterparty_ids
        )

        # --------------------------------
        # Verify record counts
        # --------------------------------

        source_trade_count = trades.count()
        valid_trade_count = valid_trades.count()
        quarantine_trade_count = quarantine_trades.count()

        if source_trade_count != (
            valid_trade_count + quarantine_trade_count
        ):
            raise ValueError(
                "Trade record count mismatch. "
                "Some records may have been lost."
            )

        # --------------------------------
        # Prepare output paths
        # --------------------------------

        silver_path = f"{base_path}/silver"

        partition_path = (
            f"ingestion_date={run_date}/run_id={run_id}"
        )

        # --------------------------------
        # Write trade datasets
        # --------------------------------

        write_parquet(
            valid_trades,
            f"{silver_path}/valid/trades/{partition_path}"
        )

        write_parquet(
            quarantine_trades,
            f"{silver_path}/quarantine/trades/{partition_path}"
        )

        # --------------------------------
        # Write reference datasets
        # --------------------------------

        write_parquet(
            valid_commodities,
            f"{silver_path}/valid/commodities/{partition_path}"
        )

        write_parquet(
            quarantine_commodities,
            f"{silver_path}/quarantine/commodities/{partition_path}"
        )

        write_parquet(
            valid_counterparties,
            f"{silver_path}/valid/counterparties/{partition_path}"
        )

        write_parquet(
            quarantine_counterparties,
            f"{silver_path}/quarantine/counterparties/{partition_path}"
        )

        # --------------------------------
        # Final summary
        # --------------------------------

        print("Silver transformation completed.")

        print("Source trades:", source_trade_count)
        print("Valid trades:", valid_trade_count)
        print("Quarantined trades:", quarantine_trade_count)

        print("Valid commodities:", valid_commodities.count())
        print("Quarantined commodities:", quarantine_commodities.count())

        print("Valid counterparties:", valid_counterparties.count())
        print("Quarantined counterparties:", quarantine_counterparties.count())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
