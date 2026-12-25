from pyspark.sql import functions as F

from src.config.spark_config import (
    get_spark,
    SILVER_DIR,
    GOLD_DIR
)


# Fixed reporting date for reproducible synthetic data.
AS_OF_DATE = "2026-12-25"


def load_silver(spark, dataset):
    return (
        spark.read
        .format("delta")
        .load(str(SILVER_DIR / dataset))
    )


def save_gold(df, table_name):
    path = GOLD_DIR / table_name

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(path))
    )

    print(f"Gold table saved: {table_name}")


def build_contract_analytics(spark):
    accounts = load_silver(spark, "accounts")
    contracts = load_silver(spark, "contracts")
    events = load_silver(spark, "renewal_events")

    # Aggregate renewal events before joining to avoid
    # multiplying contract values.
    event_summary = (
        events.groupBy("contract_id")
        .agg(
            F.count("*").alias("renewal_event_count"),
            F.sum(
                F.when(
                    F.col("sentiment") == "Negative", 1
                ).otherwise(0)
            ).alias("negative_event_count"),
            F.max("event_date").alias("latest_event_date")
        )
    )

    account_details = accounts.select(
        "account_id",
        "account_name",
        "industry",
        "region",
        "annual_revenue",
        "health_score"
    )

    analytics = (
        contracts
        .join(account_details, "account_id", "left")
        .join(event_summary, "contract_id", "left")
        .fillna({
            "renewal_event_count": 0,
            "negative_event_count": 0
        })
        .withColumn(
            "reporting_date",
            F.to_date(F.lit(AS_OF_DATE))
        )
        .withColumn(
            "days_to_renewal",
            F.datediff(
                F.col("contract_end_date"),
                F.col("reporting_date")
            )
        )
    )

    return analytics


def build_account_analytics(spark, contract_analytics):
    accounts = load_silver(spark, "accounts")
    opportunities = load_silver(spark, "opportunities")

    contract_summary = (
        contract_analytics
        .groupBy("account_id")
        .agg(
            F.count("*").alias("contract_count"),
            F.sum("annual_contract_value")
            .alias("total_contract_value"),
            F.avg("product_usage_pct")
            .alias("avg_product_usage"),
            F.sum("open_support_tickets")
            .alias("total_support_tickets"),
            F.sum("negative_event_count")
            .alias("negative_event_count")
        )
    )

    opportunity_summary = (
        opportunities
        .groupBy("account_id")
        .agg(
            F.count("*").alias("opportunity_count"),
            F.sum("amount").alias("total_opportunity_value"),
            F.sum(
                F.col("amount") *
                F.col("probability") / 100.0
            ).alias("weighted_opportunity_value")
        )
    )

    return (
        accounts.select(
            "account_id",
            "account_name",
            "industry",
            "region",
            "health_score"
        )
        .join(contract_summary, "account_id", "left")
        .join(opportunity_summary, "account_id", "left")
        .fillna({
            "contract_count": 0,
            "total_contract_value": 0,
            "total_support_tickets": 0,
            "negative_event_count": 0,
            "opportunity_count": 0,
            "total_opportunity_value": 0,
            "weighted_opportunity_value": 0.0
        })
    )


def build_renewal_calendar(contract_analytics):
    return (
        contract_analytics
        .filter(F.col("days_to_renewal").between(0, 90))
        .select(
            "contract_id",
            "account_id",
            "account_name",
            "region",
            "contract_end_date",
            "days_to_renewal",
            "annual_contract_value",
            "auto_renewal",
            "health_score",
            "product_usage_pct",
            "open_support_tickets",
            "negative_event_count"
        )
        .orderBy("days_to_renewal")
    )


def main():
    spark = get_spark("Salesforce-Gold-Analytics")

    try:
        print("\n===== GOLD ANALYTICS =====")

        contracts = build_contract_analytics(spark).cache()

        try:
            accounts = build_account_analytics(
                spark, contracts
            )

            calendar = build_renewal_calendar(contracts)

            save_gold(contracts, "contract_analytics")
            save_gold(accounts, "account_analytics")
            save_gold(calendar, "renewal_calendar")

            print("\n===== GOLD SUMMARY =====")
            print("Contract analytics:", contracts.count())
            print("Account analytics:", accounts.count())
            print("Renewals within 90 days:", calendar.count())

            print("\n===== CONTRACT SAMPLE =====")
            contracts.select(
                "contract_id",
                "account_name",
                "annual_contract_value",
                "health_score",
                "days_to_renewal",
                "negative_event_count"
            ).show(5, truncate=False)

            print("Gold analytics: COMPLETED")

        finally:
            contracts.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
