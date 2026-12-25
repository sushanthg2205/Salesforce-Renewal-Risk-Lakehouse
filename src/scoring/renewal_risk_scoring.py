from pyspark.sql import functions as F

from src.config.spark_config import (
    get_spark,
    GOLD_DIR
)


def calculate_risk_scores(df):
    # Account health risk: maximum 25 points
    health_risk = (
        F.when(F.col("health_score") < 40, 25)
        .when(F.col("health_score") < 60, 18)
        .when(F.col("health_score") < 80, 8)
        .otherwise(0)
    )

    # Product usage risk: maximum 25 points
    usage_risk = (
        F.when(F.col("product_usage_pct") < 30, 25)
        .when(F.col("product_usage_pct") < 50, 18)
        .when(F.col("product_usage_pct") < 70, 8)
        .otherwise(0)
    )

    # Support ticket risk: maximum 20 points
    support_risk = (
        F.when(F.col("open_support_tickets") >= 8, 20)
        .when(F.col("open_support_tickets") >= 5, 15)
        .when(F.col("open_support_tickets") >= 2, 8)
        .otherwise(0)
    )

    # Negative renewal events: maximum 15 points
    sentiment_risk = (
        F.when(F.col("negative_event_count") >= 3, 15)
        .when(F.col("negative_event_count") == 2, 10)
        .when(F.col("negative_event_count") == 1, 5)
        .otherwise(0)
    )

    # Auto-renewal risk: maximum 15 points
    auto_renewal_risk = (
        F.when(F.col("auto_renewal") == "No", 15)
        .otherwise(0)
    )

    scored = (
        df
        .withColumn("health_risk_points", health_risk)
        .withColumn("usage_risk_points", usage_risk)
        .withColumn("support_risk_points", support_risk)
        .withColumn("sentiment_risk_points", sentiment_risk)
        .withColumn("auto_renewal_risk_points", auto_renewal_risk)
        .withColumn(
            "risk_score",
            F.col("health_risk_points")
            + F.col("usage_risk_points")
            + F.col("support_risk_points")
            + F.col("sentiment_risk_points")
            + F.col("auto_renewal_risk_points")
        )
        .withColumn(
            "risk_category",
            F.when(F.col("risk_score") >= 60, "High")
            .when(F.col("risk_score") >= 30, "Medium")
            .otherwise("Low")
        )
    )

    return scored


def add_recommended_action(df):
    return df.withColumn(
        "recommended_action",
        F.when(
            F.col("risk_category") == "High",
            "Immediate customer success outreach"
        )
        .when(
            F.col("risk_category") == "Medium",
            "Schedule renewal review"
        )
        .otherwise(
            "Continue standard renewal follow-up"
        )
    )


def main():
    spark = get_spark("Salesforce-Renewal-Risk-Scoring")

    try:
        print("\n===== RENEWAL RISK SCORING =====")

        source = (
            spark.read
            .format("delta")
            .load(str(GOLD_DIR / "renewal_calendar"))
        )

        scored = add_recommended_action(
            calculate_risk_scores(source)
        ).cache()

        try:
            total = scored.count()

            invalid_scores = (
                scored
                .filter(
                    F.col("risk_score").isNull()
                    | (F.col("risk_score") < 0)
                    | (F.col("risk_score") > 100)
                )
                .count()
            )

            if invalid_scores:
                raise ValueError("Invalid risk scores detected")

            (
                scored.write
                .format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .save(str(GOLD_DIR / "renewal_risk_scores"))
            )

            print("\n===== RISK CATEGORY DISTRIBUTION =====")

            (
                scored
                .groupBy("risk_category")
                .agg(
                    F.count("*").alias("contract_count"),
                    F.sum("annual_contract_value")
                    .alias("total_contract_value"),
                    F.round(F.avg("risk_score"), 2)
                    .alias("average_risk_score")
                )
                .orderBy(F.desc("average_risk_score"))
                .show(truncate=False)
            )

            print("\n===== TOP 10 HIGHEST RISK CONTRACTS =====")

            (
                scored
                .select(
                    "contract_id",
                    "account_name",
                    "annual_contract_value",
                    "days_to_renewal",
                    "risk_score",
                    "risk_category",
                    "recommended_action"
                )
                .orderBy(
                    F.desc("risk_score"),
                    F.asc("days_to_renewal"),
                    F.asc("contract_id")
                )
                .show(10, truncate=False)
            )

            print("\n===== SCORING SUMMARY =====")
            print("Input contracts:", total)
            print("Scored contracts:", total)
            print("Invalid scores:", invalid_scores)
            print("Output table: renewal_risk_scores")
            print("Renewal risk scoring: PASSED")

        finally:
            scored.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
