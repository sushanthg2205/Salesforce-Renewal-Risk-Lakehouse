from pyspark.sql import functions as F

from src.config.spark_config import (
    get_spark,
    BRONZE_DIR,
    SILVER_DIR,
    QUARANTINE_DIR
)


# Explicit types for each Salesforce dataset.
SCHEMAS = {
    "accounts": {
        "annual_revenue": "long",
        "customer_since": "date",
        "health_score": "int",
        "last_modified_date": "date"
    },
    "opportunities": {
        "amount": "long",
        "close_date": "date",
        "probability": "int",
        "last_modified_date": "date"
    },
    "contracts": {
        "contract_start_date": "date",
        "contract_end_date": "date",
        "annual_contract_value": "long",
        "product_usage_pct": "int",
        "open_support_tickets": "int",
        "last_modified_date": "date"
    },
    "renewal_events": {
        "event_date": "date",
        "last_modified_date": "date"
    }
}

REQUIRED_FIELDS = {
    "accounts": [
        "account_id",
        "account_name"
    ],
    "opportunities": [
        "opportunity_id",
        "account_id"
    ],
    "contracts": [
        "contract_id",
        "account_id"
    ],
    "renewal_events": [
        "event_id",
        "account_id",
        "contract_id"
    ]
}


def business_rules(dataset):
    if dataset == "accounts":
        return [
            (
                F.col("annual_revenue") > 0,
                "Invalid annual revenue"
            ),
            (
                F.col("health_score").between(0, 100),
                "Invalid health score"
            )
        ]

    if dataset == "opportunities":
        return [
            (
                F.col("amount") > 0,
                "Invalid opportunity amount"
            ),
            (
                F.col("probability").between(0, 100),
                "Invalid probability"
            )
        ]

    if dataset == "contracts":
        return [
            (
                F.col("annual_contract_value") > 0,
                "Invalid contract value"
            ),
            (
                F.col("product_usage_pct").between(0, 100),
                "Invalid product usage"
            ),
            (
                F.col("open_support_tickets") >= 0,
                "Invalid support ticket count"
            ),
            (
                F.col("contract_end_date")
                >= F.col("contract_start_date"),
                "Invalid contract date range"
            ),
            (
                F.col("auto_renewal").isin("Yes", "No"),
                "Invalid auto renewal"
            )
        ]

    if dataset == "renewal_events":
        return [
            (
                F.col("sentiment").isin(
                    "Positive", "Neutral", "Negative"
                ),
                "Invalid sentiment"
            )
        ]

    return []


def transform_dataset(spark, dataset):
    source_path = BRONZE_DIR / dataset
    silver_path = SILVER_DIR / dataset
    quarantine_path = QUARANTINE_DIR / dataset

    df = (
        spark.read
        .format("delta")
        .load(str(source_path))
    )

    # Preserve the original values for quarantine inspection.
    df = df.withColumn(
        "_source_record",
        F.to_json(
            F.struct(*[F.col(c) for c in df.columns])
        )
    )

    # Trim whitespace from source strings.
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(name, F.trim(F.col(name)))

    # Convert source fields to explicit data types.
    for name, dtype in SCHEMAS[dataset].items():
        df = df.withColumn(
            name,
            F.expr(f"try_cast(`{name}` as {dtype})")
        )

    rules = []

    # Required identifiers and names.
    for name in REQUIRED_FIELDS[dataset]:
        rules.append((
            F.col(name).isNotNull() & (F.col(name) != ""),
            f"Missing {name}"
        ))

    # All typed fields must have valid values.
    for name in SCHEMAS[dataset]:
        rules.append((
            F.col(name).isNotNull(),
            f"Missing or invalid {name}"
        ))

    rules.extend(business_rules(dataset))

    # Collect all failed rules for each record.
    errors = [
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(message)
        )
        for condition, message in rules
    ]

    checked = df.withColumn(
        "quality_errors",
        F.concat_ws("; ", *errors)
    ).cache()

    try:
        valid = (
            checked
            .filter(F.col("quality_errors") == "")
            .drop("quality_errors", "_source_record")
        )

        invalid = checked.filter(
            F.col("quality_errors") != ""
        )

        total_count = checked.count()
        valid_count = valid.count()
        invalid_count = total_count - valid_count

        (
            valid.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(silver_path))
        )

        (
            invalid.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(quarantine_path))
        )

        print(f"\nDataset: {dataset}")
        print(f"Bronze records: {total_count}")
        print(f"Silver records: {valid_count}")
        print(f"Quarantined records: {invalid_count}")

        return total_count, valid_count, invalid_count

    finally:
        checked.unpersist()


def main():
    spark = get_spark("Salesforce-Silver-Transformation")

    try:
        print("\n===== SILVER TRANSFORMATION =====")

        results = []

        for dataset in SCHEMAS:
            results.append(
                transform_dataset(spark, dataset)
            )

        print("\n===== SILVER SUMMARY =====")
        print("Bronze records:", sum(r[0] for r in results))
        print("Silver records:", sum(r[1] for r in results))
        print("Quarantined records:", sum(r[2] for r in results))

        print("\nSilver transformation: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
