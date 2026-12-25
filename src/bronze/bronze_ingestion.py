from pyspark.sql.functions import (
    current_timestamp,
    current_date,
    lit
)

from src.config.spark_config import (
    get_spark,
    PROJECT_ROOT,
    BRONZE_DIR
)


RAW_DIR = PROJECT_ROOT / "data" / "raw"

DATASETS = [
    "accounts",
    "opportunities",
    "contracts",
    "renewal_events"
]


def ingest_dataset(spark, dataset_name):
    source_file = f"{dataset_name}.csv"

    input_path = RAW_DIR / source_file
    output_path = BRONZE_DIR / dataset_name

    if not input_path.exists():
        raise FileNotFoundError(
            f"Missing source file: {input_path}"
        )

    print(f"\nIngesting: {source_file}")

    # Read raw CSV values as strings.
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "FAILFAST")
        .csv(str(input_path))
    )

    # Add ingestion metadata.
    bronze_df = (
        df.withColumn(
            "ingestion_timestamp",
            current_timestamp()
        )
        .withColumn(
            "source_file",
            lit(source_file)
        )
        .withColumn(
            "ingestion_date",
            current_date()
        )
    )

    # Write the full snapshot to Delta Lake.
    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(output_path))
    )

    # Verify the saved Delta table.
    saved_df = (
        spark.read
        .format("delta")
        .load(str(output_path))
    )

    record_count = saved_df.count()

    print(f"Dataset: {dataset_name}")
    print(f"Records written: {record_count}")
    print(f"Delta path: {output_path}")

    return record_count


def main():
    spark = get_spark("Salesforce-Bronze-Ingestion")

    try:
        print("\n===== BRONZE INGESTION =====")

        BRONZE_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        results = {}

        for dataset in DATASETS:
            results[dataset] = ingest_dataset(
                spark,
                dataset
            )

        print("\n===== BRONZE SUMMARY =====")

        for dataset, count in results.items():
            print(f"{dataset}: {count} records")

        print(
            "Total records:",
            sum(results.values())
        )

        print("\nBronze ingestion: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
