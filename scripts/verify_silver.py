from src.config.spark_config import (
    get_spark,
    SILVER_DIR,
    QUARANTINE_DIR
)


def main():
    spark = get_spark("Verify-Silver")

    try:
        datasets = [
            "accounts",
            "opportunities",
            "contracts",
            "renewal_events"
        ]

        for dataset in datasets:
            silver = (
                spark.read.format("delta")
                .load(str(SILVER_DIR / dataset))
            )

            quarantine = (
                spark.read.format("delta")
                .load(str(QUARANTINE_DIR / dataset))
            )

            print(f"\n===== {dataset.upper()} =====")
            silver.printSchema()

            print("Silver count:", silver.count())
            print("Quarantine count:", quarantine.count())

        print("\nSilver verification completed.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
