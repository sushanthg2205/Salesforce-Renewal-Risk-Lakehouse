from src.config.spark_config import (
    get_spark,
    BRONZE_DIR
)


def main():
    spark = get_spark("Verify-Bronze")

    try:
        df = (
            spark.read
            .format("delta")
            .load(str(BRONZE_DIR / "accounts"))
        )

        print("\n===== ACCOUNTS SCHEMA =====")
        df.printSchema()

        print("\n===== SAMPLE RECORDS =====")
        df.show(5, truncate=False)

        print("Account count:", df.count())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
