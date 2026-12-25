from src.config.spark_config import (
    get_spark,
    PROJECT_ROOT
)


def main():
    spark = get_spark("Delta-Lake-Verification")

    test_path = str(
        PROJECT_ROOT / "data" / "spark_test"
    )

    try:
        print("\n===== SPARK VERIFICATION =====")
        print("Spark version:", spark.version)

        data = [
            (1, "Account A", 25000.0),
            (2, "Account B", 45000.0),
            (3, "Account C", 15000.0)
        ]

        columns = [
            "account_id",
            "account_name",
            "annual_revenue"
        ]

        df = spark.createDataFrame(data, columns)

        df.write.format("delta").mode(
            "overwrite"
        ).save(test_path)

        result = spark.read.format("delta").load(
            test_path
        )

        result.show(truncate=False)

        count = result.count()

        print("Total records:", count)

        assert count == 3, "Record count mismatch"

        print("Delta Lake verification: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
