from pyspark.sql import functions as F
from delta.tables import DeltaTable

from src.config.spark_config import (
    get_spark,
    DATA_DIR,
    SILVER_DIR
)


CDC_PATH = DATA_DIR / "cdc" / "accounts"
INCREMENTAL_PATH = DATA_DIR / "incremental" / "accounts"


def initialize_target(spark):
    """Create a separate CDC target from Silver accounts."""

    accounts = (
        spark.read
        .format("delta")
        .load(str(SILVER_DIR / "accounts"))
    )

    (
        accounts.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(CDC_PATH))
    )

    return accounts


def generate_incremental_batch(spark, accounts):
    """Generate one INSERT, one UPDATE and one DELETE."""

    sample = (
        accounts
        .orderBy("account_id")
        .limit(2)
        .collect()
    )

    if len(sample) < 2:
        raise ValueError("At least two accounts are required.")

    update_id = sample[0]["account_id"]
    delete_id = sample[1]["account_id"]

    new_id = "ACC_CDC_NEW_001"

    if accounts.filter(
        F.col("account_id") == new_id
    ).count() > 0:
        raise ValueError("New account ID already exists.")

    # INSERT: create a new account using a valid template.
    insert_df = (
        accounts
        .filter(F.col("account_id") == update_id)
        .withColumn("account_id", F.lit(new_id))
        .withColumn(
            "account_name",
            F.lit("CDC Demo Enterprise")
        )
        .withColumn("health_score", F.lit(85))
        .withColumn(
            "last_modified_date",
            F.current_date()
        )
        .withColumn("operation", F.lit("INSERT"))
    )

    # UPDATE: change an existing account's health score.
    update_df = (
        accounts
        .filter(F.col("account_id") == update_id)
        .withColumn(
            "health_score",
            F.when(
                F.col("health_score") >= 90,
                F.lit(60)
            ).otherwise(F.col("health_score") + 10)
        )
        .withColumn(
            "last_modified_date",
            F.current_date()
        )
        .withColumn("operation", F.lit("UPDATE"))
    )

    # DELETE: mark a different account for removal.
    delete_df = (
        accounts
        .filter(F.col("account_id") == delete_id)
        .withColumn("operation", F.lit("DELETE"))
    )

    changes = (
        insert_df
        .unionByName(update_df)
        .unionByName(delete_df)
    )

    (
        changes.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(INCREMENTAL_PATH))
    )

    print("\nIncremental batch generated:")

    changes.select(
        "account_id",
        "account_name",
        "health_score",
        "operation"
    ).show(truncate=False)

    return update_id, delete_id, new_id


def apply_cdc(spark):
    """Apply incremental changes using Delta MERGE."""

    changes = (
        spark.read
        .format("delta")
        .load(str(INCREMENTAL_PATH))
    )

    duplicate_keys = (
        changes
        .groupBy("account_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if duplicate_keys:
        raise ValueError(
            "Duplicate account IDs in incremental batch."
        )

    target = DeltaTable.forPath(
        spark,
        str(CDC_PATH)
    )

    # Only update actual account columns.
    account_columns = (
        spark.read
        .format("delta")
        .load(str(CDC_PATH))
        .columns
    )

    assignments = {
        name: f"source.`{name}`"
        for name in account_columns
    }

    (
        target.alias("target")
        .merge(
            changes.alias("source"),
            "target.account_id = source.account_id"
        )
        .whenMatchedDelete(
            condition="source.operation = 'DELETE'"
        )
        .whenMatchedUpdate(
            condition="source.operation = 'UPDATE'",
            set=assignments
        )
        .whenNotMatchedInsert(
            condition="source.operation = 'INSERT'",
            values=assignments
        )
        .execute()
    )


def verify_cdc(
    spark,
    initial_count,
    update_id,
    delete_id,
    new_id
):
    """Verify the three CDC operations."""

    result = (
        spark.read
        .format("delta")
        .load(str(CDC_PATH))
    )

    changes = (
        spark.read
        .format("delta")
        .load(str(INCREMENTAL_PATH))
    )

    final_count = result.count()

    inserted = result.filter(
        F.col("account_id") == new_id
    ).count()

    deleted = result.filter(
        F.col("account_id") == delete_id
    ).count()

    actual_score = (
        result
        .filter(F.col("account_id") == update_id)
        .select("health_score")
        .first()
    )

    expected_score = (
        changes
        .filter(F.col("operation") == "UPDATE")
        .select("health_score")
        .first()["health_score"]
    )

    assert final_count == initial_count
    assert inserted == 1
    assert deleted == 0
    assert actual_score is not None
    assert actual_score["health_score"] == expected_score

    print("\n===== CDC VERIFICATION =====")
    print("Initial account count:", initial_count)
    print("Final account count:", final_count)
    print("Inserted account present:", inserted == 1)
    print("Deleted account absent:", deleted == 0)
    print("Updated health score:", actual_score["health_score"])
    print("UPDATE verification: PASSED")

    print("\n===== DELTA MERGE HISTORY =====")

    (
        DeltaTable.forPath(spark, str(CDC_PATH))
        .history(1)
        .select("version", "operation", "operationMetrics")
        .show(truncate=False)
    )

    print("\nCDC verification: PASSED")


def main():
    spark = get_spark("Salesforce-Account-CDC")

    try:
        print("\n===== ACCOUNT CDC PIPELINE =====")

        accounts = initialize_target(spark)
        initial_count = accounts.count()

        update_id, delete_id, new_id = (
            generate_incremental_batch(spark, accounts)
        )

        apply_cdc(spark)

        verify_cdc(
            spark,
            initial_count,
            update_id,
            delete_id,
            new_id
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
