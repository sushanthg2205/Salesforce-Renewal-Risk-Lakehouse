from pyspark.sql import functions as F

from src.config.spark_config import get_spark, SILVER_DIR


PRIMARY_KEYS = {
    "accounts": "account_id",
    "opportunities": "opportunity_id",
    "contracts": "contract_id",
    "renewal_events": "event_id"
}


def load_silver_tables(spark):
    return {
        name: spark.read.format("delta").load(
            str(SILVER_DIR / name)
        )
        for name in PRIMARY_KEYS
    }


def duplicate_key_count(df, key):
    return (
        df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )


def orphan_count(child, parent, key):
    return (
        child.join(
            parent.select(key).distinct(),
            on=key,
            how="left_anti"
        )
        .count()
    )


def contract_account_mismatch_count(events, contracts):
    return (
        events.alias("e")
        .join(
            contracts.alias("c"),
            F.col("e.contract_id") == F.col("c.contract_id"),
            "inner"
        )
        .filter(
            F.col("e.account_id") != F.col("c.account_id")
        )
        .count()
    )


def main():
    spark = get_spark("Salesforce-Referential-Integrity")

    try:
        tables = load_silver_tables(spark)
        checks = []

        print("\n===== PRIMARY KEY CHECKS =====")

        for name, key in PRIMARY_KEYS.items():
            count = duplicate_key_count(tables[name], key)
            checks.append((f"{name}: duplicate keys", count))

        print("\n===== FOREIGN KEY CHECKS =====")

        relationships = [
            ("opportunities", "accounts", "account_id"),
            ("contracts", "accounts", "account_id"),
            ("renewal_events", "accounts", "account_id"),
            ("renewal_events", "contracts", "contract_id")
        ]

        for child, parent, key in relationships:
            count = orphan_count(
                tables[child], tables[parent], key
            )
            checks.append((
                f"{child} -> {parent} ({key})",
                count
            ))

        mismatches = contract_account_mismatch_count(
            tables["renewal_events"],
            tables["contracts"]
        )

        checks.append((
            "Renewal event contract/account mismatch",
            mismatches
        ))

        print("\n===== DATA QUALITY RESULTS =====")

        for name, count in checks:
            status = "PASS" if count == 0 else "FAIL"
            print(f"{status} | {name} | Violations: {count}")

        failed = sum(1 for _, count in checks if count > 0)

        print("\n===== QUALITY SUMMARY =====")
        print("Total checks:", len(checks))
        print("Passed checks:", len(checks) - failed)
        print("Failed checks:", failed)

        if failed:
            raise RuntimeError("Referential integrity checks FAILED")

        print("Referential integrity: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
