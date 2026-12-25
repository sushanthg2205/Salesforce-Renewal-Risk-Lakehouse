import pytest
from pyspark.sql import functions as F

from src.config.spark_config import get_spark, GOLD_DIR


@pytest.fixture(scope="module")
def spark():
    session = get_spark("Salesforce-Gold-Pipeline-Tests")
    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture(scope="module")
def gold_tables(spark):
    names = [
        "contract_analytics",
        "account_analytics",
        "renewal_calendar",
        "renewal_risk_scores",
    ]

    return {
        name: (
            spark.read
            .format("delta")
            .load(str(GOLD_DIR / name))
            .cache()
        )
        for name in names
    }


def test_contract_analytics_not_empty(gold_tables):
    assert gold_tables["contract_analytics"].count() > 0


def test_account_analytics_not_empty(gold_tables):
    assert gold_tables["account_analytics"].count() > 0


def test_renewal_calendar_not_empty(gold_tables):
    assert gold_tables["renewal_calendar"].count() > 0


def test_scored_contract_count_preserved(gold_tables):
    calendar = gold_tables["renewal_calendar"]
    scores = gold_tables["renewal_risk_scores"]

    assert calendar.count() == scores.count()


def test_no_duplicate_scored_contracts(gold_tables):
    scores = gold_tables["renewal_risk_scores"]

    duplicates = (
        scores.groupBy("contract_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    assert duplicates == 0


def test_no_null_contract_ids(gold_tables):
    scores = gold_tables["renewal_risk_scores"]

    assert scores.filter(
        F.col("contract_id").isNull()
    ).count() == 0


def test_renewal_window(gold_tables):
    calendar = gold_tables["renewal_calendar"]

    invalid = calendar.filter(
        F.col("days_to_renewal").isNull()
        | (F.col("days_to_renewal") < 0)
        | (F.col("days_to_renewal") > 90)
    ).count()

    assert invalid == 0


def test_valid_risk_scores(gold_tables):
    scores = gold_tables["renewal_risk_scores"]

    invalid = scores.filter(
        F.col("risk_score").isNull()
        | (F.col("risk_score") < 0)
        | (F.col("risk_score") > 100)
    ).count()

    assert invalid == 0


def test_valid_risk_categories(gold_tables):
    scores = gold_tables["renewal_risk_scores"]

    invalid = scores.filter(
        F.col("risk_category").isNull()
        | ~F.col("risk_category").isin(
            "High", "Medium", "Low"
        )
    ).count()

    assert invalid == 0


def test_risk_category_matches_score(gold_tables):
    scores = gold_tables["renewal_risk_scores"]

    expected = (
        F.when(F.col("risk_score") >= 60, "High")
        .when(F.col("risk_score") >= 30, "Medium")
        .otherwise("Low")
    )

    invalid = scores.filter(
        F.col("risk_category") != expected
    ).count()

    assert invalid == 0


def test_positive_contract_values(gold_tables):
    scores = gold_tables["renewal_risk_scores"]

    invalid = scores.filter(
        F.col("annual_contract_value").isNull()
        | (F.col("annual_contract_value") <= 0)
    ).count()

    assert invalid == 0


def test_recommended_actions_present(gold_tables):
    scores = gold_tables["renewal_risk_scores"]

    invalid = scores.filter(
        F.col("recommended_action").isNull()
        | (F.trim(F.col("recommended_action")) == "")
    ).count()

    assert invalid == 0


def test_scored_contract_ids_match_calendar(gold_tables):
    calendar_ids = gold_tables["renewal_calendar"].select(
        "contract_id"
    )

    scored_ids = gold_tables["renewal_risk_scores"].select(
        "contract_id"
    )

    assert calendar_ids.exceptAll(scored_ids).count() == 0
    assert scored_ids.exceptAll(calendar_ids).count() == 0
