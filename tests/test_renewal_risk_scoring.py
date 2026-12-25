import pytest
from pyspark.sql import SparkSession

from src.scoring.renewal_risk_scoring import (
    calculate_risk_scores,
    add_recommended_action,
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("Renewal-Risk-Scoring-Tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture(scope="session")
def scored_records(spark):
    data = [
        # ID, health, usage, tickets, negative events, auto renewal
        ("C001", 90, 85, 0, 0, "Yes"),
        ("C002", 20, 15, 10, 4, "No"),
        ("C003", 50, 45, 3, 1, "Yes"),
        ("C004", 80, 70, 0, 0, "No"),
        ("C005", 80, 70, 5, 0, "No"),
        ("C006", 35, 85, 8, 0, "No"),
        ("C007", 40, 30, 2, 2, "Yes"),
        ("C008", 60, 50, 1, 0, "Yes"),
    ]

    schema = """
        contract_id string,
        health_score int,
        product_usage_pct int,
        open_support_tickets int,
        negative_event_count int,
        auto_renewal string
    """

    df = spark.createDataFrame(data, schema)

    scored = add_recommended_action(
        calculate_risk_scores(df)
    )

    return {
        row["contract_id"]: row.asDict()
        for row in scored.collect()
    }


def test_low_risk_minimum_score(scored_records):
    row = scored_records["C001"]

    assert row["risk_score"] == 0
    assert row["risk_category"] == "Low"
    assert row["recommended_action"] == (
        "Continue standard renewal follow-up"
    )


def test_high_risk_maximum_score(scored_records):
    row = scored_records["C002"]

    assert row["risk_score"] == 100
    assert row["risk_category"] == "High"
    assert row["recommended_action"] == (
        "Immediate customer success outreach"
    )


def test_medium_risk_score(scored_records):
    row = scored_records["C003"]

    assert row["risk_score"] == 49
    assert row["risk_category"] == "Medium"
    assert row["recommended_action"] == (
        "Schedule renewal review"
    )


def test_individual_risk_factors(scored_records):
    row = scored_records["C002"]

    assert row["health_risk_points"] == 25
    assert row["usage_risk_points"] == 25
    assert row["support_risk_points"] == 20
    assert row["sentiment_risk_points"] == 15
    assert row["auto_renewal_risk_points"] == 15


def test_low_category_below_threshold(scored_records):
    row = scored_records["C004"]

    assert row["risk_score"] == 15
    assert row["risk_category"] == "Low"


def test_medium_category_at_threshold(scored_records):
    row = scored_records["C005"]

    assert row["risk_score"] == 30
    assert row["risk_category"] == "Medium"


def test_high_category_at_threshold(scored_records):
    row = scored_records["C006"]

    assert row["risk_score"] == 60
    assert row["risk_category"] == "High"


def test_risk_factor_boundaries(scored_records):
    row = scored_records["C007"]

    assert row["health_risk_points"] == 18
    assert row["usage_risk_points"] == 18
    assert row["support_risk_points"] == 8
    assert row["sentiment_risk_points"] == 10
    assert row["risk_score"] == 54


def test_lower_risk_factor_boundaries(scored_records):
    row = scored_records["C008"]

    assert row["health_risk_points"] == 8
    assert row["usage_risk_points"] == 8
    assert row["support_risk_points"] == 0
    assert row["risk_score"] == 16


def test_all_scores_within_valid_range(scored_records):
    for row in scored_records.values():
        assert 0 <= row["risk_score"] <= 100


def test_score_equals_sum_of_factors(scored_records):
    for row in scored_records.values():
        expected = (
            row["health_risk_points"]
            + row["usage_risk_points"]
            + row["support_risk_points"]
            + row["sentiment_risk_points"]
            + row["auto_renewal_risk_points"]
        )

        assert row["risk_score"] == expected


def test_contracts_preserved(scored_records):
    assert len(scored_records) == 8


def test_valid_categories_and_actions(scored_records):
    actions = {
        "High": "Immediate customer success outreach",
        "Medium": "Schedule renewal review",
        "Low": "Continue standard renewal follow-up",
    }

    for row in scored_records.values():
        category = row["risk_category"]

        assert category in actions
        assert row["recommended_action"] == actions[category]
