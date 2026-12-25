import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.config.spark_config import get_spark, GOLD_DIR


st.set_page_config(
    page_title="Salesforce Renewal Risk",
    page_icon="📊",
    layout="wide",
)

st.title("Salesforce Renewal Risk Control Tower")

st.caption(
    "Customer renewal intelligence powered by "
    "PySpark, Delta Lake, Streamlit and Plotly"
)


@st.cache_resource
def create_spark():
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


@st.cache_data(ttl=300)
def load_risk_scores():
    spark = create_spark()
    path = str(Path(GOLD_DIR) / "renewal_risk_scores")

    return (
        spark.read
        .format("delta")
        .load(path)
        .toPandas()
    )


try:
    df = load_risk_scores()
except Exception as exc:
    st.error("Unable to load the renewal risk Delta table.")
    st.exception(exc)
    st.stop()

if df.empty:
    st.warning("No scored contracts found.")
    st.stop()


# Sidebar filters
st.sidebar.header("Dashboard Filters")

categories = ["High", "Medium", "Low"]

selected_categories = st.sidebar.multiselect(
    "Risk category",
    categories,
    default=categories,
)

max_days = st.sidebar.slider(
    "Days until renewal",
    min_value=0,
    max_value=90,
    value=90,
)

filtered = df[
    df["risk_category"].isin(selected_categories)
    & (df["days_to_renewal"] <= max_days)
].copy()

if filtered.empty:
    st.warning("No contracts match the selected filters.")
    st.stop()


# KPI metrics
high_risk = filtered[
    filtered["risk_category"] == "High"
]

total_value = filtered["annual_contract_value"].sum()
high_risk_value = high_risk["annual_contract_value"].sum()

col1, col2, col3, col4 = st.columns(4)

col1.metric("Upcoming Renewals", f"{len(filtered):,}")
col2.metric("High-Risk Contracts", f"{len(high_risk):,}")
col3.metric("Total Contract Value", f"{total_value:,.0f}")
col4.metric("High-Risk Contract Value", f"{high_risk_value:,.0f}")

st.divider()


# Risk distribution
st.subheader("Risk Distribution")

distribution = (
    filtered.groupby("risk_category", as_index=False)
    .agg(
        contract_count=("contract_id", "count"),
        total_contract_value=("annual_contract_value", "sum"),
    )
)

left, right = st.columns(2)

with left:
    fig = px.pie(
        distribution,
        names="risk_category",
        values="contract_count",
        hole=0.45,
        title="Contracts by Risk Category",
    )
    st.plotly_chart(fig, use_container_width=True)

with right:
    fig = px.bar(
        distribution,
        x="risk_category",
        y="total_contract_value",
        color="risk_category",
        title="Contract Value by Risk Category",
    )
    st.plotly_chart(fig, use_container_width=True)


# Renewal timeline
st.subheader("Upcoming Renewal Timeline")

timeline = filtered.copy()

timeline["renewal_window"] = pd.cut(
    timeline["days_to_renewal"],
    bins=[-1, 30, 60, 90],
    labels=["0–30 days", "31–60 days", "61–90 days"],
)

timeline = (
    timeline.groupby(
        ["renewal_window", "risk_category"],
        observed=True,
    )
    .size()
    .reset_index(name="contract_count")
)

fig = px.bar(
    timeline,
    x="renewal_window",
    y="contract_count",
    color="risk_category",
    barmode="stack",
    title="Renewals by Time Window",
)

st.plotly_chart(fig, use_container_width=True)


# Priority contracts
st.subheader("Priority Renewal Contracts")

columns = [
    "contract_id",
    "account_name",
    "annual_contract_value",
    "days_to_renewal",
    "risk_score",
    "risk_category",
    "recommended_action",
]

priority = (
    filtered.sort_values(
        ["risk_score", "days_to_renewal"],
        ascending=[False, True],
    )[columns]
)

st.dataframe(
    priority,
    use_container_width=True,
    hide_index=True,
)

st.download_button(
    label="Download Renewal Risk Report",
    data=priority.to_csv(index=False).encode("utf-8"),
    file_name="renewal_risk_report.csv",
    mime="text/csv",
)


# Methodology
with st.expander("Risk Scoring Methodology"):
    st.markdown(
        """
        The risk score is a rule-based score from 0 to 100.

        Factors include:
        - Customer health score
        - Product usage
        - Open support tickets
        - Negative renewal events
        - Auto-renewal status

        Risk categories:
        - High: 60–100
        - Medium: 30–59
        - Low: 0–29

        Scores are illustrative business rules applied to synthetic
        Salesforce-style data, not calibrated churn probabilities.
        """
    )

st.caption(
    "Salesforce Renewal Risk Lakehouse | "
    "Synthetic data | Local Delta Lake architecture"
)
