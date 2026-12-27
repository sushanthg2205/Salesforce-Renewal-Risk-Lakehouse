# Salesforce Renewal Risk Lakehouse

An end-to-end AI Data Engineering portfolio project that processes synthetic Salesforce-style customer, opportunity, contract and renewal event data through a local Delta Lake architecture.

The platform identifies renewal risk using explainable business rules and provides an interactive customer success dashboard.

## Business Problem

Customer success teams need to identify contracts at risk of non-renewal before their expiration dates.

This project helps teams:
- Identify high-risk renewal contracts.
- Prioritize customer outreach.
- Monitor upcoming renewals.
- Analyze contract value associated with risk.
- Recommend customer success actions.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.8 | Data engineering and business logic |
| PySpark 3.5.7 | Distributed data processing |
| Delta Lake 3.3.2 | Transactional lakehouse storage and CDC |
| Streamlit | Interactive dashboard |
| Plotly | Data visualization |
| Pandas | Dashboard data processing |
| Pytest | Automated testing |
| Git and GitHub | Version control and portfolio |

## Architecture

```mermaid
flowchart TD
    A[Synthetic Salesforce Data] --> B[Bronze Delta Lake]
    B --> C[Silver Delta Lake]
    C --> D[Data Quality and Referential Integrity]
    C --> E[Account CDC Demo]
    D --> F[Gold Analytics]
    F --> G[Renewal Risk Scoring]
    G --> H[Streamlit Control Tower]
```

## Data Pipeline

### 1. Synthetic Data Generation

The project generates 3,500 Salesforce-style records.

| Dataset | Records |
|---|---:|
| Accounts | 500 |
| Opportunities | 1,000 |
| Contracts | 500 |
| Renewal events | 1,500 |
| Total | 3,500 |

### 2. Bronze Layer

Ingests raw source data into Delta tables for downstream processing.

### 3. Silver Layer

Transforms and validates the source datasets, preparing clean records for analytics.

### 4. Change Data Capture

Demonstrates Delta Lake MERGE operations using account-level changes:

- One insert
- One update
- One delete

The CDC demonstration preserves the original Silver dataset.

### 5. Data Quality

Validates data integrity, including duplicate identifiers and relationships between accounts, opportunities, contracts and renewal events.

### 6. Gold Layer

Produces business-ready analytics tables:

- Contract analytics
- Account analytics
- Renewal calendar
- Renewal risk scores

## Renewal Risk Scoring

The project uses an explainable, rule-based scoring model with a maximum score of 100.

| Risk factor | Maximum points |
|---|---:|
| Customer health score | 25 |
| Product usage | 25 |
| Open support tickets | 20 |
| Negative renewal events | 15 |
| Auto-renewal status | 15 |
| Total | 100 |

### Risk Categories

| Category | Score | Recommended action |
|---|---|---|
| High | 60–100 | Immediate customer success outreach |
| Medium | 30–59 | Schedule renewal review |
| Low | 0–29 | Continue standard renewal follow-up |

The scores are illustrative business rules, not statistically calibrated churn probabilities.

## Verified Project Results

The generated dataset and pipeline produced the following results:

| Metric | Result |
|---|---:|
| Upcoming renewals within 90 days | 216 |
| High-risk contracts | 61 |
| Medium-risk contracts | 134 |
| Low-risk contracts | 21 |
| Total upcoming contract value | 21,883,273 |
| High-risk contract value | 6,344,151 |
| Invalid risk scores | 0 |
| Automated tests passed | 26 |

The contract values represent the value associated with each risk category, not predicted revenue loss.

## Dashboard Features

- Upcoming renewal KPI
- High-risk contract KPI
- Total contract value
- High-risk contract value
- Risk distribution charts
- Renewal timeline
- Priority renewal contracts
- Interactive risk and renewal window filters
- CSV report download
- Risk scoring methodology

## Project Structure

```text
Salesforce-Renewal-Risk-Lakehouse/
├── app/
│   └── streamlit_app.py
├── data/
├── scripts/
│   ├── verify_bronze.py
│   ├── verify_silver.py
│   └── verify_spark.py
├── src/
│   ├── bronze/
│   ├── cdc/
│   ├── config/
│   ├── gold/
│   ├── ingestion/
│   ├── quality/
│   ├── scoring/
│   └── silver/
├── tests/
│   ├── test_gold_pipeline.py
│   └── test_renewal_risk_scoring.py
├── requirements.txt
├── .gitignore
└── README.md
```

## Local Setup

### Prerequisites

- Python 3.8
- Java 17
- Git
- Linux or Windows with WSL

### Create a Virtual Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### Install Dependencies

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### Run the Pipeline

Run the following modules in order from the project root:

```bash
python -m src.ingestion.generate_salesforce_data
python -m src.bronze.bronze_ingestion
python -m src.silver.silver_transformation
python -m src.quality.referential_integrity
python -m src.cdc.account_cdc
python -m src.gold.gold_analytics
python -m src.scoring.renewal_risk_scoring
```

The project uses local Spark and Delta Lake storage. No Salesforce or AWS account is required.

The initial Spark startup may download the required Delta Lake dependencies.

### Run the Dashboard

```bash
streamlit run app/streamlit_app.py --server.port 8501
```

Open http://localhost:8501 in your browser.

### Run Automated Tests

After generating the pipeline outputs:

```bash
python -m pytest tests/ -v
```

The verified test suite contains 26 passing tests covering scoring logic and generated Gold table validation.

## Testing Coverage

- Minimum and maximum risk scores
- Risk category thresholds
- Individual risk factors
- Recommended actions
- Contract count preservation
- Duplicate and null contract identifiers
- Renewal window validation
- Gold table consistency

## Screenshots

Dashboard screenshots will be added here.

## Future Improvements

- Cloud-based storage and processing
- Scheduled pipeline orchestration
- Real Salesforce API integration
- Machine learning-based churn prediction
- Model evaluation and monitoring
- Automated deployment

## Disclaimer

This project uses synthetic Salesforce-style data for educational and portfolio purposes. It is not an official Salesforce product.


## Dashboard Screenshots

### 1. Dashboard Overview
![Dashboard Overview](screenshots/01-dashboard-overview.png)

### 2. Risk Distribution
![Risk Distribution](screenshots/02-risk-distribution.png)

### 3. Upcoming Renewal Timeline
![Renewal Timeline](screenshots/03-renewal-timeline.png)

### 4. Priority Renewal Contracts
![Priority Contracts](screenshots/04-priority-contracts.png)

### 5. Risk Scoring Methodology
![Risk Methodology](screenshots/05-risk-methodology.png)

### 6. Automated Test Results
![Test Results](screenshots/06-test-results.png)

