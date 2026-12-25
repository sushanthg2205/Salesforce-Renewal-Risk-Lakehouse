import csv
import random
from datetime import date, timedelta
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"

SEED = 42
AS_OF_DATE = date(2026, 12, 25)

INDUSTRIES = [
    "Technology",
    "Finance",
    "Healthcare",
    "Retail",
    "Manufacturing",
    "Education"
]

REGIONS = [
    "North America",
    "Europe",
    "APAC",
    "India"
]

EVENT_TYPES = [
    "QBR",
    "Support Escalation",
    "Product Usage Review",
    "Renewal Meeting",
    "Customer Feedback"
]


def write_csv(filename, records):
    if not records:
        return

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    path = RAW_DIR / filename

    with path.open(
        "w", newline="", encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(records[0].keys())
        )
        writer.writeheader()
        writer.writerows(records)

    print(f"{filename}: {len(records)} records")


def generate_accounts(rng, count=500):
    accounts = []

    for i in range(1, count + 1):
        accounts.append({
            "account_id": f"ACC{i:05d}",
            "account_name": f"Enterprise Customer {i}",
            "industry": rng.choice(INDUSTRIES),
            "region": rng.choice(REGIONS),
            "annual_revenue": rng.randint(
                100000, 50000000
            ),
            "customer_since": (
                AS_OF_DATE - timedelta(
                    days=rng.randint(365, 2500)
                )
            ).isoformat(),
            "health_score": rng.randint(20, 100),
            "last_modified_date": AS_OF_DATE.isoformat()
        })

    return accounts


def generate_opportunities(accounts, rng):
    opportunities = []

    stages = [
        "Qualification",
        "Proposal",
        "Negotiation",
        "Closed Won",
        "Closed Lost"
    ]

    for i in range(1, 1001):
        account = rng.choice(accounts)

        opportunities.append({
            "opportunity_id": f"OPP{i:05d}",
            "account_id": account["account_id"],
            "opportunity_name": f"Subscription Deal {i}",
            "stage": rng.choice(stages),
            "amount": rng.randint(5000, 250000),
            "close_date": (
                AS_OF_DATE + timedelta(
                    days=rng.randint(-90, 180)
                )
            ).isoformat(),
            "probability": rng.randint(10, 100),
            "last_modified_date": AS_OF_DATE.isoformat()
        })

    return opportunities


def generate_contracts(accounts, rng):
    contracts = []

    for i, account in enumerate(accounts, start=1):
        end_date = AS_OF_DATE + timedelta(
            days=rng.randint(-30, 180)
        )

        start_date = end_date - timedelta(days=365)

        contracts.append({
            "contract_id": f"CON{i:05d}",
            "account_id": account["account_id"],
            "contract_start_date": start_date.isoformat(),
            "contract_end_date": end_date.isoformat(),
            "annual_contract_value": rng.randint(
                10000, 200000
            ),
            "contract_status": (
                "Expired"
                if end_date < AS_OF_DATE
                else "Active"
            ),
            "auto_renewal": rng.choice(
                ["Yes", "No"]
            ),
            "product_usage_pct": rng.randint(10, 100),
            "open_support_tickets": rng.randint(0, 12),
            "last_modified_date": AS_OF_DATE.isoformat()
        })

    return contracts


def generate_renewal_events(contracts, rng):
    events = []

    for i in range(1, 1501):
        contract = rng.choice(contracts)

        events.append({
            "event_id": f"EVT{i:05d}",
            "account_id": contract["account_id"],
            "contract_id": contract["contract_id"],
            "event_type": rng.choice(EVENT_TYPES),
            "event_date": (
                AS_OF_DATE - timedelta(
                    days=rng.randint(0, 180)
                )
            ).isoformat(),
            "sentiment": rng.choice([
                "Positive",
                "Neutral",
                "Negative"
            ]),
            "last_modified_date": AS_OF_DATE.isoformat()
        })

    return events


def main():
    rng = random.Random(SEED)

    print("\n===== SALESFORCE DATA GENERATION =====")
    print("Snapshot date:", AS_OF_DATE)

    accounts = generate_accounts(rng)
    opportunities = generate_opportunities(accounts, rng)
    contracts = generate_contracts(accounts, rng)
    events = generate_renewal_events(contracts, rng)

    write_csv("accounts.csv", accounts)
    write_csv("opportunities.csv", opportunities)
    write_csv("contracts.csv", contracts)
    write_csv("renewal_events.csv", events)

    print("\nSynthetic CRM data generation: PASSED")


if __name__ == "__main__":
    main()
