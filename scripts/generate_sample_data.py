
import csv
import random
import os
from datetime import date, timedelta

random.seed(42)

os.makedirs("etrm/source", exist_ok=True)

commodities = [
    {"commodity_id": "C001", "commodity_name": "Electricity"},
    {"commodity_id": "C002", "commodity_name": "Natural Gas"}
]

counterparties = [
    {"counterparty_id": f"CP{i:03}", 
     "counterparty_name": name,
     "country": country}
    for i, (name, country) in enumerate([
        ("Alpha Energy", "India"),
        ("Green Power", "India"),
        ("Global Gas", "Singapore"),
        ("Sun Energy", "India"),
        ("Blue Horizon", "UAE"),
        ("Power Grid Ltd", "India"),
        ("East Gas Corp", "Singapore"),
        ("Solar Trade", "India"),
        ("Ocean Energy", "UAE"),
        ("Prime Utilities", "India")
    ], start=1)
]

# Generate 200 valid transactions first
trades = []

for i in range(1, 201):
    commodity = random.choice(commodities)

    trades.append({
        "trade_id": f"TR{i:03}",
        "trade_date": (
            date(2026, 10, 1) +
            timedelta(days=random.randint(0, 29))
        ).isoformat(),
        "commodity_id": commodity["commodity_id"],
        "counterparty_id": random.choice(
            counterparties
        )["counterparty_id"],
        "trade_type": random.choice(["BUY", "SELL"]),
        "quantity": random.randint(100, 1000),
        "price": random.randint(3, 15),
        "status": random.choice([
            "COMPLETED", "PENDING", "CANCELLED"
        ])
    })

# Introduce data quality issues
trades[10]["quantity"] = -500
trades[20]["price"] = -10
trades[30]["trade_id"] = ""
trades[40]["commodity_id"] = "C999"
trades[50]["counterparty_id"] = "CP999"
trades[60]["trade_type"] = "HOLD"
trades[70]["status"] = "UNKNOWN"
trades[80]["quantity"] = ""
trades[90]["trade_id"] = trades[0]["trade_id"]

# Write CSV files
def write_csv(filename, data):
    with open(filename, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file, fieldnames=data[0].keys()
        )
        writer.writeheader()
        writer.writerows(data)

write_csv("etrm/source/trades.csv", trades)
write_csv("etrm/source/commodities.csv", commodities)
write_csv("etrm/source/counterparties.csv", counterparties)

print("Sample ETRM datasets created successfully!")
