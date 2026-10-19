import csv
import json
import os
import random

CITIES = {
    "Mumbai": (19.07, 72.87), "Delhi": (28.61, 77.21), "Bengaluru": (12.97, 77.59),
    "Chennai": (13.08, 80.27), "Coimbatore": (11.02, 76.96), "Hyderabad": (17.38, 78.48),
    "Kolkata": (22.57, 88.36), "Pune": (18.52, 73.86),
}
BANKS = ["HDFC", "ICICI", "SBI", "AXIS"]
CATEGORIES = ["food", "grocery", "travel", "electronics", "utilities", "fashion", "fuel"]


def main():
    random.seed(42)
    os.makedirs("data/master", exist_ok=True)

    with open("data/master/customers.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["customer_id", "home_city", "avg_amount", "primary_bank", "salary_day"])
        for i in range(1, 1001):
            w.writerow([f"C{i:04d}", random.choice(list(CITIES)),
                        round(random.uniform(300, 3000), 2),
                        random.choice(BANKS), random.choice([1, 5, 28, 30])])

    with open("data/master/merchants.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["merchant_id", "category", "city"])
        for i in range(1, 101):
            w.writerow([f"M{i:03d}", random.choice(CATEGORIES), random.choice(list(CITIES))])

    banks = [{"bank": b, "base_fail_rate": r} for b, r in zip(BANKS, [0.03, 0.03, 0.05, 0.04])]
    with open("data/master/banks.json", "w") as f:
        json.dump(banks, f, indent=2)

    print("Master data written to data/master/")


if __name__ == "__main__":
    main()