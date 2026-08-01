"""Create a realistic broker submission with deliberately bad rows for demo/testing."""
from pathlib import Path
import random
from datetime import date, timedelta
from faker import Faker
import pandas as pd

fake = Faker()
random.seed(7)
rows = []
for i in range(500):
    dob = fake.date_of_birth(minimum_age=18, maximum_age=80)
    rows.append({"policy_number":f"POL-{date.today():%Y%m}-" + f"{i:05d}", "first_name":fake.first_name(), "last_name":fake.last_name(), "email":fake.email(), "date_of_birth":dob, "address":fake.address().replace("\n", ", "), "policy_type":random.choice(["health", "life", "motor", "home"]), "premium":round(random.uniform(500, 12000), 2), "coverage_amount":random.choice([100000,250000,500000,1000000]), "policy_start_date":date.today()+timedelta(days=random.randint(1,30))})
rows[3]["email"] = ""; rows[9]["premium"] = -100; rows[14]["address"] = ""; rows[20]["date_of_birth"] = date.today() - timedelta(days=365*16); rows.append(rows[0].copy())
out = Path(__file__).resolve().parents[1] / "data" / "incoming" / f"broker_submission_{date.today():%Y%m%d}.csv"
pd.DataFrame(rows).to_csv(out, index=False)
print(f"Created {out} with {len(rows)} rows")
