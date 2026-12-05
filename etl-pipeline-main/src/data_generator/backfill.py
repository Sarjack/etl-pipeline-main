"""Historical data backfill with planted, documented patterns.

Generates a shop history ("the shop launched N days ago") quickly and
deterministically from a seed. The patterns below are planted on purpose so
that later analytics and ML work has real signal to find, and the manifest
records exactly what was planted so results can be checked against it.

Planted patterns
- Growth: daily signups grow ~75% over the period; purchases scale with the
  customer base.
- Weekly / daily rhythm: weekends bring more signups (x1.25) and purchases
  (x1.5); activity peaks in the evening.
- Channel quality: Instagram brings the most signups but few Prime members,
  Email brings few signups but many Prime members.
- Promotion: one week where Samsung is 15% cheaper and sells ~4x more.
- Tracking outage: two days where Facebook signups are recorded with no
  source ("Not Available"), which the pipeline counts as Organic.
- Refund abuse: ~2.5% of users refund most purchases, quickly, sometimes
  claim more than they paid and sometimes file duplicate tickets.
- Ticket noise: some tickets are late (> 48h) or reference a mistyped
  transaction ID, so the refund pipeline has things to reject.
"""
import json
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional

import pandas as pd

from src.config.settings import BACKFILL_MANIFEST

SOURCE_SHARE = {
    "Instagram": 0.30, "Facebook": 0.25, "Organic": 0.20,
    "Email": 0.13, "LinkedIn": 0.08, "Not Available": 0.04,
}
PRIME_RATE = {
    "Email": 0.55, "LinkedIn": 0.40, "Organic": 0.30,
    "Not Available": 0.25, "Facebook": 0.18, "Instagram": 0.08,
}
CATEGORY_SHARE = {"Air Conditioner": 0.35, "Refrigrator": 0.35, "Microwave": 0.30}

# Relative activity per hour of day (0-23): quiet nights, evening peak
HOUR_WEIGHTS = [
    0.2, 0.15, 0.1, 0.1, 0.1, 0.2, 0.4, 0.6, 0.8, 0.9, 1.0, 1.1,
    1.2, 1.1, 1.0, 1.0, 1.1, 1.3, 1.6, 1.8, 1.8, 1.5, 1.0, 0.5,
]

SIGNUPS_PER_DAY_START = 40
SIGNUPS_PER_DAY_END = 70
WEEKEND_SIGNUP_MULTIPLIER = 1.25
PURCHASES_PER_CUSTOMER_PER_DAY = 0.03
WEEKEND_PURCHASE_MULTIPLIER = 1.5
PRIME_PURCHASE_WEIGHT = 2.5   # Prime members buy 2.5x as often
ABUSER_PURCHASE_WEIGHT = 2.0

PROMO_BRAND = "Samsung"
PROMO_DAYS_AGO = (35, 29)     # promotion runs from 35 to 29 days before the end
PROMO_DISCOUNT = 0.15
PROMO_DEMAND_MULTIPLIER = 4.0

OUTAGE_SOURCE = "Facebook"
OUTAGE_DAYS_AGO = (19, 18)    # tracking broken 19 and 18 days before the end

ABUSER_SHARE = 0.025
ABUSER_REFUND_RATE = 0.60
ABUSER_REFUND_DELAY_HOURS = (1 / 6, 6)
ABUSER_INFLATE_RATE = 0.35
ABUSER_INFLATE_RANGE = (1.10, 1.25)
ABUSER_DUPLICATE_RATE = 0.25
NORMAL_REFUND_RATE = 0.04
NORMAL_REFUND_DELAY_HOURS = (1, 44)
LATE_TICKET_SHARE = 0.08
LATE_REFUND_DELAY_HOURS = (50, 120)
MISTYPED_ID_RATE = 0.03


@dataclass
class Backfill:
    users: List[tuple] = field(default_factory=list)          # users table rows
    transactions: List[tuple] = field(default_factory=list)   # transaction table rows
    tickets: List[tuple] = field(default_factory=list)        # refund_detail table rows
    manifest: Dict = field(default_factory=dict)


def _uuid(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def _name(rng: random.Random) -> str:
    letters = "abcdefghijklmnopqrstuvwxyz"
    return rng.choice(letters.upper()) + "".join(rng.choices(letters, k=4))


def _time_in_day(rng: random.Random, day_start: datetime) -> datetime:
    hour = rng.choices(range(24), weights=HOUR_WEIGHTS)[0]
    return day_start + timedelta(hours=hour, minutes=rng.randrange(60), seconds=rng.randrange(60))


def _count(rng: random.Random, expected: float) -> int:
    """Noisy count around `expected` (roughly Poisson-sized noise)."""
    return max(0, round(rng.gauss(expected, expected ** 0.5)))


def _mistype(transaction_id: str, rng: random.Random) -> str:
    """Corrupt a transaction ID the way a person might mistype it."""
    if "0" in transaction_id:
        return transaction_id.replace("0", "o")
    i = rng.randrange(3, len(transaction_id))
    return transaction_id[:i] + "x" + transaction_id[i + 1:]


def _in_days_ago(day_start: datetime, end: datetime, days_ago: tuple) -> bool:
    first = (end - timedelta(days=days_ago[0])).replace(hour=0, minute=0, second=0)
    last = (end - timedelta(days=days_ago[1])).replace(hour=0, minute=0, second=0)
    return first <= day_start <= last


def build_backfill(
    products: pd.DataFrame,
    days: int = 90,
    seed: int = 42,
    end: Optional[datetime] = None,
) -> Backfill:
    """Generate `days` of shop history ending at `end` (default: now)."""
    rng = random.Random(seed)
    end = (end or datetime.now()).replace(second=0, microsecond=0)
    start = (end - timedelta(days=days)).replace(hour=0, minute=0)

    catalogue = products.sort_values("product_id").to_dict("records")
    for p in catalogue:
        p["brand"] = str(p["product_name"]).split()[0]
    per_category = pd.Series([p["product_category"] for p in catalogue]).value_counts().to_dict()
    normal_weights = [CATEGORY_SHARE.get(p["product_category"], 0.1) / per_category[p["product_category"]]
                      for p in catalogue]
    promo_weights = [w * (PROMO_DEMAND_MULTIPLIER if p["brand"] == PROMO_BRAND else 1)
                     for w, p in zip(normal_weights, catalogue)]

    out = Backfill()
    customers: List[dict] = []    # in signup order
    abusers: List[str] = []
    promo_dates, outage_dates = [], []

    day = 0
    while True:
        day_start = start + timedelta(days=day)
        if day_start >= end:
            break
        progress = day / max(days, 1)
        weekend = day_start.weekday() >= 5
        promo = _in_days_ago(day_start, end, PROMO_DAYS_AGO)
        outage = _in_days_ago(day_start, end, OUTAGE_DAYS_AGO)
        if promo:
            promo_dates.append(day_start.date().isoformat())
        if outage:
            outage_dates.append(day_start.date().isoformat())

        # --- signups
        expected = SIGNUPS_PER_DAY_START + (SIGNUPS_PER_DAY_END - SIGNUPS_PER_DAY_START) * progress
        expected *= WEEKEND_SIGNUP_MULTIPLIER if weekend else 1
        new_users = []
        for _ in range(_count(rng, expected)):
            signup_time = _time_in_day(rng, day_start)
            if signup_time >= end:
                continue
            true_source = rng.choices(list(SOURCE_SHARE), weights=list(SOURCE_SHARE.values()))[0]
            recorded_source = "Not Available" if outage and true_source == OUTAGE_SOURCE else true_source
            user = {
                "id": _uuid(rng),
                "name": _name(rng),
                "signup_time": signup_time,
                "is_prime": int(rng.random() < PRIME_RATE[true_source]),
                "abuser": rng.random() < ABUSER_SHARE,
                "source": recorded_source,
            }
            email = f"{user['name'].lower()}{rng.randrange(10, 99999)}@example.com"
            new_users.append(user)
            out.users.append((user["id"], email, user["name"], recorded_source,
                              user["is_prime"], signup_time))
            if user["abuser"]:
                abusers.append(user["id"])
        new_users.sort(key=lambda u: u["signup_time"])

        # --- purchases, by customers who signed up before the purchase
        day_customers = customers + new_users
        expected = PURCHASES_PER_CUSTOMER_PER_DAY * len(customers) + 3
        expected *= WEEKEND_PURCHASE_MULTIPLIER if weekend else 1
        times = sorted(_time_in_day(rng, day_start) for _ in range(_count(rng, expected)))
        eligible = len(customers)
        for txn_time in times:
            if txn_time >= end:
                break
            while eligible < len(day_customers) and day_customers[eligible]["signup_time"] < txn_time:
                eligible += 1
            if eligible == 0:
                continue
            buyer = _pick_buyer(rng, day_customers, eligible)
            product = rng.choices(catalogue, weights=promo_weights if promo else normal_weights)[0]
            price = int(product["product_price"])
            if promo and product["brand"] == PROMO_BRAND:
                price = round(price * (1 - PROMO_DISCOUNT))
            txn_id = "TI-" + _uuid(rng)
            out.transactions.append((txn_id, buyer["id"], product["product_id"], txn_time, price))
            _maybe_refund(rng, out, buyer, txn_id, txn_time, price, end)

        customers = day_customers
        day += 1

    out.users.sort(key=lambda r: r[5])
    out.tickets.sort(key=lambda r: r[4])
    out.manifest = _manifest(seed, days, start, end, out, abusers, promo_dates, outage_dates)
    return out


def _pick_buyer(rng: random.Random, customers: List[dict], eligible: int) -> dict:
    """Pick a customer, favouring Prime members and refund abusers."""
    top = max(PRIME_PURCHASE_WEIGHT, ABUSER_PURCHASE_WEIGHT)
    while True:
        candidate = customers[rng.randrange(eligible)]
        weight = 1.0
        if candidate["is_prime"]:
            weight = PRIME_PURCHASE_WEIGHT
        if candidate["abuser"]:
            weight = max(weight, ABUSER_PURCHASE_WEIGHT)
        if rng.random() < weight / top:
            return candidate


def _maybe_refund(rng, out: Backfill, buyer: dict, txn_id: str, txn_time: datetime, price: int, end: datetime):
    if buyer["abuser"]:
        if rng.random() >= ABUSER_REFUND_RATE:
            return
        delay_hours = rng.uniform(*ABUSER_REFUND_DELAY_HOURS)
        amount = price
        if rng.random() < ABUSER_INFLATE_RATE:
            amount = round(price * rng.uniform(*ABUSER_INFLATE_RANGE))
    else:
        if rng.random() >= NORMAL_REFUND_RATE:
            return
        late = rng.random() < LATE_TICKET_SHARE
        delay_hours = rng.uniform(*(LATE_REFUND_DELAY_HOURS if late else NORMAL_REFUND_DELAY_HOURS))
        amount = price

    ticket_time = (txn_time + timedelta(hours=delay_hours)).replace(microsecond=0)
    if ticket_time >= end:
        return
    referenced_id = _mistype(txn_id, rng) if rng.random() < MISTYPED_ID_RATE else txn_id
    out.tickets.append(("TICKET-" + _uuid(rng), buyer["name"], referenced_id, amount, ticket_time))

    if buyer["abuser"] and rng.random() < ABUSER_DUPLICATE_RATE:
        duplicate_time = ticket_time + timedelta(minutes=rng.uniform(5, 60))
        if duplicate_time < end:
            out.tickets.append(("TICKET-" + _uuid(rng), buyer["name"], referenced_id, amount,
                                duplicate_time.replace(microsecond=0)))


def _manifest(seed, days, start, end, out: Backfill, abusers, promo_dates, outage_dates) -> Dict:
    return {
        "seed": seed,
        "days": days,
        "start": start.isoformat(sep=" "),
        "end": end.isoformat(sep=" "),
        "counts": {
            "users": len(out.users),
            "transactions": len(out.transactions),
            "refund_tickets": len(out.tickets),
            "refund_abusers": len(abusers),
        },
        "patterns": {
            "signups_per_day": [SIGNUPS_PER_DAY_START, SIGNUPS_PER_DAY_END],
            "weekend_multiplier": {"signups": WEEKEND_SIGNUP_MULTIPLIER, "purchases": WEEKEND_PURCHASE_MULTIPLIER},
            "hour_weights": HOUR_WEIGHTS,
            "source_share": SOURCE_SHARE,
            "prime_rate_by_source": PRIME_RATE,
            "promotion": {
                "brand": PROMO_BRAND, "dates": promo_dates,
                "discount": PROMO_DISCOUNT, "demand_multiplier": PROMO_DEMAND_MULTIPLIER,
            },
            "tracking_outage": {
                "source": OUTAGE_SOURCE, "dates": outage_dates,
                "effect": "signups recorded as 'Not Available' (counted as Organic)",
            },
            "refund_abuse": {
                "abuser_share": ABUSER_SHARE,
                "abuser_refund_rate": ABUSER_REFUND_RATE,
                "normal_refund_rate": NORMAL_REFUND_RATE,
                "abuser_refund_delay_hours": ABUSER_REFUND_DELAY_HOURS,
                "normal_refund_delay_hours": NORMAL_REFUND_DELAY_HOURS,
                "abuser_inflated_amount_rate": ABUSER_INFLATE_RATE,
                "abuser_duplicate_ticket_rate": ABUSER_DUPLICATE_RATE,
            },
            "ticket_noise": {"late_ticket_share": LATE_TICKET_SHARE, "mistyped_id_rate": MISTYPED_ID_RATE},
        },
        "refund_abuser_user_ids": abusers,
    }


def write_backfill(db, data: Backfill, chunk_size: int = 1000) -> Dict[str, int]:
    """Insert the generated rows. Source tables must be empty."""
    counts = db.execute_query(
        """
        SELECT (SELECT COUNT(*) FROM users) AS users,
               (SELECT COUNT(*) FROM `transaction`) AS transactions,
               (SELECT COUNT(*) FROM refund_detail) AS tickets
        """,
        fetch=True,
        fetch_all=False,
    )
    if any(counts.values()):
        raise RuntimeError(
            f"Source tables are not empty ({counts}). Run 'python main.py reset --yes' first, "
            "or use 'python main.py demo-reset --yes'."
        )

    statements = [
        ("INSERT INTO users (user_id, user_email, user_name, source, is_prime, signup_time) "
         "VALUES (%s, %s, %s, %s, %s, %s)", data.users),
        ("INSERT INTO `transaction` (transaction_id, user_id, product_id, transaction_time, price) "
         "VALUES (%s, %s, %s, %s, %s)", data.transactions),
        ("INSERT INTO refund_detail (ticket_id, user_name, transaction_id, transaction_amount, ticket_raise_time) "
         "VALUES (%s, %s, %s, %s, %s)", data.tickets),
    ]
    for query, rows in statements:
        for i in range(0, len(rows), chunk_size):
            db.execute_many(query, rows[i:i + chunk_size])
    return dict(data.manifest["counts"])


def save_manifest(data: Backfill, path: str = BACKFILL_MANIFEST) -> Path:
    """Write the manifest describing what was generated and planted."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(data.manifest, indent=2), encoding="utf-8")
    return target
