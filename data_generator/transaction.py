# Databricks notebook source
# !pip install pydantic Faker pycountry

# COMMAND ----------

# %restart_python

# COMMAND ----------


from __future__ import annotations
from pydantic import BaseModel, Field, field_validator
from typing import Optional, Iterable, Dict, Tuple
from datetime import datetime, timedelta, timezone
import hashlib, os, random, json, uuid, time
from pathlib import Path
from faker import Faker
import pycountry

# COMMAND ----------

LANDING_DIR = "/Volumes/workspace/credit_card_transactions/00_landing"
BATCH_SIZE  = 1

# COMMAND ----------

fake = Faker()
SALT = os.environ.get("EMAIL_SALT", "local-dev-salt")


VALID_MCC = {"5411","5812","5999","5732","4111","4829","6011","5541"}

ISO_CURRENCIES = {c.alpha_3 for c in pycountry.currencies}
ISO_COUNTRIES  = {c.alpha_2 for c in pycountry.countries}

class Transaction(BaseModel):
    transaction_id: str
    event_time: datetime                       # tz-aware, will be normalized to UTC
    customer_id: str
    card_id: str
    merchant_id: str

    amount: float = Field(ge=0.01, le=200000)
    currency: str                              # ISO-4217 alpha-3 (USD, EUR, ...)
    mcc: str
    merchant_country: str                      # ISO-3166 alpha-2 (US, GB, ...)

    channel: str = "ECOM"
    device_id: Optional[str] = None
    ip: Optional[str] = None
    email_hash: Optional[str] = None

    geo_lat: Optional[float] = Field(None, ge=-90, le=90)
    geo_lon: Optional[float] = Field(None, ge=-180, le=180)

    @field_validator("event_time")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("event_time must be timezone-aware")
        return v.astimezone(timezone.utc)

    @field_validator("currency")
    @classmethod
    def valid_currency(cls, v: str) -> str:
        v = v.upper()
        if v not in ISO_CURRENCIES:
            raise ValueError("currency must be ISO-4217 alpha-3")
        return v

    @field_validator("merchant_country")
    @classmethod
    def valid_country(cls, v: str) -> str:
        v = v.upper()
        if v not in ISO_COUNTRIES:
            raise ValueError("merchant_country must be ISO-3166 alpha-2")
        return v

    @field_validator("mcc")
    @classmethod
    def valid_mcc(cls, v: str) -> str:
        if v not in VALID_MCC:
            raise ValueError(f"mcc must be one of {sorted(VALID_MCC)}")
        return v

# ---------- helpers ----------
def hash_email(email: str, salt: str = SALT) -> str:
    h = hashlib.sha256()
    h.update((salt + "|" + email.lower().strip()).encode("utf-8"))
    return "sha256:" + h.hexdigest()

def sample_amount(mcc: str) -> float:
    # MCC-aware distribution + rare spikes
    mu_sigma = {
        "5411": (45, 25),     # grocery
        "5812": (28, 18),     # restaurants
        "5541": (60, 30),     # gas
        "5732": (220, 140),   # electronics
        "5999": (85, 60),     # misc retail
        "4111": (18, 8),      # transit
        "4829": (70, 40),     # money transfer / telecomm
        "6011": (200, 150),   # ATM cash equiv (rare online)
    }
    mu, sig = mu_sigma.get(mcc, (70, 50))
    val = max(1.0, random.gauss(mu, sig))
    if random.random() < 0.02:
        val *= random.uniform(3, 8)  # outlier spike
    return round(val, 2)

def geo_for_country(country: str) -> Tuple[Optional[float], Optional[float]]:
    # Very rough bounding boxes for demo purposes
    boxes = {
        "US": (25.0, 49.0, -124.0, -66.0),
        "GB": (50.0, 58.0,  -8.6,   1.8),
        "IN": (8.0,  37.0,  68.0,  97.0),
        "DE": (47.0, 55.0,  6.0,   15.0),
        "CA": (43.0, 70.0, -141.0, -53.0),
    }
    if country in boxes:
        lat_lo, lat_hi, lon_lo, lon_hi = boxes[country]
        return (round(random.uniform(lat_lo, lat_hi), 6),
                round(random.uniform(lon_lo, lon_hi), 6))
    return None, None

def gen_transaction(
    customer_id: str,
    card_id: str,
    *,
    merchant_id: Optional[str] = None,
    country_hint: str = "US",
    currency_hint: str = "USD",
    device_id: Optional[str] = None,
    email: Optional[str] = None,
    event_time: Optional[datetime] = None,
) -> Dict:
    mcc = random.choice(tuple(VALID_MCC))
    merchant_country = country_hint.upper()
    currency = currency_hint.upper()
    lat, lon = geo_for_country(merchant_country)

    tx = Transaction(
        transaction_id = str(uuid.uuid4()),
        event_time     = (event_time or datetime.now(timezone.utc)).astimezone(timezone.utc),
        customer_id    = customer_id,
        card_id        = card_id,
        merchant_id    = merchant_id or f"m_{fake.bothify('####')}",
        amount         = sample_amount(mcc),
        currency       = currency,
        mcc            = mcc,
        merchant_country = merchant_country,
        channel        = "ECOM",
        device_id      = device_id or ( "dev_"+fake.hexify('^^^^^^^^') if random.random()<0.85 else None ),
        ip             = fake.ipv4_public() if random.random()<0.7 else None,
        email_hash     = hash_email(email) if email and random.random()<0.9 else None,
        geo_lat        = lat,
        geo_lon        = lon,
    )
    return tx.model_dump(mode="json")

# ---------- profiles & realistic sequences ----------
def make_profiles(n_customers: int = 50) -> Dict[str, Dict]:
    """Create stable customer/card/email profiles so behavior clusters per customer."""
    profiles: Dict[str, Dict] = {}
    for _ in range(n_customers):
        cid = f"cust_{fake.bothify('####')}"
        email = fake.unique.email()
        country = random.choice(["US","US","US","GB","DE","IN"])   # bias to US
        currency = "USD" if country in {"US"} else random.choice(["EUR","GBP","INR","CAD","USD"])
        profiles[cid] = {
            "customer_id": cid,
            "card_id": f"card_{fake.bothify('########')}",
            "email": email,
            "home_country": country,
            "currency": currency,
            "home_device": "dev_"+fake.hexify('^^^^^^^^')
        }
    return profiles

def gen_sequence_for_customer(
    profile: Dict,
    start_time: datetime,
    days: int = 30,
    daily_txn_mu: float = 1.2,
    outlier_prob: float = 0.02,
) -> Iterable[Dict]:
    """Generate a month of transactions with occasional outliers/geo hops."""
    dt = start_time.astimezone(timezone.utc)
    for day in range(days):
        # Poisson-like: random daily count
        count = max(0, int(random.gauss(daily_txn_mu, 0.8)))
        for _ in range(count):
            # jitter within the day
            t = dt + timedelta(
                hours=random.randint(7, 22),
                minutes=random.randint(0,59),
                seconds=random.randint(0,59)
            )
            country = profile["home_country"]
            # rare travel / geo hop
            if random.random() < 0.01:
                country = random.choice(["GB","DE","IN","CA","US"])
            tx = gen_transaction(
                profile["customer_id"],
                profile["card_id"],
                country_hint=country,
                currency_hint=profile["currency"],
                device_id=profile["home_device"],
                email=profile["email"],
                event_time=t,
            )
            # occasional deliberate outlier (big electronics, new device)
            if random.random() < outlier_prob:
                tx["mcc"] = "5732"
                tx["amount"] = round(tx["amount"] * random.uniform(3, 6), 2)
                if random.random() < 0.5:
                    tx["device_id"] = "dev_"+fake.hexify('^^^^^^^^')  # first-seen device
            yield tx
        dt += timedelta(days=1)

# ---------- writers ----------
def write_ndjson(path: str, records: Iterable[Dict], batch_size: int = BATCH_SIZE) -> None:
    """Rotate files every batch_size records: landing/auth/part-<ts>-<i>.json"""
    outdir = Path(path)
    outdir.mkdir(parents=True, exist_ok=True)
    buf, file_idx = [], 0
    for rec in records:
        buf.append(json.dumps(rec, separators=(",", ":"), ensure_ascii=False))
        if len(buf) >= batch_size:
            ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            fname = outdir / f"part-{ts}-{file_idx:05d}.json"
            fname.write_text("\n".join(buf) + "\n", encoding="utf-8")
            buf.clear()
            file_idx += 1
    if buf:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        fname = outdir / f"part-{ts}-{file_idx:05d}.json"
        fname.write_text("\n".join(buf) + "\n", encoding="utf-8")

# ---------- quick starts ----------
def backfill_30_days(n_customers: int = 50, days: int = 30) -> None:
    profiles = make_profiles(n_customers)
    start = datetime.now(timezone.utc) - timedelta(days=days)
    def stream():
        for p in profiles.values():
            yield from gen_sequence_for_customer(p, start, days=days)
    write_ndjson(LANDING_DIR, stream())

def live_tail(rate_per_sec: float = 20.0) -> None:
    """Emit near-real-time transactions into landing with simple rotation."""
    profiles = list(make_profiles(80).values())
    while True:
        batch = []
        now = datetime.now(timezone.utc)
        for _ in range(int(rate_per_sec)):
            p = random.choice(profiles)
            batch.append(gen_transaction(
                p["customer_id"], p["card_id"],
                country_hint=p["home_country"], currency_hint=p["currency"],
                device_id=p["home_device"], email=p["email"], event_time=now
            ))
        write_ndjson(LANDING_DIR, batch, batch_size=BATCH_SIZE)
        time.sleep(1)


if __name__ == "__main__":

    backfill_30_days(n_customers=60, days=30)


# COMMAND ----------

