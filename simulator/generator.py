"""High-throughput Avazu + Criteo + Faker + H3geo ad event generator."""

from __future__ import annotations

import random
import time
import uuid
from dataclasses import dataclass
from typing import Any

import h3
from faker import Faker

from config import H3_RESOLUTION


def latlng_to_h3(lat: float, lng: float, res: int = H3_RESOLUTION) -> str:
    if hasattr(h3, "latlng_to_cell"):
        return h3.latlng_to_cell(lat, lng, res)
    return h3.geo_to_h3(lat, lng, res)


def h3_to_latlng(cell: str) -> tuple[float, float]:
    if hasattr(h3, "cell_to_latlng"):
        return h3.cell_to_latlng(cell)
    return h3.h3_to_geo(cell)


METRO_HUBS = [
    ("Mumbai", 19.0760, 72.8777, 0.20),
    ("Bengaluru", 12.9716, 77.5946, 0.20),
    ("Delhi NCR", 28.6139, 77.2090, 0.16),
    ("Hyderabad", 17.3850, 78.4867, 0.12),
    ("Pune", 18.5204, 73.8567, 0.10),
    ("Chennai", 13.0827, 80.2707, 0.08),
    ("Singapore", 1.3521, 103.8198, 0.07),
    ("London", 51.5074, -0.1278, 0.07),
]


@dataclass(frozen=True)
class CampaignSpec:
    campaign_id: str
    campaign_name: str
    advertiser: str
    base_bid_usd: float
    target_category: str


class AdEventGenerator:
    """Generates realistic Avazu + Criteo + H3 ad events at 10,000+ events/sec."""

    def __init__(self, pool_size: int = 4000, seed: int = 2026):
        self.fake = Faker()
        Faker.seed(seed)
        self.rng = random.Random(seed)
        self.campaigns = self._build_campaigns()
        self.geo_pool = self._build_geo_pool(pool_size=600)
        self.profile_pool = self._build_profile_pool(pool_size=pool_size)
        self.fraud_mode = False

    def _build_campaigns(self) -> list[CampaignSpec]:
        names = [
            ("cmp_001", "Diwali Mega Sale", "Flipkart", 0.0042, "ecommerce"),
            ("cmp_002", "Prime Video Originals", "Amazon", 0.0055, "video"),
            ("cmp_003", "UPI Cashback Blitz", "PhonePe", 0.0038, "finance"),
            ("cmp_004", "10-Min Grocery Drop", "Zepto", 0.0048, "ecommerce"),
            ("cmp_005", "Cloud AI Summit", "Google Cloud", 0.0085, "news"),
            ("cmp_006", "Battle Royale Season 9", "Krafton", 0.0032, "gaming"),
            ("cmp_007", "EV Scooter Launch", "Ola Electric", 0.0061, "social"),
            ("cmp_008", "IPL Fantasy League", "Dream11", 0.0049, "gaming"),
            ("cmp_009", "Zero-Fee Trading", "Zerodha", 0.0072, "finance"),
            ("cmp_010", "Summer Sneaker Drop", "Nike", 0.0051, "ecommerce"),
        ]
        return [CampaignSpec(*row) for row in names]

    def _build_geo_pool(self, pool_size: int) -> list[dict[str, Any]]:
        cities = [m[0] for m in METRO_HUBS]
        weights = [m[3] for m in METRO_HUBS]
        coords = {m[0]: (m[1], m[2]) for m in METRO_HUBS}
        pool = []
        for _ in range(pool_size):
            city = self.rng.choices(cities, weights=weights, k=1)[0]
            base_lat, base_lng = coords[city]
            lat = base_lat + self.rng.gauss(0, 0.065)
            lng = base_lng + self.rng.gauss(0, 0.065)
            h3_idx = latlng_to_h3(lat, lng, H3_RESOLUTION)
            c_lat, c_lng = h3_to_latlng(h3_idx)
            pool.append({
                "city": city,
                "lat": round(lat, 5),
                "lng": round(lng, 5),
                "h3_index": h3_idx,
                "h3_lat": round(c_lat, 5),
                "h3_lng": round(c_lng, 5),
            })
        return pool

    def _build_profile_pool(self, pool_size: int) -> list[dict[str, Any]]:
        site_cats = ["news", "social", "gaming", "ecommerce", "video", "finance"]
        app_cats = ["utility", "entertainment", "shopping", "social", "sports"]
        device_models = ["Pixel 9", "iPhone 16", "Galaxy S25", "OnePlus 13", "Redmi Note 14", "Desktop Chrome"]
        pool = []
        for _ in range(pool_size):
            domain = self.fake.domain_name()
            pool.append({
                "publisher_domain": domain,
                "site_id": f"site_{self.rng.randint(100, 999)}",
                "site_category": self.rng.choice(site_cats),
                "app_id": f"app_{self.rng.randint(1000, 1999)}",
                "app_category": self.rng.choice(app_cats),
                "device_ip": self.fake.ipv4_public(),
                "device_model": self.rng.choice(device_models),
                "device_type": self.rng.choices([0, 1, 4, 5], weights=[0.10, 0.72, 0.15, 0.03], k=1)[0],
                "device_conn_type": self.rng.choices([0, 2, 3, 5], weights=[0.45, 0.30, 0.18, 0.07], k=1)[0],
                "C1": self.rng.choice([1001, 1002, 1005, 1007, 1010]),
                "C14": self.rng.randint(15000, 15024),
                "C15": self.rng.choice([300, 320, 728]),
                "C16": self.rng.choice([50, 250, 90]),
                "criteo_c1": f"cc1_{self.rng.randint(0, 19)}",
                "criteo_c2": f"cc2_{self.rng.randint(0, 14)}",
                "criteo_c3": f"cc3_{self.rng.randint(0, 11)}",
            })
        return pool

    def generate_batch(self, batch_size: int) -> list[dict[str, Any]]:
        """Generate a batch of realistic Avazu + Criteo + H3 ad events."""
        now_ms = int(time.time() * 1000)
        hour_of_day = time.localtime().tm_hour
        rng = self.rng
        campaigns = self.campaigns
        geo_pool = self.geo_pool
        profile_pool = self.profile_pool
        n_camp = len(campaigns)
        n_geo = len(geo_pool)
        n_prof = len(profile_pool)
        fraud_mode = self.fraud_mode

        batch: list[dict[str, Any]] = []
        for _ in range(batch_size):
            camp = campaigns[rng.randrange(n_camp)]
            geo = geo_pool[rng.randrange(n_geo)]
            prof = profile_pool[rng.randrange(n_prof)]

            banner_pos = rng.choices([0, 1, 2, 3], weights=[0.55, 0.30, 0.10, 0.05], k=1)[0]
            i1 = rng.randint(0, 12)
            i2 = rng.randint(0, 40)
            i3 = rng.randint(1, 35)
            i5 = rng.randint(100, 3000)
            i10 = 1 if rng.random() < 0.35 else 0

            # Ground-truth click probability
            ctr_prob = 0.095
            if banner_pos == 1:
                ctr_prob += 0.055
            if prof["site_category"] == camp.target_category:
                ctr_prob += 0.06
            if i3 > 20:
                ctr_prob += 0.03
            if fraud_mode:
                ctr_prob = min(0.72, ctr_prob * 4.2)

            is_click = 1 if rng.random() < ctr_prob else 0
            is_conversion = 1 if (is_click and not fraud_mode and rng.random() < 0.14) else 0
            event_type = "conversion" if is_conversion else ("click" if is_click else "impression")

            bid = round(camp.base_bid_usd * rng.uniform(0.75, 1.45), 5)
            cost = round(bid * (1.0 if is_click else 0.18), 5)

            ev = {
                "event_id": uuid.uuid4().hex,
                "event_type": event_type,
                "event_ts": now_ms,
                "hour_of_day": hour_of_day,
                "campaign_id": camp.campaign_id,
                "campaign_name": camp.campaign_name,
                "advertiser": camp.advertiser,
                "publisher_domain": prof["publisher_domain"],
                "site_id": prof["site_id"],
                "site_category": prof["site_category"],
                "app_id": prof["app_id"],
                "app_category": prof["app_category"],
                "banner_pos": banner_pos,
                "device_type": prof["device_type"],
                "device_conn_type": prof["device_conn_type"],
                "device_ip": "198.51.100.42" if fraud_mode and is_click else prof["device_ip"],
                "device_model": prof["device_model"],
                "C1": prof["C1"],
                "C14": prof["C14"],
                "C15": prof["C15"],
                "C16": prof["C16"],
                "criteo_c1": prof["criteo_c1"],
                "criteo_c2": prof["criteo_c2"],
                "criteo_c3": prof["criteo_c3"],
                "I1": i1,
                "I2": i2,
                "I3": i3,
                "I4": rng.randint(0, 8),
                "I5": i5,
                "I6": rng.randint(5, 80),
                "I7": rng.randint(0, 15),
                "I8": rng.randint(0, 20),
                "I9": rng.randint(10, 120),
                "I10": i10,
                "I11": rng.randint(0, 6),
                "I12": rng.randint(0, 3),
                "I13": rng.randint(0, 12),
                "city": geo["city"],
                "lat": geo["lat"],
                "lng": geo["lng"],
                "h3_index": geo["h3_index"],
                "h3_lat": geo["h3_lat"],
                "h3_lng": geo["h3_lng"],
                "bid_usd": bid,
                "cost_usd": cost,
                "is_click": is_click,
                "is_conversion": is_conversion,
                "fraud_flag": 1 if (fraud_mode and is_click) else 0,
            }
            batch.append(ev)
        return batch
