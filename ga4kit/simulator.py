"""Deterministic offline GA4 nested clickstream generator and loader.

Auto-loads existing GA4 JSON/Parquet files from ``data/raw/`` if present;
otherwise deterministically generates 60,000 nested GA4 events (seed=42)
across 90 daily shards (20201101..20210129) with genuine nested structs/lists
(``event_params``, ``device``, ``geo``, ``traffic_source``, ``ecommerce``,
and ``items``) exhibiting realistic mobile vs desktop checkout drop-off friction.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

DEFAULT_EVENT_COUNT = 60_000
DEFAULT_NUM_DAYS = 90
DEFAULT_SEED = 42
START_DATE = datetime(2020, 11, 1, tzinfo=timezone.utc)

# Explicit Arrow schema matching BigQuery GA4 export nested types
GA4_ARROW_SCHEMA = pa.schema(
    [
        ("event_date", pa.string()),
        ("event_timestamp", pa.int64()),
        ("event_name", pa.string()),
        ("user_pseudo_id", pa.string()),
        (
            "event_params",
            pa.list_(
                pa.struct(
                    [
                        ("key", pa.string()),
                        (
                            "value",
                            pa.struct(
                                [
                                    ("string_value", pa.string()),
                                    ("int_value", pa.int64()),
                                    ("float_value", pa.float64()),
                                    ("double_value", pa.float64()),
                                ]
                            ),
                        ),
                    ]
                )
            ),
        ),
        (
            "device",
            pa.struct(
                [
                    ("category", pa.string()),
                    ("operating_system", pa.string()),
                    ("mobile_brand_name", pa.string()),
                    ("web_info", pa.struct([("browser", pa.string())])),
                ]
            ),
        ),
        (
            "geo",
            pa.struct(
                [
                    ("country", pa.string()),
                    ("region", pa.string()),
                    ("city", pa.string()),
                ]
            ),
        ),
        (
            "traffic_source",
            pa.struct(
                [
                    ("source", pa.string()),
                    ("medium", pa.string()),
                    ("name", pa.string()),
                ]
            ),
        ),
        (
            "ecommerce",
            pa.struct(
                [
                    ("transaction_id", pa.string()),
                    ("purchase_revenue", pa.float64()),
                    ("total_item_quantity", pa.int64()),
                    ("unique_items", pa.int64()),
                ]
            ),
        ),
        (
            "items",
            pa.list_(
                pa.struct(
                    [
                        ("item_id", pa.string()),
                        ("item_name", pa.string()),
                        ("item_brand", pa.string()),
                        ("item_category", pa.string()),
                        ("price", pa.float64()),
                        ("quantity", pa.int64()),
                        ("item_revenue", pa.float64()),
                    ]
                )
            ),
        ),
    ]
)

SKU_CATALOG: list[dict[str, Any]] = [
    {"item_id": "SKU-EL-101", "item_name": "Noise-Canceling Wireless Earbuds", "item_brand": "SoundPeak", "item_category": "Electronics", "price": 129.99},
    {"item_id": "SKU-EL-102", "item_name": "4K USB-C Docking Hub", "item_brand": "VoltGrid", "item_category": "Electronics", "price": 89.50},
    {"item_id": "SKU-EL-103", "item_name": "Mechanical Low-Profile Keyboard", "item_brand": "KeyCraft", "item_category": "Electronics", "price": 149.00},
    {"item_id": "SKU-AP-201", "item_name": "Merino Tech Zip Hoodie", "item_brand": "NorthRidge", "item_category": "Apparel", "price": 94.00},
    {"item_id": "SKU-AP-202", "item_name": "Recycled Fleece Crewneck", "item_brand": "NorthRidge", "item_category": "Apparel", "price": 68.00},
    {"item_id": "SKU-AP-203", "item_name": "All-Weather Commuter Jacket", "item_brand": "TrailCraft", "item_category": "Apparel", "price": 175.00},
    {"item_id": "SKU-AC-301", "item_name": "RFID Minimalist Leather Wallet", "item_brand": "UrbanFold", "item_category": "Accessories", "price": 45.00},
    {"item_id": "SKU-AC-302", "item_name": "16-Inch Padded Laptop Sleeve", "item_brand": "UrbanFold", "item_category": "Accessories", "price": 38.50},
    {"item_id": "SKU-AC-303", "item_name": "Modular Tech Travel Backpack", "item_brand": "TrailCraft", "item_category": "Accessories", "price": 118.00},
    {"item_id": "SKU-HO-401", "item_name": "Ergonomic Aluminum Laptop Stand", "item_brand": "DeskFlow", "item_category": "Home & Office", "price": 59.00},
    {"item_id": "SKU-HO-402", "item_name": "LED Task Light Bar", "item_brand": "DeskFlow", "item_category": "Home & Office", "price": 74.00},
    {"item_id": "SKU-HO-403", "item_name": "Wool Felt Desk Mat", "item_brand": "DeskFlow", "item_category": "Home & Office", "price": 34.00},
    {"item_id": "SKU-DR-501", "item_name": "Vacuum Insulated Tumbler 20oz", "item_brand": "HydroPeak", "item_category": "Drinkware", "price": 32.00},
    {"item_id": "SKU-DR-502", "item_name": "Double-Wall Ceramic Travel Mug", "item_brand": "HydroPeak", "item_category": "Drinkware", "price": 28.00},
    {"item_id": "SKU-DR-503", "item_name": "Stainless Camp Flask 32oz", "item_brand": "HydroPeak", "item_category": "Drinkware", "price": 42.00},
]

CHANNELS = [
    ("google", "organic", "(organic)", 0.34),
    ("google", "cpc", "brand_search_q4", 0.24),
    ("(direct)", "(none)", "(direct)", 0.19),
    ("klaviyo", "email", "winter_promo_drip", 0.13),
    ("youtube.com", "referral", "creator_review_2020", 0.10),
]

GEOS = [
    ("United States", "California", "San Francisco", 0.24),
    ("United States", "New York", "New York", 0.20),
    ("United States", "Texas", "Austin", 0.14),
    ("Canada", "Ontario", "Toronto", 0.12),
    ("United Kingdom", "England", "London", 0.12),
    ("Germany", "Berlin", "Berlin", 0.10),
    ("Australia", "New South Wales", "Sydney", 0.08),
]

DEVICES = [
    ("desktop", "Windows", "PC", "Chrome", 0.44),
    ("desktop", "Macintosh", "Apple", "Safari", 0.08),
    ("mobile", "iOS", "Apple", "Safari", 0.25),
    ("mobile", "Android", "Samsung", "Chrome", 0.17),
    ("tablet", "iPadOS", "Apple", "Safari", 0.06),
]

# Device funnel transition probabilities: mobile intentionally has steep checkout friction
FUNNEL_PROBS = {
    "desktop": {"view": 0.72, "cart": 0.48, "checkout": 0.66, "purchase": 0.64},
    "mobile": {"view": 0.60, "cart": 0.35, "checkout": 0.42, "purchase": 0.27},
    "tablet": {"view": 0.64, "cart": 0.40, "checkout": 0.52, "purchase": 0.45},
}

CHANNEL_MULT = {
    "email": 1.18,
    "cpc": 1.06,
    "organic": 1.00,
    "(none)": 0.94,
    "referral": 0.88,
}


def _make_param(
    key: str,
    *,
    string_value: str | None = None,
    int_value: int | None = None,
    float_value: float | None = None,
    double_value: float | None = None,
) -> dict[str, Any]:
    return {
        "key": key,
        "value": {
            "string_value": string_value,
            "int_value": int_value,
            "float_value": float_value,
            "double_value": double_value,
        },
    }


def _build_event_params(
    ga_session_id: int,
    page_location: str,
    engagement_time_msec: int,
    session_engaged: int,
) -> list[dict[str, Any]]:
    return [
        _make_param("ga_session_id", int_value=ga_session_id),
        _make_param("page_location", string_value=page_location),
        _make_param("engagement_time_msec", int_value=engagement_time_msec),
        _make_param("session_engaged", int_value=session_engaged),
    ]


def _make_item_struct(sku: dict[str, Any], quantity: int, is_purchase: bool) -> dict[str, Any]:
    revenue = round(float(sku["price"]) * int(quantity), 2) if is_purchase else 0.0
    return {
        "item_id": sku["item_id"],
        "item_name": sku["item_name"],
        "item_brand": sku["item_brand"],
        "item_category": sku["item_category"],
        "price": float(sku["price"]),
        "quantity": int(quantity),
        "item_revenue": revenue,
    }


def _slugify(name: str) -> str:
    return name.lower().replace(" ", "-").replace("&", "and")


def _build_session_events(
    rng: np.random.Generator,
    user_idx: int,
    ga_session_id: int,
    day_dt: datetime,
    tx_counter: list[int],
    max_events: int | None = None,
) -> list[dict[str, Any]]:
    """Build one coherent session of GA4 nested event dicts."""
    event_date = day_dt.strftime("%Y%m%d")
    base_ts = int(
        (day_dt + timedelta(seconds=int(rng.integers(0, 82_000)))).timestamp() * 1_000_000
    )

    dev_idx = int(rng.choice(len(DEVICES), p=[d[4] for d in DEVICES]))
    dev_cat, dev_os, dev_brand, dev_browser, _ = DEVICES[dev_idx]

    ch_idx = int(rng.choice(len(CHANNELS), p=[c[3] for c in CHANNELS]))
    tr_source, tr_medium, tr_campaign, _ = CHANNELS[ch_idx]

    geo_idx = int(rng.choice(len(GEOS), p=[g[3] for g in GEOS]))
    geo_country, geo_region, geo_city, _ = GEOS[geo_idx]

    user_pseudo_id = f"user_{user_idx:06d}.{int(rng.integers(100000, 999999))}"
    device_struct = {
        "category": dev_cat,
        "operating_system": dev_os,
        "mobile_brand_name": dev_brand,
        "web_info": {"browser": dev_browser},
    }
    geo_struct = {"country": geo_country, "region": geo_region, "city": geo_city}
    traffic_struct = {"source": tr_source, "medium": tr_medium, "name": tr_campaign}
    empty_ecom = {
        "transaction_id": None,
        "purchase_revenue": None,
        "total_item_quantity": None,
        "unique_items": None,
    }

    probs = FUNNEL_PROBS[dev_cat]
    mult = CHANNEL_MULT[tr_medium]

    # Pick 1 or 2 candidate SKUs for this session
    n_skus = 1 if rng.random() < 0.72 else 2
    sku_indices = rng.choice(len(SKU_CATALOG), size=n_skus, replace=False)
    viewed_skus = [SKU_CATALOG[int(i)] for i in sku_indices]

    # Decide funnel progression
    does_view = rng.random() < min(0.95, probs["view"] * mult)
    does_cart = does_view and (rng.random() < min(0.95, probs["cart"] * mult))
    does_checkout = does_cart and (rng.random() < min(0.95, probs["checkout"] * mult))
    does_purchase = does_checkout and (rng.random() < min(0.95, probs["purchase"] * mult))

    # If capped near target event count (e.g. tail of 60,000), force non-ecommerce short session
    if max_events is not None and max_events < 6:
        does_view = False
        does_cart = False
        does_checkout = False
        does_purchase = False

    engaged = 1 if (does_view or rng.random() < 0.65) else 0
    ts = base_ts
    events: list[dict[str, Any]] = []

    def add_event(
        name: str,
        page: str,
        eng_ms: int,
        items: list[dict[str, Any]] | None = None,
        ecom: dict[str, Any] | None = None,
    ) -> None:
        nonlocal ts
        ts += int(rng.integers(3_000_000, 35_000_000))
        events.append(
            {
                "event_date": event_date,
                "event_timestamp": ts,
                "event_name": name,
                "user_pseudo_id": user_pseudo_id,
                "event_params": _build_event_params(ga_session_id, page, eng_ms, engaged),
                "device": device_struct,
                "geo": geo_struct,
                "traffic_source": traffic_struct,
                "ecommerce": ecom if ecom is not None else empty_ecom,
                "items": items if items is not None else [],
            }
        )

    landing_cat = _slugify(viewed_skus[0]["item_category"])
    landing_url = f"https://shop.ga4demo.io/store/{landing_cat}"

    add_event("session_start", landing_url, int(rng.integers(500, 3000)))
    add_event("page_view", landing_url, int(rng.integers(4000, 22000)))

    if does_view:
        for sku in viewed_skus:
            prod_url = f"https://shop.ga4demo.io/product/{_slugify(sku['item_name'])}"
            add_event(
                "view_item",
                prod_url,
                int(rng.integers(8000, 45000)),
                items=[_make_item_struct(sku, 1, is_purchase=False)],
            )

    cart_items: list[dict[str, Any]] = []
    if does_cart:
        n_cart = 1 if (len(viewed_skus) == 1 or rng.random() < 0.65) else 2
        for sku in viewed_skus[:n_cart]:
            qty = 1 if rng.random() < 0.80 else 2
            cart_items.append(_make_item_struct(sku, qty, is_purchase=False))
            prod_url = f"https://shop.ga4demo.io/product/{_slugify(sku['item_name'])}"
            add_event(
                "add_to_cart",
                prod_url,
                int(rng.integers(5000, 18000)),
                items=[_make_item_struct(sku, qty, is_purchase=False)],
            )

    if does_checkout:
        add_event(
            "begin_checkout",
            "https://shop.ga4demo.io/checkout/shipping",
            int(rng.integers(12000, 48000)) if dev_cat == "desktop" else int(rng.integers(6000, 24000)),
            items=cart_items,
        )

    if does_purchase:
        tx_counter[0] += 1
        purchased_items = [
            {
                **it,
                "item_revenue": round(float(it["price"]) * int(it["quantity"]), 2),
            }
            for it in cart_items
        ]
        total_rev = round(sum(it["item_revenue"] for it in purchased_items), 2)
        total_qty = sum(int(it["quantity"]) for it in purchased_items)
        ecom = {
            "transaction_id": f"TXN-{tx_counter[0]:07d}",
            "purchase_revenue": total_rev,
            "total_item_quantity": total_qty,
            "unique_items": len(purchased_items),
        }
        add_event(
            "purchase",
            "https://shop.ga4demo.io/checkout/confirmation",
            int(rng.integers(8000, 25000)),
            items=purchased_items,
            ecom=ecom,
        )
    elif engaged and rng.random() < 0.50:
        add_event(
            "user_engagement",
            landing_url,
            int(rng.integers(6000, 30000)),
        )

    if max_events is not None and len(events) > max_events:
        return events[:max_events]
    return events


def generate_raw_ga4_shards(
    raw_dir: Path,
    target_events: int = DEFAULT_EVENT_COUNT,
    num_days: int = DEFAULT_NUM_DAYS,
    seed: int = DEFAULT_SEED,
) -> list[Path]:
    """Deterministically generate ``target_events`` across ``num_days`` daily Parquet shards."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)

    # Distribute target_events smoothly across 90 days with subtle weekly/holiday seasonality
    day_weights = np.array(
        [1.0 + 0.15 * np.sin(2 * np.pi * d / 7.0) + (0.20 if 22 <= d <= 35 else 0.0) for d in range(num_days)],
        dtype=float,
    )
    day_weights /= day_weights.sum()
    raw_counts = np.floor(day_weights * target_events).astype(int)
    remainder = target_events - int(raw_counts.sum())
    for idx in range(remainder):
        raw_counts[idx % num_days] += 1

    shard_paths: list[Path] = []
    tx_counter = [0]
    session_seq = 1_000_000
    user_pool_size = max(5_000, target_events // 6)

    for day_idx in range(num_days):
        day_dt = START_DATE + timedelta(days=day_idx)
        day_str = day_dt.strftime("%Y%m%d")
        day_target = int(raw_counts[day_idx])
        day_events: list[dict[str, Any]] = []

        while len(day_events) < day_target:
            remaining = day_target - len(day_events)
            session_seq += 1
            user_idx = int(rng.integers(1, user_pool_size + 1))
            sess_events = _build_session_events(
                rng=rng,
                user_idx=user_idx,
                ga_session_id=session_seq,
                day_dt=day_dt,
                tx_counter=tx_counter,
                max_events=remaining if remaining < 8 else None,
            )
            day_events.extend(sess_events)

        table = pa.Table.from_pylist(day_events, schema=GA4_ARROW_SCHEMA)
        shard_path = raw_dir / f"events_{day_str}.parquet"
        pq.write_table(table, shard_path, compression="snappy")
        shard_paths.append(shard_path)

    return shard_paths


def discover_raw_files(raw_dir: Path) -> tuple[str, list[Path]]:
    """Detect existing Parquet or JSON/JSONL raw GA4 files in ``raw_dir``."""
    parquet_files = sorted(raw_dir.glob("*.parquet"))
    if parquet_files:
        return "parquet", parquet_files
    json_files = sorted(list(raw_dir.glob("*.json")) + list(raw_dir.glob("*.jsonl")))
    if json_files:
        return "json", json_files
    return "none", []


def load_raw_ga4_to_duckdb(
    raw_dir: Path,
    db_path: Path,
    target_events: int = DEFAULT_EVENT_COUNT,
    num_days: int = DEFAULT_NUM_DAYS,
    seed: int = DEFAULT_SEED,
    force_regenerate: bool = False,
) -> dict[str, Any]:
    """Ensure raw GA4 data exists in ``raw_dir`` and load ``raw_ga4.events`` in DuckDB."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    if force_regenerate:
        for old_file in list(raw_dir.glob("*.parquet")) + list(raw_dir.glob("*.json")) + list(raw_dir.glob("*.jsonl")):
            old_file.unlink()

    fmt, files = discover_raw_files(raw_dir)
    source_mode = "auto_loaded_existing"
    if fmt == "none":
        files = generate_raw_ga4_shards(
            raw_dir=raw_dir,
            target_events=target_events,
            num_days=num_days,
            seed=seed,
        )
        fmt = "parquet"
        source_mode = "generated_synthetic_ga4"

    con = duckdb.connect(str(db_path))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw_ga4;")
        file_list_sql = ", ".join("'" + str(p.resolve()).replace("\\", "/") + "'" for p in files)
        if fmt == "parquet":
            con.execute(
                f"""
                CREATE OR REPLACE TABLE raw_ga4.events AS
                SELECT *
                FROM read_parquet([{file_list_sql}], union_by_name=true)
                ORDER BY event_date, event_timestamp;
                """
            )
        else:
            con.execute(
                f"""
                CREATE OR REPLACE TABLE raw_ga4.events AS
                SELECT *
                FROM read_json_auto([{file_list_sql}])
                ORDER BY event_date, event_timestamp;
                """
            )
        row_count = int(con.execute("SELECT COUNT(*) FROM raw_ga4.events").fetchone()[0])
        shard_count = int(con.execute("SELECT COUNT(DISTINCT event_date) FROM raw_ga4.events").fetchone()[0])
    finally:
        con.close()

    total_raw_bytes = sum(p.stat().st_size for p in files)
    return {
        "source_mode": source_mode,
        "format": fmt,
        "file_count": len(files),
        "shard_count": shard_count,
        "raw_event_count": row_count,
        "total_raw_bytes": total_raw_bytes,
    }
