"""Real-data BigQuery GA4 JSONL export adapter and schema normalizer.

Parses nested GA4 BigQuery export JSONL records (``event_params`` repeated
``{key, value}`` structs, ``items`` arrays, ``device``, ``geo``, ``traffic_source``,
and ``ecommerce``) into the normalized ``GA4_ARROW_SCHEMA`` contract and loads
them into DuckDB ``raw_ga4.events`` (or daily Parquet shards).
"""

from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, Field

from ga4kit.simulator import GA4_ARROW_SCHEMA


class GA4IngestStats(BaseModel):
    """Summary returned after ingesting BigQuery-schema JSONL files."""

    source_mode: str = "bigquery_jsonl"
    format: str = "jsonl"
    file_count: int = Field(ge=1)
    shard_count: int = Field(ge=1)
    raw_event_count: int = Field(ge=1)
    total_raw_bytes: int = Field(ge=0)
    skipped_rows: int = Field(default=0, ge=0)


def _to_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    if isinstance(val, bool):
        return int(val)
    return int(val)


def _to_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    return float(val)


def _to_str(val: Any) -> str | None:
    if val is None:
        return None
    return str(val)


def normalize_event_params(raw_params: Any) -> list[dict[str, Any]]:
    """Normalize repeated BigQuery GA4 ``event_params`` records."""
    if not raw_params:
        return []
    normalized: list[dict[str, Any]] = []
    for item in raw_params:
        if not isinstance(item, dict):
            continue
        key = _to_str(item.get("key"))
        if not key:
            continue
        raw_val = item.get("value") or {}
        if not isinstance(raw_val, dict):
            raw_val = {"string_value": str(raw_val)}
        normalized.append(
            {
                "key": key,
                "value": {
                    "string_value": _to_str(raw_val.get("string_value")),
                    "int_value": _to_int(raw_val.get("int_value")),
                    "float_value": _to_float(raw_val.get("float_value")),
                    "double_value": _to_float(raw_val.get("double_value")),
                },
            }
        )
    return normalized


def normalize_device(raw_device: Any) -> dict[str, Any]:
    """Normalize nested GA4 ``device`` struct including ``web_info.browser``."""
    d = raw_device if isinstance(raw_device, dict) else {}
    web_info = d.get("web_info") if isinstance(d.get("web_info"), dict) else {}
    category = (_to_str(d.get("category")) or "desktop").lower()
    return {
        "category": category,
        "operating_system": _to_str(d.get("operating_system")) or "Unknown",
        "mobile_brand_name": _to_str(d.get("mobile_brand_name")) or "Unknown",
        "web_info": {
            "browser": _to_str(web_info.get("browser")) or "Unknown",
        },
    }


def normalize_geo(raw_geo: Any) -> dict[str, Any]:
    """Normalize nested GA4 ``geo`` struct."""
    g = raw_geo if isinstance(raw_geo, dict) else {}
    return {
        "country": _to_str(g.get("country")) or "Unknown",
        "region": _to_str(g.get("region")) or "Unknown",
        "city": _to_str(g.get("city")) or "Unknown",
    }


def normalize_traffic_source(raw_ts: Any) -> dict[str, Any]:
    """Normalize nested GA4 ``traffic_source`` struct."""
    ts = raw_ts if isinstance(raw_ts, dict) else {}
    return {
        "source": _to_str(ts.get("source")) or "(direct)",
        "medium": _to_str(ts.get("medium")) or "(none)",
        "name": _to_str(ts.get("name")) or "(direct)",
    }


def normalize_items(raw_items: Any, event_name: str) -> list[dict[str, Any]]:
    """Normalize nested GA4 ``items`` array entries."""
    if not raw_items:
        return []
    is_purchase = event_name == "purchase"
    out: list[dict[str, Any]] = []
    for it in raw_items:
        if not isinstance(it, dict):
            continue
        item_id = _to_str(it.get("item_id"))
        if not item_id:
            continue
        price = float(_to_float(it.get("price")) or 0.0)
        qty = int(_to_int(it.get("quantity")) or 1)
        raw_rev = _to_float(it.get("item_revenue"))
        if raw_rev is None:
            raw_rev = round(price * qty, 2) if is_purchase else 0.0
        out.append(
            {
                "item_id": item_id,
                "item_name": _to_str(it.get("item_name")) or item_id,
                "item_brand": _to_str(it.get("item_brand")) or "Generic",
                "item_category": _to_str(it.get("item_category")) or "Accessories",
                "price": price,
                "quantity": qty,
                "item_revenue": round(float(raw_rev), 2),
            }
        )
    return out


def normalize_ecommerce(
    raw_ecom: Any,
    items: list[dict[str, Any]],
    event_name: str,
) -> dict[str, Any]:
    """Normalize nested GA4 ``ecommerce`` struct with BigQuery USD field fallback."""
    e = raw_ecom if isinstance(raw_ecom, dict) else {}
    tx_id = _to_str(e.get("transaction_id"))
    rev = _to_float(e.get("purchase_revenue"))
    if rev is None:
        rev = _to_float(e.get("purchase_revenue_in_usd"))
    qty = _to_int(e.get("total_item_quantity"))
    uniq = _to_int(e.get("unique_items"))

    if event_name == "purchase" and items:
        if rev is None:
            rev = round(sum(float(it["item_revenue"]) for it in items), 2)
        if qty is None:
            qty = sum(int(it["quantity"]) for it in items)
        if uniq is None:
            uniq = len(items)

    return {
        "transaction_id": tx_id,
        "purchase_revenue": round(rev, 2) if rev is not None else None,
        "total_item_quantity": qty,
        "unique_items": uniq,
    }


def normalize_bigquery_ga4_record(record: dict[str, Any]) -> dict[str, Any]:
    """Normalize a single BigQuery GA4 export JSON object into ``GA4_ARROW_SCHEMA`` shape."""
    if not isinstance(record, dict):
        raise ValueError("GA4 JSONL record must be a JSON object.")

    raw_date = _to_str(record.get("event_date"))
    if not raw_date:
        raise ValueError("Missing required field 'event_date'.")
    event_date = raw_date.replace("-", "")[:8]
    if len(event_date) != 8 or not event_date.isdigit():
        raise ValueError(f"Invalid 'event_date' format: {raw_date!r}")

    event_ts = _to_int(record.get("event_timestamp"))
    if event_ts is None:
        raise ValueError("Missing required field 'event_timestamp'.")

    event_name = _to_str(record.get("event_name"))
    if not event_name:
        raise ValueError("Missing required field 'event_name'.")

    user_pseudo_id = _to_str(record.get("user_pseudo_id"))
    if not user_pseudo_id:
        raise ValueError("Missing required field 'user_pseudo_id'.")

    items = normalize_items(record.get("items"), event_name)
    return {
        "event_date": event_date,
        "event_timestamp": event_ts,
        "event_name": event_name,
        "user_pseudo_id": user_pseudo_id,
        "event_params": normalize_event_params(record.get("event_params")),
        "device": normalize_device(record.get("device")),
        "geo": normalize_geo(record.get("geo")),
        "traffic_source": normalize_traffic_source(record.get("traffic_source")),
        "ecommerce": normalize_ecommerce(record.get("ecommerce"), items, event_name),
        "items": items,
    }


def parse_ga4_jsonl_text(text: str, *, strict: bool = True) -> tuple[list[dict[str, Any]], int]:
    """Parse BigQuery GA4 JSONL text into normalized event records and skipped count."""
    records: list[dict[str, Any]] = []
    skipped = 0
    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            payload = json.loads(stripped)
            records.append(normalize_bigquery_ga4_record(payload))
        except Exception as exc:
            if strict:
                raise ValueError(f"Invalid GA4 JSONL record at line {line_no}: {exc}") from exc
            skipped += 1
    if not records:
        raise ValueError("No valid GA4 records found in JSONL input.")
    return records, skipped


def parse_ga4_jsonl_files(jsonl_files: list[Path], *, strict: bool = True) -> tuple[list[dict[str, Any]], int]:
    """Read and normalize one or more BigQuery GA4 JSONL files."""
    if not jsonl_files:
        raise FileNotFoundError("No JSONL files provided for ingestion.")
    all_records: list[dict[str, Any]] = []
    total_skipped = 0
    for path in jsonl_files:
        text = path.read_text(encoding="utf-8")
        recs, skipped = parse_ga4_jsonl_text(text, strict=strict)
        all_records.extend(recs)
        total_skipped += skipped
    return all_records, total_skipped


def write_normalized_shards(records: list[dict[str, Any]], output_dir: Path) -> list[Path]:
    """Write normalized GA4 records into daily Parquet shards matching ``GA4_ARROW_SCHEMA``."""
    output_dir.mkdir(parents=True, exist_ok=True)
    by_date: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        by_date[rec["event_date"]].append(rec)

    shard_paths: list[Path] = []
    for day_str in sorted(by_date.keys()):
        day_records = sorted(by_date[day_str], key=lambda r: r["event_timestamp"])
        table = pa.Table.from_pylist(day_records, schema=GA4_ARROW_SCHEMA)
        shard_path = output_dir / f"events_{day_str}.parquet"
        pq.write_table(table, shard_path, compression="snappy")
        shard_paths.append(shard_path)
    return shard_paths


def ingest_jsonl_to_duckdb(
    jsonl_files: list[Path],
    db_path: Path,
    *,
    shard_dir: Path | None = None,
    strict: bool = True,
) -> dict[str, Any]:
    """Normalize BigQuery GA4 JSONL exports and load ``raw_ga4.events`` into DuckDB."""
    records, skipped = parse_ga4_jsonl_files(jsonl_files, strict=strict)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    arrow_table = pa.Table.from_pylist(records, schema=GA4_ARROW_SCHEMA)
    if shard_dir is not None:
        write_normalized_shards(records, shard_dir)

    con = duckdb.connect(str(db_path))
    try:
        con.execute("CREATE SCHEMA IF NOT EXISTS raw_ga4;")
        con.register("ga4_jsonl_arrow_view", arrow_table)
        con.execute(
            """
            CREATE OR REPLACE TABLE raw_ga4.events AS
            SELECT *
            FROM ga4_jsonl_arrow_view
            ORDER BY event_date, event_timestamp;
            """
        )
        row_count = int(con.execute("SELECT COUNT(*) FROM raw_ga4.events").fetchone()[0])
        shard_count = int(con.execute("SELECT COUNT(DISTINCT event_date) FROM raw_ga4.events").fetchone()[0])
    finally:
        con.close()

    total_bytes = sum(p.stat().st_size for p in jsonl_files)
    stats = GA4IngestStats(
        source_mode="bigquery_jsonl",
        format="jsonl",
        file_count=len(jsonl_files),
        shard_count=shard_count,
        raw_event_count=row_count,
        total_raw_bytes=total_bytes,
        skipped_rows=skipped,
    )
    return stats.model_dump()
