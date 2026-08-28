import csv
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path


IST = timezone(timedelta(hours=5, minutes=30))
DATA_DIR = Path(__file__).resolve().parents[1] / "data"


def load_stores(path):
    with Path(path).open(newline="", encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    if not rows or "store_id" not in rows[0]:
        raise ValueError(f"{path} must contain a store_id column")
    return [row["store_id"] for row in rows]


def load_menu(path):
    with Path(path).open(newline="", encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    if not rows or "item_id" not in rows[0]:
        raise ValueError(f"{path} must contain an item_id column")

    price_column = next((name for name in ("unit_price", "price", "base_price") if name in rows[0]), None)
    if price_column is None:
        raise ValueError(f"{path} must contain a unit_price, price, or base_price column")
    return [(row["item_id"], float(row[price_column])) for row in rows]


def timestamp(value):
    return value.astimezone(IST).isoformat(timespec="milliseconds")


def encode(event):
    return json.dumps(event, separators=(",", ":")).encode("utf-8")


def parse_offset(value):
    match = re.fullmatch(r"([+-]?)(\d+)([sm])", value)
    if not match:
        raise ValueError("--ts-offset must look like -45s or -25m")
    sign, amount, unit = match.groups()
    seconds = int(amount) * (60 if unit == "m" else 1)
    return timedelta(seconds=-seconds if sign == "-" else seconds)
