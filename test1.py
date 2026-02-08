

import os
import csv
import json
import time
import requests
import boto3
from pathlib import Path
from typing import Any, Dict, List, Tuple, Optional

from dotenv import load_dotenv

# -----------------------------
# Defaults (same style as script 2)
# -----------------------------
DEFAULT_REGION = "eu-north-1"
DEFAULT_BUCKET = "retialio-datalake-ernest"

# Real API URL and real clean data for real data comment out below and comment the comment mock
"""
RENTCAST_URL_DEFAULT = "https://api.rentcast.io/v1/properties"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
LOCAL_OUTPUT_PATH = os.path.join(SCRIPT_DIR, "data", "clean", "properties.csv")
"""
# Mock API: To run mock for demon For your mock endpoint, you DO NOT need an API key, but we keep it optional.
RENTCAST_URL_DEFAULT = "https://mocki.io/v1/24ea06ad-435a-4d44-a4b1-c1700a2a05bc"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
LOCAL_OUTPUT_PATH = os.path.join(SCRIPT_DIR, "data", "cleanMock", "mockProperties.csv")

# -----------------------------
# Env loading (like script 2)
# -----------------------------
def load_env_next_to_script() -> None:
    env_path = Path(__file__).resolve().parent / ".env"
    if env_path.exists():
        load_dotenv(env_path)
    else:
        load_dotenv()  # fallback


# -----------------------------
# Helpers
# -----------------------------
def ensure_parent_dir(path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)


def flatten_dict(d: Dict[str, Any], parent_key: str = "", sep: str = ".") -> Dict[str, Any]:
    items: List[Tuple[str, Any]] = []
    for k, v in d.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k
        if isinstance(v, dict):
            items.extend(flatten_dict(v, new_key, sep=sep).items())
        elif isinstance(v, list):
            items.append((new_key, json.dumps(v, ensure_ascii=False)))
        else:
            items.append((new_key, v))
    return dict(items)


"""def expand_year_map(prefix: str, year_map: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not isinstance(year_map, dict):
        return {}
    out: Dict[str, Any] = {}
    for year, payload in year_map.items():
        if isinstance(payload, dict):
            out.update(flatten_dict(payload, parent_key=f"{prefix}.{year}"))
        else:
            out[f"{prefix}.{year}"] = payload
    return out """
    
def transform_property(p: Dict[str, Any]) -> Dict[str, Any]:
    tax_assessments = p.pop("taxAssessments", None)
    property_taxes = p.pop("propertyTaxes", None)

    # --- NORMALISE last sale fields FROM API SOURCE ---
    # 1) Prefer top-level fields if present
    last_sale_date = p.get("lastSaleDate")
    last_sale_price = p.get("lastSalePrice")

    # 2) Fallback to history if top-level fields are missing
    history = p.get("history", {})
    if history and (last_sale_date is None or last_sale_price is None):
        try:
            latest_sale = max(
                history.values(),
                key=lambda x: x.get("date", "")
            )
            last_sale_date = last_sale_date or latest_sale.get("date")
            last_sale_price = last_sale_price or latest_sale.get("price")
        except Exception:
            pass


def transform_property(p: Dict[str, Any]) -> Dict[str, Any]:
    tax_assessments = p.pop("taxAssessments", None)
    property_taxes = p.pop("propertyTaxes", None)

    base = flatten_dict(p)
    base.update(expand_year_map("taxAssessments", tax_assessments))
    base.update(expand_year_map("propertyTaxes", property_taxes))
    return base


def robust_get(url: str, headers: Dict[str, str], params: Dict[str, Any], max_retries: int = 6) -> requests.Response:
    backoff = 1.0
    last_exc: Optional[Exception] = None

    for _ in range(max_retries):
        try:
            r = requests.get(url, headers=headers, params=params, timeout=60)
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(backoff)
                backoff = min(backoff * 2, 20)
                continue
            return r
        except Exception as e:
            last_exc = e
            time.sleep(backoff)
            backoff = min(backoff * 2, 20)

    if last_exc:
        raise last_exc
    raise RuntimeError("robust_get failed unexpectedly")


# -----------------------------
# S3 upload (match script 2)
# -----------------------------
def upload_to_s3_like_script2(local_path: str, bucket: str, key: str, region: str) -> None:
    """
    Uses the same approach as your working script:
    s3_client.upload_fileobj(...)
    """
    s3_client = boto3.client("s3", region_name=region)

    with open(local_path, "rb") as f:
        # ExtraArgs optional; add encryption here if your bucket requires it.
        # ExtraArgs={"ContentType": "text/csv; charset=utf-8"}
        s3_client.upload_fileobj(f, bucket, key)


# -----------------------------
# Main
# -----------------------------
def main() -> None:
    # 1) Load .env BEFORE reading any env vars
    load_env_next_to_script()

    # 2) Config (one consistent set)
    region = os.getenv("AWS_REGION", DEFAULT_REGION).strip() or DEFAULT_REGION
    bucket = os.getenv("S3_BUCKET", DEFAULT_BUCKET).strip() or DEFAULT_BUCKET

    # Put it in the same bucket; choose a prefix that you KNOW works.
    # If your bucket policy allows raw_and_clean/* but denies rentcast/*,
    # then use raw_and_clean/rentcast/properties.csv
    s3_key = os.getenv("S3_KEY", "raw_and_clean/rentcast/properties.csv").strip()

    url = os.getenv("RENTCAST_URL", RENTCAST_URL_DEFAULT).strip() or RENTCAST_URL_DEFAULT

    target = int(os.getenv("TARGET_RECORDS", "10000"))  # match your run output
    page_size = int(os.getenv("PAGE_SIZE", "5000"))

    # 3) Headers: for mock URL no key is needed; for real RentCast, set RENTCAST_API_KEY.
    api_key = os.getenv("RENTCAST_API_KEY", "").strip()
    headers: Dict[str, str] = {"accept": "application/json"}
    if api_key:
        headers["X-Api-Key"] = api_key

    # Query params (used for real RentCast; safe for mock too)
    query_params: Dict[str, Any] = {
        "zipCode": os.getenv("ZIP_CODE", "78244").strip(),
        "limit": int(os.getenv("LIMIT", str(page_size))),
    }

    ensure_parent_dir(LOCAL_OUTPUT_PATH)

    wrote_header = False
    fieldnames: List[str] = []

    total = 0
    cursor: Optional[str] = None
    offset: int = 0

    print(f"Pulling up to {target} records from {url}")
    print(f"Writing to local: {LOCAL_OUTPUT_PATH}")

    while total < target:
        params = dict(query_params)

        if cursor:
            params["cursor"] = cursor
            params.pop("offset", None)
        else:
            params["offset"] = offset

        r = robust_get(url, headers=headers, params=params)

        if not r.ok:
            print("Error:", r.status_code, r.text[:1000])
            r.raise_for_status()

        data = r.json()

        if isinstance(data, list):
            batch = data
            meta = {}
        else:
            batch = data.get("results") or data.get("data") or []
            meta = data

        if not batch:
            print("No more records returned. Stopping.")
            break

        rows = [transform_property(dict(item)) for item in batch]

        if not wrote_header:
            fieldnames = sorted({k for row in rows for k in row.keys()})
            with open(LOCAL_OUTPUT_PATH, "w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
                writer.writeheader()
            wrote_header = True

        with open(LOCAL_OUTPUT_PATH, "a", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
            for row in rows:
                cleaned = {k: ("" if v is None else v) for k, v in row.items()}
                writer.writerow(cleaned)

        total += len(rows)
        print(f"Fetched {len(rows)} rows (total={total})")

        next_cursor = meta.get("nextCursor") or meta.get("cursor") or meta.get("next_cursor")
        if next_cursor:
            cursor = next_cursor
        else:
            offset += len(batch)

        time.sleep(0.15)

        if total >= target:
            break

    print("Upload to S3...")
    upload_to_s3_like_script2(LOCAL_OUTPUT_PATH, bucket, s3_key, region)
    print(f"Uploaded to s3://{bucket}/{s3_key}")
    print("Done")


if __name__ == "__main__":
    main()
