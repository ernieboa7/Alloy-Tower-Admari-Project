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
# Defaults
# -----------------------------
DEFAULT_REGION = "eu-north-1"
DEFAULT_BUCKET = "retialio-datalake-ernest"

# -----------------------------
# API / Paths
# -----------------------------

RENTCAST_URL_DEFAULT = "https://api.rentcast.io/v1/listings/sale"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
LOCAL_OUTPUT_PATH = os.path.join(SCRIPT_DIR, "data", "cleanListing", "properties.csv")


'''
# MOCK API
RENTCAST_URL_DEFAULT = "https://mocki.io/v1/24ea06ad-435a-4d44-a4b1-c1700a2a05bc"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
LOCAL_OUTPUT_PATH = os.path.join(SCRIPT_DIR, "data", "cleanMockLsting", "mockListingProperties.csv")
S3_KEY = "mockRentcast/properties.csv"
'''


# -----------------------------
# Environment Helpers
# -----------------------------
def load_env_next_to_script() -> None:
    env_path = Path(__file__).resolve().parent / ".env"
    load_dotenv(env_path) if env_path.exists() else load_dotenv()

def ensure_parent_dir(path: str) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)

# -----------------------------
# Transformation Logic
# -----------------------------
def flatten_dict(d: Dict[str, Any], parent_key: str = "", sep: str = ".") -> Dict[str, Any]:
    """
    Flatten nested dictionaries.
    Keep 'history' as JSON string.
    """
    items: List[Tuple[str, Any]] = []

    for k, v in d.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k

        if k == "history":
            items.append((new_key, json.dumps(v)))

        elif isinstance(v, dict):
            items.extend(flatten_dict(v, new_key, sep).items())

        elif isinstance(v, list):
            items.append((new_key, json.dumps(v)))

        else:
            items.append((new_key, v))

    return dict(items)

def transform_property(p: Dict[str, Any]) -> Dict[str, Any]:
    return flatten_dict(p)

# -----------------------------
# API Helper
# -----------------------------
def robust_get(
    url: str,
    headers: Dict[str, str],
    params: Dict[str, Any],
    max_retries: int = 6,
) -> requests.Response:

    backoff = 1.0

    for _ in range(max_retries):
        try:
            r = requests.get(url, headers=headers, params=params, timeout=60)

            if r.status_code == 200:
                return r

            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(backoff)
                backoff = min(backoff * 2, 20)
                continue

            return r

        except Exception:
            time.sleep(backoff)
            backoff = min(backoff * 2, 20)

    raise RuntimeError("API request failed after retries")

# -----------------------------
# S3 Upload
# -----------------------------
def upload_to_s3(local_path: str, bucket: str, key: str, region: str) -> None:
    s3_client = boto3.client("s3", region_name=region)

    with open(local_path, "rb") as f:
        s3_client.upload_fileobj(f, bucket, key)

# -----------------------------
# Main Extraction Logic
# -----------------------------
def main() -> None:
    load_env_next_to_script()

    region = os.getenv("AWS_REGION", DEFAULT_REGION)
    bucket = os.getenv("S3_BUCKET", DEFAULT_BUCKET)
    s3_key = os.getenv("S3_KEY", S3_KEY)
    api_key = os.getenv("RENTCAST_API_KEY", "").strip()

    if not api_key:
        raise ValueError("RENTCAST_API_KEY missing in environment.")

    target_records = 10000
    page_size = 500

    headers = {
        "accept": "application/json",
        "X-Api-Key": api_key,
    }

    ensure_parent_dir(LOCAL_OUTPUT_PATH)

    total_fetched = 0
    cursor: Optional[str] = None
    wrote_header = False
    fieldnames: List[str] = []

    seen_ids = set()

    print(f"Starting extraction for {target_records} records...")

    while total_fetched < target_records:

        params = {"limit": page_size}

        if cursor:
            params["cursor"] = cursor
        else:
            params["offset"] = total_fetched

        response = robust_get(RENTCAST_URL_DEFAULT, headers, params)

        if not response.ok:
            print("Request failed:", response.status_code)
            break

        data = response.json()

        batch = data if isinstance(data, list) else data.get("results", [])

        if not batch:
            print("No more data returned.")
            break

        # -------------------------
        # Remove duplicates
        # -------------------------
        unique_items = []

        for item in batch:
            pid = item.get("id")

            if pid and pid not in seen_ids:
                seen_ids.add(pid)
                unique_items.append(item)

        if not unique_items:
            print("Only duplicates returned, stopping.")
            break

        processed_rows = [transform_property(item) for item in unique_items]

        # -------------------------
        # Write CSV header once
        # -------------------------
        if not wrote_header:
            all_keys = set()

            for row in processed_rows:
                all_keys.update(row.keys())

            fieldnames = sorted(all_keys)

            with open(LOCAL_OUTPUT_PATH, "w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(
                    f,
                    fieldnames=fieldnames,
                    extrasaction="ignore",
                )
                writer.writeheader()

            wrote_header = True

        # -------------------------
        # Append rows
        # -------------------------
        with open(LOCAL_OUTPUT_PATH, "a", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(
                f,
                fieldnames=fieldnames,
                extrasaction="ignore",
            )
            writer.writerows(processed_rows)

        total_fetched += len(unique_items)

        print(f"Fetched {total_fetched}/{target_records} unique records...")

        cursor = data.get("nextCursor") if isinstance(data, dict) else None

        if not cursor and len(unique_items) < page_size:
            print("Reached end of pagination.")
            break

    # -------------------------
    # Upload to S3
    # -------------------------
    #print("Uploading to S3...")
    #upload_to_s3(LOCAL_OUTPUT_PATH, bucket, s3_key, region)

    #print("Process Complete.")
    
    if os.path.exists(LOCAL_OUTPUT_PATH):
        print("Uploading to S3...")
        upload_to_s3(LOCAL_OUTPUT_PATH, bucket, s3_key, region)
        print("Process Complete.")
    else:
        print("No data file created. Nothing uploaded.")


# -----------------------------
# Entry Point
# -----------------------------
if __name__ == "__main__":
    main()

