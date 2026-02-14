import json
import boto3
import os
import urllib.request
import urllib.parse
import csv
from io import StringIO
from datetime import datetime
from botocore.exceptions import ClientError

# ---------- Config ----------
SEED_FILE_KEY = "config/video_seed_list.csv"
MAX_VIDEOS = 20
YOUTUBE_API_URL = "https://www.googleapis.com/youtube/v3/videos"
API_VERSION = "v3"

# ---------- Clients ----------
s3 = boto3.client("s3")

BUCKET = os.environ["BUCKET_NAME"]
YOUTUBE_API_KEY = os.environ["YOUTUBE_API_KEY"]


# ---------- Helpers ----------

def load_video_ids_from_s3(bucket, key, limit=15):
    print(f"📥 Loading seed file from s3://{bucket}/{key}")

    # Fetch file
    response = s3.get_object(Bucket=bucket, Key=key)

    content = response['Body'].read().decode('utf-8-sig')

    print("RAW FILE CONTENT:")
    print(content)

    csv_file = StringIO(content)
    reader = csv.reader(csv_file)

    video_ids = []

    for row in reader:
        if not row:
            continue

        # Handle entire-row-quoted case
        if len(row) == 1:
            parts = row[0].strip('"').split(",")
        else:
            parts = row

        # Skip header
        if parts[0] == "video_id":
            continue

        video_ids.append(parts[0].strip())

    print(f"📄 Loaded {len(video_ids)} IDs from seed file")

    if not video_ids:
        raise ValueError("No video IDs loaded from seed file")

    return video_ids[:limit]


def s3_object_exists(bucket, key):
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as e:
        error_code = e.response["Error"]["Code"]

        if error_code in ["404", "NotFound", "NoSuchKey"]:
            return False
        else:
            raise


def fetch_youtube_data(video_ids):
    params = {
        "part": "statistics,snippet",
        "id": ",".join(video_ids),
        "key": YOUTUBE_API_KEY
    }

    query_string = urllib.parse.urlencode(params)
    full_url = f"{YOUTUBE_API_URL}?{query_string}"

    print(f"🌐 Calling YouTube API for {len(video_ids)} videos")

    try:
        with urllib.request.urlopen(full_url) as response:
            status_code = response.getcode()
            body = response.read().decode()

            if status_code != 200:
                raise Exception(f"Non-200 response: {status_code} | {body}")

            return json.loads(body)

    except Exception as e:
        print(f"❌ API call failed: {str(e)}")
        raise


# ---------- Lambda ----------

def lambda_handler(event, context):
    print("🚀 Bronze ingestion Lambda started")

    snapshot_ts = datetime.utcnow().isoformat()
    dt = snapshot_ts[:10]
    hour = snapshot_ts[11:13]

    # Load video IDs
    video_ids = load_video_ids_from_s3(
        bucket=BUCKET,
        key=SEED_FILE_KEY,
        limit=MAX_VIDEOS
    )

    if not video_ids:
        raise ValueError("No video IDs loaded from seed file")

    print(f"📦 Loaded {len(video_ids)} video IDs")

    # Define S3 path
    s3_key = (
        f"youtube/bronze/video_snapshot/"
        f"dt={dt}/hour={hour}/snapshot.json"
    )

    # Idempotency check
    if s3_object_exists(BUCKET, s3_key):
        print(f"⏭️ Snapshot already exists, skipping: {s3_key}")
        return {
            "status": "skipped",
            "reason": "snapshot_exists",
            "s3_key": s3_key
        }

    # Fetch data from API
    data = fetch_youtube_data(video_ids)
    items = data.get("items", [])

    print(f"📦 API returned {len(items)} items")

    # Construct Bronze payload
    bronze_records = []

    for item in items:
        item["snapshot_ts"] = snapshot_ts
        item["api_version"] = API_VERSION
        item["ingestion_layer"] = "bronze"
        bronze_records.append(item)

    # Write to S3
    s3.put_object(
        Bucket=BUCKET,
        Key=s3_key,
        Body=json.dumps(bronze_records),
        ContentType="application/json",
        Metadata={
            "layer": "bronze",
            "source": "youtube_api",
            "ingestion_ts": snapshot_ts
        }
    )

    print(f"✅ Snapshot written to s3://{BUCKET}/{s3_key}")

    return {
        "status": "ok",
        "records_written": len(items),
        "s3_key": s3_key
    }


glue = boto3.client("glue")

glue.start_workflow_run(
    Name="youtube-daily-workflow"
)
