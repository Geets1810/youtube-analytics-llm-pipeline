import boto3
import json
import pandas as pd
from datetime import datetime

# ----------------------------------------
# CONFIG
# ----------------------------------------
BUCKET = "youtube-analytics-anjali"
INPUT_PREFIX = "youtube/silver/semantic_input/"
OUTPUT_PREFIX = "youtube/silver/dim_video_semantic/"

MODEL_ID = "anthropic.claude-3-haiku-20240307-v1:0"

PROMPT_TEMPLATE = """
You are analyzing YouTube video metadata.

Title:
"{title}"

Description:
"{description}"

Rate the video on the following dimensions:
1. Educational Depth (1–10)
2. Sensationalism (1–10)
3. Primary Intent: educational | reflective | sensational
4. Emotional Tone: calm | urgent | provocative | neutral

Return ONLY valid JSON in this format:

{{
  "educational_depth": <int>,
  "sensationalism": <int>,
  "primary_intent": "<string>",
  "emotional_tone": "<string>"
}}
"""

# ----------------------------------------
# Clients
# ----------------------------------------
s3 = boto3.client("s3")
bedrock = boto3.client("bedrock-runtime")

print("Semantic enrichment job started")

# ----------------------------------------
# Find CSV file
# ----------------------------------------
response = s3.list_objects_v2(Bucket=BUCKET, Prefix=INPUT_PREFIX)

file_key = None
for obj in response["Contents"]:
    if obj["Key"].endswith(".csv"):
        file_key = obj["Key"]
        break

if not file_key:
    raise ValueError("No CSV file found in semantic_input folder")

print("Using input file:", file_key)

# ----------------------------------------
# Load CSV into pandas
# ----------------------------------------
file_obj = s3.get_object(Bucket=BUCKET, Key=file_key)
df = pd.read_csv(file_obj["Body"])

print(f"Loaded {len(df)} videos for enrichment")

# ----------------------------------------
# Enrichment loop
# ----------------------------------------
enriched_rows = []

for idx, row in df.iterrows():

    print(f"Processing {idx+1}/{len(df)} — {row['video_id']}")

    prompt = PROMPT_TEMPLATE.format(
        title=row["title"],
        description=str(row["description"])[:2000]
    )

    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 300,
        "temperature": 0,
        "messages": [
            {
                "role": "user",
                "content": prompt
            }
        ]
    }

    response = bedrock.invoke_model(
        modelId=MODEL_ID,
        body=json.dumps(body)
    )

    result = json.loads(response["body"].read())
    content = result["content"][0]["text"]

    parsed = json.loads(content)

    enriched_rows.append({
        "video_id": row["video_id"],
        "educational_depth_score": parsed["educational_depth"],
        "sensationalism_score": parsed["sensationalism"],
        "primary_intent": parsed["primary_intent"],
        "emotional_tone": parsed["emotional_tone"],
        "clickbait_coefficient": (
            parsed["sensationalism"] - parsed["educational_depth"]
        ),
        "llm_model": MODEL_ID,
        "enriched_at": datetime.utcnow().isoformat()
    })

# ----------------------------------------
# Write output to S3
# ----------------------------------------
output_df = pd.DataFrame(enriched_rows)

output_key = OUTPUT_PREFIX + "semantic_enrichment.parquet"

output_buffer = output_df.to_parquet(index=False)

s3.put_object(
    Bucket=BUCKET,
    Key=output_key,
    Body=output_buffer
)

print("Semantic enrichment written to:", output_key)
print("Job complete")
