import pandas as pd
import json
import os
from datetime import datetime
from openai import OpenAI

# --- Config ---
INPUT_FILE = "dim_video_sample.csv"
OUTPUT_FILE = "video_semantic_enrichment_sample.csv"
MODEL_NAME = "gpt-4o-mini"

# --- OpenAI Client ---
api_key = os.getenv("OPENAI_API_KEY")
if not api_key:
    raise EnvironmentError("OPENAI_API_KEY not set")

client = OpenAI(api_key=api_key)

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

def enrich_row(title, description):
    prompt = PROMPT_TEMPLATE.format(
        title=title,
        description=description[:3000]  # safety truncation
    )

    response = client.chat.completions.create(
        model=MODEL_NAME,
        messages=[{"role": "user", "content": prompt}],
        temperature=0
    )

    content = response.choices[0].message.content

    try:
        return json.loads(content)
    except json.JSONDecodeError:
        raise ValueError(f"Invalid JSON returned by LLM:\n{content}")

def main():
    df = pd.read_csv(INPUT_FILE)
    enriched_rows = []

    print(f"🔍 Enriching {len(df)} videos with semantic signals")

    for idx, row in df.iterrows():
        print(f"→ Processing video {idx + 1}/{len(df)}: {row['video_id']}")

        result = enrich_row(row["title"], row["description"])

        enriched_rows.append({
            "video_id": row["video_id"],
            "educational_depth_score": result["educational_depth"],
            "sensationalism_score": result["sensationalism"],
            "primary_intent": result["primary_intent"],
            "emotional_tone": result["emotional_tone"],
            "clickbait_coefficient": (
                result["sensationalism"] - result["educational_depth"]
            ),
            "llm_model": MODEL_NAME,
            "enriched_at": datetime.utcnow().isoformat()
        })

    enriched_df = pd.DataFrame(enriched_rows)
    enriched_df.to_csv(OUTPUT_FILE, index=False)

    print(f"✅ Semantic enrichment written to {OUTPUT_FILE}")

if __name__ == "__main__":
    main()
