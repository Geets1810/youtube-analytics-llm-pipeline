#📊 End-to-End YouTube Analytics Pipeline with AWS + Bedrock

An automated, production-style analytics pipeline that ingests YouTube video data daily, enriches content using Claude via Amazon Bedrock, and computes growth + semantic performance metrics using AWS Glue and Athena.

🚀 Project Overview

This project demonstrates how to design and implement a modern analytics architecture using:
Event-driven ingestion
Layered data modeling (Bronze → Silver → Gold)
LLM-based semantic enrichment
Automated orchestration
Partition-aware historical metrics
Serverless AWS-native infrastructure

The pipeline runs daily and accumulates historical snapshots to compute growth trends and content-performance correlations.

##🏗 Architecture Overview
EventBridge Scheduler
        ↓
Lambda (Bronze ingestion)
        ↓
Glue Workflow
    ├── Bronze → Silver (fact table)
    ├── Silver → Gold (performance metrics)
    └── Gold Growth + Semantic Enrichment
        ↓
Athena (Analytics & Query Layer)

![yt](https://github.com/user-attachments/assets/faad3009-ede0-41f3-aaf8-d7c056cffd3a)


##Data Layers

Bronze:	Raw YouTube API snapshot (JSON in S3)
Silver:	Cleaned, historical fact table (Parquet, partitioned)
Gold:	Growth metrics + semantic enrichment
View:	Final case study dataset

##🧱 Tech Stack
AWS Lambda – YouTube ingestion
Amazon S3 – Data lake storage
AWS Glue (Spark) – Transformations
AWS Glue Workflows – Orchestration
Amazon Athena – Query layer
Amazon Bedrock (Claude) – LLM enrichment
EventBridge Scheduler – Daily automation

##📥 Bronze Layer — Raw Snapshot Ingestion

Pulls YouTube API statistics + snippet metadata
Writes JSON snapshot to S3
Timestamped by execution
Idempotent execution check
Triggered daily via EventBridge

Example Bronze schema:

{
  "snapshot_ts": "2026-02-13T18:00:00Z",
  "items": [
    {
      "id": "video_id",
      "statistics": {...},
      "snippet": {...}
    }
  ]
}

##📊 Silver Layer — Historical Fact Table

Transforms Bronze JSON into structured Parquet:
Table: fct_video_metrics_snapshot
Partitioned by:ingestion_date
Columns:
video_id
snapshot_ts
view_count
like_count
comment_count
ingestion_date

Silver appends daily, preserving full historical time series.

##📈 Gold Layer — Growth Metrics

Aggregates historical Silver data to compute:
first_views
latest_views
snapshot_count
view_delta
growth_ratio
normalized_growth
stability_score
view_stddev

This layer overwrites daily because it recalculates from accumulated Silver history.

Table: fct_video_growth

##🧠 Semantic Enrichment (LLM via Bedrock)

Video titles and descriptions are enriched using Claude via Amazon Bedrock.

Enrichment outputs:
educational_depth_score
sensationalism_score
primary_intent
emotional_tone
clickbait_coefficient

Design decisions:
IAM-based invocation (no API keys)
Marketplace-enabled model access
Structured JSON output parsing
Batch processing via Glue

##🧮 Final Analytics View

Athena View:

CREATE OR REPLACE VIEW final_video_case_study AS
SELECT ...
FROM fct_video_growth;


Used for analysis such as:
Does sensationalism correlate with growth?
Are educational videos more stable?
Do clickbait titles drive volatility?

##📊 Example Analytical Query
SELECT
  primary_intent,
  AVG(growth_ratio) AS avg_growth
FROM final_video_case_study
GROUP BY primary_intent
ORDER BY avg_growth DESC;

##🔄 Automation

EventBridge schedules Lambda daily (6 AM PST)
Lambda triggers Glue Workflow
Workflow executes transformation chain
Athena automatically reflects updated Gold layer

##💰 Cost Considerations

Bronze ingestion minimal (Lambda + API call)
Glue Spark jobs small cluster footprint
Bedrock invoked only during enrichment stage
Athena serverless pay-per-query
LLM enrichment runs only when new videos are added — not daily.

##🛡 Security Design

IAM roles control Bedrock invocation
No hardcoded API keys
S3 bucket-level access control
Serverless isolation

##🧠 Design Decisions & Tradeoffs

Why overwrite Gold?
Because growth metrics derive from historical Silver data. No need to store duplicate time-aggregates.

Why Bedrock over OpenAI?

IAM-native security
Unified AWS billing
No external API key management
Cleaner serverless integration

Why Glue Workflows over Step Functions?

Native job chaining
Minimal orchestration overhead
Simpler operational footprint

##📈 Future Improvements

Partition projection for Athena (remove MSCK step)

Add embeddings-based clustering
Add anomaly detection layer
Build Streamlit dashboard on top of Athena
Convert to IaC using Terraform or CDK

##📂 Repository Structure
lambda/
glue/
athena/
sample_data/
architecture/

##🎯 What This Demonstrates

End-to-end pipeline design
Serverless orchestration
Historical metric modeling
LLM integration inside AWS ecosystem
Production-oriented data engineering

##👩‍💻 Author

Built as part of a case study exploring:
How content intent and semantic characteristics influence growth behavior over time.
