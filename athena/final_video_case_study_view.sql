CREATE OR REPLACE VIEW final_video_case_study AS
SELECT
    video_id,

    -- Growth metrics
    snapshot_count,
    first_views,
    latest_views,
    view_delta,
    growth_ratio,
    normalized_growth,
    stability_score,
    view_stddev,

    -- Semantic enrichment
    educational_depth_score,
    sensationalism_score,
    primary_intent,
    emotional_tone,
    clickbait_coefficient

FROM fct_video_growth
