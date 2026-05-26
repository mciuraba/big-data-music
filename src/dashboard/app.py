from __future__ import annotations

from pathlib import Path

import pandas as pd
import streamlit as st

from src.config import OUTPUT_DIR, RAW_DIR

st.set_page_config(page_title="Music Trends Dashboard", layout="wide")
st.title("Music Trends Dashboard")
st.caption("Deezer + Last.fm + Reddit title mentions")

summary_path = OUTPUT_DIR / "artist_summary.csv"
reddit_path = RAW_DIR / "reddit_artist_title_mentions_monthly.csv"

if not summary_path.exists():
    st.warning("No output/artist_summary.csv yet. Run: python src/run_pipeline.py")
    st.stop()

summary = pd.read_csv(summary_path)

metric_cols = st.columns(4)
metric_cols[0].metric("Artists", summary["artist"].nunique() if "artist" in summary else 0)
metric_cols[1].metric("Rows", len(summary))
metric_cols[2].metric("Reddit mentions", int(summary.get("reddit_title_mentions", pd.Series([0])).sum()))
metric_cols[3].metric("Deezer chart tracks", int(summary.get("deezer_chart_tracks", pd.Series([0])).sum()))

st.subheader("Artist monthly summary")
st.dataframe(summary, use_container_width=True)

if "engagement_score" in summary.columns:
    st.subheader("Top artists by engagement score")
    top = summary.sort_values("engagement_score", ascending=False).head(20)
    st.bar_chart(top.set_index("artist")["engagement_score"])

if reddit_path.exists():
    reddit = pd.read_csv(reddit_path)
    st.subheader("Reddit title mentions - raw monthly counts")
    st.dataframe(reddit, use_container_width=True)
else:
    st.info("Reddit CSV not found yet. Run: python scripts/collect_reddit_title_mentions.py")
