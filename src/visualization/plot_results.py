from __future__ import annotations

from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd

from src.config import OUTPUT_DIR


def _load_summary() -> pd.DataFrame:
    path = OUTPUT_DIR / "artist_summary.csv"
    if not path.exists():
        print(f"[Plots] Missing {path}. Run pipeline first.")
        return pd.DataFrame()
    return pd.read_csv(path)


def plot_top_artists(limit: int = 15) -> None:
    df = _load_summary()
    if df.empty:
        return
    top = df.sort_values("engagement_score", ascending=False).head(limit)
    plt.figure(figsize=(12, 7))
    plt.barh(top["artist"], top["engagement_score"])
    plt.gca().invert_yaxis()
    plt.title("Top artists by combined engagement score")
    plt.xlabel("Engagement score")
    plt.tight_layout()
    plt.savefig(OUTPUT_DIR / "top_artists_score.png", dpi=160)
    plt.close()


def plot_reddit_mentions(limit: int = 15) -> None:
    df = _load_summary()
    if df.empty or "reddit_title_mentions" not in df.columns:
        return
    top = df.sort_values("reddit_title_mentions", ascending=False).head(limit)
    plt.figure(figsize=(12, 7))
    plt.barh(top["artist"], top["reddit_title_mentions"])
    plt.gca().invert_yaxis()
    plt.title("Top artists by Reddit title mentions")
    plt.xlabel("Reddit title mentions")
    plt.tight_layout()
    plt.savefig(OUTPUT_DIR / "reddit_mentions.png", dpi=160)
    plt.close()


def plot_popularity_vs_listeners() -> None:
    df = _load_summary()
    if df.empty:
        return
    plt.figure(figsize=(10, 7))
    plt.scatter(df.get("lastfm_listeners", 0), df.get("deezer_chart_tracks", 0))
    plt.title("Deezer chart presence vs Last.fm listeners")
    plt.xlabel("Last.fm listeners")
    plt.ylabel("Deezer chart tracks")
    plt.tight_layout()
    plt.savefig(OUTPUT_DIR / "popularity_vs_listeners.png", dpi=160)
    plt.close()


def create_all_plots() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    plot_top_artists()
    plot_reddit_mentions()
    plot_popularity_vs_listeners()
    print(f"[Plots] Saved plots in {OUTPUT_DIR}")


if __name__ == "__main__":
    create_all_plots()
