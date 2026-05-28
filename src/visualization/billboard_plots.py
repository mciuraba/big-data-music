"""
billboard_plots.py
------------------
Analiza historyczna Billboard Hot 100 (1958–dziś).
Wykresy zapisywane do output/.
"""

import os
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "music_trends")
OUTPUT_DIR = str(Path(__file__).resolve().parents[2] / "output")

ACCENT = "#00C7F2"
BG = "#0f0f1a"
GRID = "#1e2a3a"
TEXT = "#e0e0e0"
PALETTE = [
    "#00C7F2", "#FF6B6B", "#FFD93D", "#6BCB77",
    "#A855F7", "#F97316", "#EC4899", "#14B8A6",
    "#F43F5E", "#84CC16",
]

os.makedirs(OUTPUT_DIR, exist_ok=True)


def _style_ax(ax, title: str = "", xlabel: str = "", ylabel: str = "") -> None:
    ax.set_facecolor(BG)
    ax.figure.set_facecolor(BG)
    ax.tick_params(colors=TEXT, labelsize=9)
    ax.xaxis.label.set_color(TEXT)
    ax.yaxis.label.set_color(TEXT)
    for spine in ax.spines.values():
        spine.set_edgecolor(GRID)
    ax.grid(color=GRID, linewidth=0.6, linestyle="--", alpha=0.7)
    if title:
        ax.set_title(title, color=TEXT, fontsize=13, pad=10, fontweight="bold")
    if xlabel:
        ax.set_xlabel(xlabel, color=TEXT, fontsize=10)
    if ylabel:
        ax.set_ylabel(ylabel, color=TEXT, fontsize=10)


def _get_db():
    return MongoClient(MONGO_URI)[MONGO_DB]


# ---------------------------------------------------------------------------
# 1. Longevity: artyści z największą łączną liczbą tygodni w top 10 (per dekada)
# ---------------------------------------------------------------------------

def plot_top10_longevity_by_decade():
    db = _get_db()
    pipeline = [
        {"$match": {"this_week": {"$lte": 10}}},
        {"$group": {
            "_id": {"artist": "$artist", "decade": "$decade"},
            "weeks": {"$sum": 1},
        }},
        {"$sort": {"_id.decade": 1, "weeks": -1}},
    ]
    rows = list(db.billboard_raw.aggregate(pipeline, allowDiskUse=True))

    # top 5 artystów per dekada
    by_decade = defaultdict(list)
    for r in rows:
        by_decade[r["_id"]["decade"]].append((r["_id"]["artist"], r["weeks"]))

    decades = sorted(by_decade.keys())
    fig, axes = plt.subplots(2, 4, figsize=(20, 10))
    fig.patch.set_facecolor(BG)
    fig.suptitle("Artyści z najwięcej tygodniami w Top 10 – per dekada", color=TEXT, fontsize=15, fontweight="bold")

    for ax, decade in zip(axes.flat, decades[:8]):
        top5 = by_decade[decade][:5]
        if not top5:
            ax.set_visible(False)
            continue
        names = [t[0][:22] for t in top5]
        weeks = [t[1] for t in top5]
        bars = ax.barh(names[::-1], weeks[::-1], color=PALETTE[:5])
        for bar, val in zip(bars, weeks[::-1]):
            ax.text(bar.get_width() + 0.5, bar.get_y() + bar.get_height() / 2,
                    str(val), va="center", color=TEXT, fontsize=8)
        _style_ax(ax, title=f"{decade}s", xlabel="tygodnie w Top 10")

    plt.tight_layout()
    path = os.path.join(OUTPUT_DIR, "billboard_top10_longevity.png")
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {path}")


# ---------------------------------------------------------------------------
# 2. Rotacja chartu: średnia liczba tygodni na liście per rok
# ---------------------------------------------------------------------------

def plot_chart_rotation_over_time():
    db = _get_db()
    pipeline = [
        {"$group": {
            "_id": {"song": "$song", "artist": "$artist", "year": "$year"},
            "max_weeks": {"$max": "$weeks_on_chart"},
        }},
        {"$group": {
            "_id": "$_id.year",
            "avg_weeks": {"$avg": "$max_weeks"},
            "unique_songs": {"$sum": 1},
        }},
        {"$sort": {"_id": 1}},
    ]
    rows = list(db.billboard_raw.aggregate(pipeline, allowDiskUse=True))
    years = [r["_id"] for r in rows]
    avg_weeks = [r["avg_weeks"] for r in rows]
    unique_songs = [r["unique_songs"] for r in rows]

    fig, ax1 = plt.subplots(figsize=(16, 5))
    fig.patch.set_facecolor(BG)
    ax1.set_facecolor(BG)

    ax1.plot(years, avg_weeks, color=ACCENT, linewidth=2, label="Żywotność piosenki (śr. liczba tygodni)")
    ax1.fill_between(years, avg_weeks, alpha=0.15, color=ACCENT)

    ax2 = ax1.twinx()
    ax2.set_facecolor(BG)
    ax2.bar(years, unique_songs, alpha=0.25, color=PALETTE[1], width=0.8, label="Roczna rotacja (liczba utworów)")
    ax2.tick_params(colors=TEXT, labelsize=9)
    ax2.set_ylabel("Suma różnych piosenek w ciągu roku", color=TEXT, fontsize=10)
    for spine in ax2.spines.values():
        spine.set_edgecolor(GRID)

    _style_ax(ax1,
              title="Rotacja chartu: średnia długość obecności vs liczba unikalnych piosenek",
              xlabel="Rok",
              ylabel="Żywotność piosenki (śr. liczba tygodni)")

    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2,
               facecolor=BG, edgecolor=GRID, labelcolor=TEXT, fontsize=9)

    plt.tight_layout()
    path = os.path.join(OUTPUT_DIR, "billboard_chart_rotation.png")
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {path}")


# ---------------------------------------------------------------------------
# 3. Dominacja #1: kto najdłużej na pozycji #1 (all-time top 15)
# ---------------------------------------------------------------------------

def plot_number_one_dominance():
    db = _get_db()
    pipeline = [
        {"$match": {"this_week": 1}},
        {"$group": {"_id": "$artist", "weeks_at_1": {"$sum": 1}}},
        {"$sort": {"weeks_at_1": -1}},
        {"$limit": 15},
    ]
    rows = list(db.billboard_raw.aggregate(pipeline))
    artists = [r["_id"][:28] for r in rows]
    weeks = [r["weeks_at_1"] for r in rows]

    fig, ax = plt.subplots(figsize=(12, 7))
    bars = ax.barh(artists[::-1], weeks[::-1],
                   color=[PALETTE[i % len(PALETTE)] for i in range(len(artists))])
    for bar, val in zip(bars, weeks[::-1]):
        ax.text(bar.get_width() + 0.3, bar.get_y() + bar.get_height() / 2,
                str(val), va="center", color=TEXT, fontsize=9, fontweight="bold")
    _style_ax(ax,
              title="All-time: artyści z największą liczbą tygodni na #1",
              xlabel="Tygodnie na pozycji #1",
              ylabel="")
    plt.tight_layout()
    path = os.path.join(OUTPUT_DIR, "billboard_number_one_dominance.png")
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {path}")


# ---------------------------------------------------------------------------
# 4. Sezonowość: które miesiące produkują hity (avg peak_position per miesiąc)
# ---------------------------------------------------------------------------

def plot_seasonality():
    db = _get_db()
    pipeline = [
        {"$match": {"peak_position": 1}},
        {"$group": {"_id": "$month", "count": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ]
    rows = list(db.billboard_raw.aggregate(pipeline))
    month_map = {r["_id"]: r["count"] for r in rows}
    MONTHS = ["Sty", "Lut", "Mar", "Kwi", "Maj", "Cze",
              "Lip", "Sie", "Wrz", "Paź", "Lis", "Gru"]
    counts = [month_map.get(m, 0) for m in range(1, 13)]

    fig, ax = plt.subplots(figsize=(10, 5))
    colors = [ACCENT if c == max(counts) else PALETTE[6] for c in counts]
    bars = ax.bar(MONTHS, counts, color=colors)
    for bar, val in zip(bars, counts):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 1,
                str(val), ha="center", color=TEXT, fontsize=9)
    _style_ax(ax,
              title="Sezonowość: liczba piosenek, które osiągnęły #1 per miesiąc",
              xlabel="Miesiąc",
              ylabel="Liczba #1 hitów")
    plt.tight_layout()
    path = os.path.join(OUTPUT_DIR, "billboard_seasonality.png")
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {path}")


# ---------------------------------------------------------------------------
# 5. Heatmapa: intensywność chartu (avg this_week rank) – dekada × miesiąc
# ---------------------------------------------------------------------------

def plot_decade_month_heatmap():
    db = _get_db()
    pipeline = [
        {"$match": {"this_week": {"$lte": 10}}},
        {"$group": {
            "_id": {"decade": "$decade", "month": "$month"},
            "count": {"$sum": 1},
        }},
    ]
    rows = list(db.billboard_raw.aggregate(pipeline, allowDiskUse=True))

    decades = sorted({r["_id"]["decade"] for r in rows})
    matrix = np.zeros((len(decades), 12))
    decade_idx = {d: i for i, d in enumerate(decades)}
    for r in rows:
        di = decade_idx[r["_id"]["decade"]]
        mi = r["_id"]["month"] - 1
        matrix[di, mi] = r["count"]

    MONTHS_SHORT = ["Sty", "Lut", "Mar", "Kwi", "Maj", "Cze",
                    "Lip", "Sie", "Wrz", "Paź", "Lis", "Gru"]

    fig, ax = plt.subplots(figsize=(14, 6))
    im = ax.imshow(matrix, aspect="auto", cmap="YlOrRd", interpolation="nearest")
    plt.colorbar(im, ax=ax, label="Liczba wpisów w Top 10").ax.yaxis.label.set_color(TEXT)
    ax.set_xticks(range(12))
    ax.set_xticklabels(MONTHS_SHORT)
    ax.set_yticks(range(len(decades)))
    ax.set_yticklabels([f"{d}s" for d in decades])
    _style_ax(ax,
              title="Heatmapa aktywności Top 10: dekada × miesiąc",
              xlabel="Miesiąc",
              ylabel="Dekada")
    plt.tight_layout()
    path = os.path.join(OUTPUT_DIR, "billboard_heatmap.png")
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {path}")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def create_billboard_plots() -> None:
    print("  Generating Billboard historical analysis plots...")
    plot_top10_longevity_by_decade()
    plot_chart_rotation_over_time()
    plot_number_one_dominance()
    plot_seasonality()
    plot_decade_month_heatmap()
    print("  Billboard plots complete.")


if __name__ == "__main__":
    create_billboard_plots()