import os
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from pymongo import MongoClient

MONGO_URI = os.getenv('MONGO_URI', 'mongodb://localhost:27017')
MONGO_DB = os.getenv('MONGO_DB', 'music_trends')
OUTPUT_DIR = Path(__file__).resolve().parents[2] / 'output'
OUTPUT_DIR.mkdir(exist_ok=True)

DEEZER_GREEN = '#00C7F2'
LASTFM_RED = '#D51007'
VIRAL_COLOR = '#FF6B35'
BASE_COLOR = "#FFFFFF"


def _load_df() -> pd.DataFrame:
    client = MongoClient(MONGO_URI)
    rows = list(client[MONGO_DB].analytics_results.find({}, {'_id': 0}))
    if not rows:
        raise RuntimeError('Brak danych w analytics_results. Uruchom najpierw pipeline.')
    df = pd.DataFrame(rows)
    numeric = [
        'deezer_popularity_avg', 'deezer_popularity_max', 'nb_fan_avg',
        'lastfm_artist_rank', 'lastfm_artist_listeners', 'lastfm_artist_playcount',
        'lastfm_top_tracks_listeners', 'lastfm_top_tracks_playcount',
        'lastfm_engagement_ratio', 'cross_platform_score',
        'deezer_tracks_count', 'lastfm_tracks_count',
        'bpm_avg', 'duration_avg',
    ]
    for col in numeric:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0)
    return df.sort_values('cross_platform_score', ascending=False)


def _load_deezer_cleaned() -> pd.DataFrame:
    client = MongoClient(MONGO_URI)
    rows = list(client[MONGO_DB].deezer_cleaned.find({}, {'_id': 0}))
    if not rows:
        raise RuntimeError('Brak danych w deezer_cleaned. Uruchom najpierw pipeline.')
    df = pd.DataFrame(rows)
    numeric = ['duration_s', 'popularity_score']
    for col in numeric:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')
    return df


def plot_top_artists_score(df: pd.DataFrame) -> None:
    top = df.head(20).copy()
    colors = [VIRAL_COLOR if v else BASE_COLOR for v in top.get('is_viral_candidate', [False] * len(top))]
    fig, ax = plt.subplots(figsize=(12, 6))
    ax.barh(top['artist'][::-1], top['cross_platform_score'][::-1], color=colors[::-1])
    ax.set_xlabel('Cross-platform score')
    ax.set_title('Top 20 artystów – cross-platform score (Deezer × Last.fm)')
    from matplotlib.patches import Patch
    legend = [Patch(color=VIRAL_COLOR, label='Viral candidate'), Patch(color=BASE_COLOR, label='Pozostali')]
    ax.legend(handles=legend)
    plt.tight_layout()
    path = OUTPUT_DIR / 'top_artists_score.png'
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f'  Saved {path}')


def plot_popularity_vs_listeners(df: pd.DataFrame) -> None:
    fig, ax = plt.subplots(figsize=(10, 7))
    scatter = ax.scatter(
        df['deezer_popularity_avg'],
        df['lastfm_artist_listeners'],
        c=df['cross_platform_score'],
        cmap='viridis',
        alpha=0.8,
        s=60,
    )
    plt.colorbar(scatter, ax=ax, label='Cross-platform score')
    ax.set_xlabel('Deezer popularity score avg')
    ax.set_yscale('log')
    ax.set_ylabel('Last.fm artist listeners')
    ax.set_title('Deezer popularity vs. Last.fm listeners')
    for _, row in df.head(8).iterrows():
        ax.annotate(row['artist'], (row['deezer_popularity_avg'], row['lastfm_artist_listeners']),
                    fontsize=7, alpha=0.8)
    plt.tight_layout()
    path = OUTPUT_DIR / 'popularity_vs_listeners.png'
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f'  Saved {path}')


def plot_duration_vs_popularity(df: pd.DataFrame) -> None:
    df = df.dropna(subset=['duration_s', 'popularity_score']).copy()
    df = df[(df['duration_s'] > 0) & (df['popularity_score'] > 0)]
    if df.empty:
        print('  Skipping duration_vs_popularity plot (brak uzupełnionych danych).')
        return

    corr = df['duration_s'].corr(df['popularity_score'])
    x = df['duration_s'].values
    y = df['popularity_score'].values
    if len(x) >= 2:
        coeffs = np.polyfit(x, y, 1)
        line_x = np.linspace(x.min(), x.max(), 100)
        line_y = np.polyval(coeffs, line_x)
    else:
        coeffs = None
        line_x, line_y = [], []

    fig, ax = plt.subplots(figsize=(10, 7))
    scatter = ax.scatter(x, y, c=df['popularity_score'], cmap='viridis', alpha=0.7, s=40)
    if coeffs is not None:
        ax.plot(line_x, line_y, color='black', linestyle='--', linewidth=1.5, label='Trend liniowy')
    plt.colorbar(scatter, ax=ax, label='Popularity score')
    ax.set_xlabel('Duration [s]')
    ax.set_ylabel('Deezer popularity score')
    ax.set_title('Korelacja czasu trwania utworu i popularności (Deezer)')
    ax.text(0.95, 0.02, f'Pearson r = {corr:.3f}', transform=ax.transAxes,
            ha='right', va='bottom', fontsize=10, bbox=dict(facecolor='white', alpha=0.7, edgecolor='gray'))
    if coeffs is not None:
        ax.legend()
    plt.tight_layout()
    path = OUTPUT_DIR / 'duration_vs_popularity.png'
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f'  Saved {path}')


def plot_engagement_ratio(df: pd.DataFrame) -> None:
    top = df.nlargest(20, 'lastfm_engagement_ratio').copy()
    fig, ax = plt.subplots(figsize=(12, 6))
    ax.barh(top['artist'][::-1], top['lastfm_engagement_ratio'][::-1], color=LASTFM_RED, alpha=0.85)
    ax.set_xlabel('Playcount / listeners (Last.fm)')
    ax.set_title('Top 20 artystów – engagement ratio Last.fm')
    plt.tight_layout()
    path = OUTPUT_DIR / 'engagement_ratio.png'
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f'  Saved {path}')


def plot_artist_detail(df: pd.DataFrame) -> None:
    top = df.head(15).copy()
    if 'bpm_avg' not in top.columns or top['bpm_avg'].sum() == 0:
        print('  Skipping artist_detail plot (no bpm data).')
        return
    fig, axes = plt.subplots(1, 2, figsize=(14, 6))

    axes[0].barh(top['artist'][::-1], top['bpm_avg'][::-1], color=DEEZER_GREEN)
    axes[0].set_xlabel('Średnie BPM')
    axes[0].set_title('Średnie BPM (Deezer) – top 15')

    axes[1].barh(top['artist'][::-1], top['nb_fan_avg'][::-1] / 1_000_000, color=DEEZER_GREEN)
    axes[1].set_xlabel('Fani Deezer (mln)')
    axes[1].set_title('Liczba fanów Deezer – top 15')

    plt.tight_layout()
    path = OUTPUT_DIR / 'artist_detail.png'
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f'  Saved {path}')


def save_viral_csv(df: pd.DataFrame) -> None:
    viral = df[df.get('is_viral_candidate', pd.Series(False, index=df.index)) == True]
    if viral.empty:
        print('  No viral candidates to save.')
        return
    cols = [c for c in [
        'artist', 'genre', 'deezer_popularity_avg', 'nb_fan_avg',
        'lastfm_artist_rank', 'lastfm_artist_listeners',
        'lastfm_engagement_ratio', 'cross_platform_score',
    ] if c in viral.columns]
    path = OUTPUT_DIR / 'viral_candidates_summary.csv'
    viral[cols].to_csv(path, index=False)
    print(f'  Saved {path} ({len(viral)} viral candidates)')


def create_plots() -> None:
    df = _load_df()
    deezer_df = _load_deezer_cleaned()
    plot_top_artists_score(df)
    plot_popularity_vs_listeners(df)
    plot_duration_vs_popularity(deezer_df)
    plot_engagement_ratio(df)
    plot_artist_detail(df)
    save_viral_csv(df)
    print(f'  All plots saved to {OUTPUT_DIR}/')


if __name__ == '__main__':
    create_plots()
