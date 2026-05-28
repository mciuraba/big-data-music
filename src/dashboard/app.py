import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient

MONGO_URI = os.getenv('MONGO_URI', 'mongodb://localhost:27017')
MONGO_DB = os.getenv('MONGO_DB', 'music_trends')

BASE_DIR = Path(__file__).resolve().parents[2]
DATA_OUTPUT_DIR = BASE_DIR / 'data' / 'output'
RAW_DIR = BASE_DIR / 'data' / 'raw'

st.set_page_config(page_title='Music Trends Dashboard', layout='wide')

st.markdown("""
<style>
    .stMetric { background: #16213e; border-radius: 8px; padding: 12px; }
    h1 { color: #00C7F2; }
</style>
""", unsafe_allow_html=True)


@st.cache_resource
def get_db():
    return MongoClient(MONGO_URI)[MONGO_DB]


@st.cache_data(ttl=30)
def load_data():
    db = get_db()
    rows = list(db.analytics_results.find({}, {'_id': 0}))
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    numeric_cols = [
        'deezer_popularity_avg', 'deezer_popularity_max', 'nb_fan_avg',
        'lastfm_artist_rank', 'lastfm_artist_listeners', 'lastfm_artist_playcount',
        'lastfm_top_tracks_listeners', 'lastfm_top_tracks_playcount',
        'lastfm_engagement_ratio', 'cross_platform_score',
        'deezer_tracks_count', 'lastfm_tracks_count',
        'bpm_avg', 'duration_avg',
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0)
    df = df.sort_values(['cross_platform_score', 'artist'], ascending=[False, True])
    return df


st.title('Music Trends Dashboard')
st.caption('Analiza trendów muzycznych: Deezer × Last.fm × Reddit')

df = load_data()

if df.empty:
    st.error('Brak danych w bazie. Uruchom najpierw pipeline: `docker compose run --rm app`')
    st.stop()

viral_artists = df[df.get('is_viral_candidate', pd.Series(False, index=df.index)) == True]['artist'].nunique()
top_score = df['cross_platform_score'].max()
total_artists = df['artist'].nunique()
total_tracks = int(df['deezer_tracks_count'].sum())

k1, k2, k3, k4 = st.columns(4)
k1.metric('Artyści', total_artists)
k2.metric('Viral Candidates', viral_artists)
k3.metric('Utwory Deezer', total_tracks)
k4.metric('Max cross-platform score', f'{top_score:.3f}')

st.divider()

with st.sidebar:
    st.header('Filtry')
    artists = sorted(df['artist'].unique())
    selected_artists = st.multiselect('Wybierz artystów', artists, default=artists[:5])
    show_viral_only = st.checkbox('Tylko viral candidates', value=False)

if not selected_artists:
    st.info('Wybierz co najmniej jednego artystę w panelu bocznym.')
    st.stop()

filtered = df[df['artist'].isin(selected_artists)]
if show_viral_only:
    filtered = filtered[filtered.get('is_viral_candidate', pd.Series(False, index=filtered.index)) == True]

st.subheader('Porównanie Deezer × Last.fm')

tab_score, tab_scatter, tab_lastfm, tab_deezer = st.tabs([
    'Cross-platform score',
    'Deezer vs Last.fm',
    'Last.fm metryki',
    'Deezer metryki',
])

with tab_score:
    fig_score = px.bar(
        filtered.sort_values('cross_platform_score', ascending=False),
        x='artist',
        y='cross_platform_score',
        color='is_viral_candidate',
        labels={
            'artist': 'Artysta',
            'cross_platform_score': 'Cross-platform score',
            'is_viral_candidate': 'Viral candidate',
        },
        color_discrete_map={True: '#00C7F2', False: '#6C757D'},
    )
    fig_score.update_layout(height=420, xaxis_title='')
    st.plotly_chart(fig_score, use_container_width=True)

with tab_scatter:
    fig_scatter = px.scatter(
        filtered,
        x='deezer_popularity_avg',
        y='lastfm_artist_listeners',
        size='lastfm_artist_playcount',
        color='cross_platform_score',
        hover_name='artist',
        labels={
            'deezer_popularity_avg': 'Deezer popularity score avg',
            'lastfm_artist_listeners': 'Last.fm listeners',
            'lastfm_artist_playcount': 'Last.fm playcount',
            'cross_platform_score': 'Score',
        },
        color_continuous_scale='Viridis',
    )
    fig_scatter.update_layout(height=460)
    st.plotly_chart(fig_scatter, use_container_width=True)

with tab_lastfm:
    fig_listeners = px.bar(
        filtered.sort_values('lastfm_artist_listeners', ascending=False),
        x='artist',
        y='lastfm_artist_listeners',
        color='lastfm_artist_rank',
        labels={
            'artist': 'Artysta',
            'lastfm_artist_listeners': 'Last.fm listeners',
            'lastfm_artist_rank': 'Last.fm rank',
        },
        color_continuous_scale='Reds_r',
    )
    fig_listeners.update_layout(height=420, xaxis_title='')
    st.plotly_chart(fig_listeners, use_container_width=True)

with tab_deezer:
    col_bpm, col_fans = st.columns(2)
    with col_bpm:
        fig_bpm = px.bar(
            filtered.sort_values('bpm_avg', ascending=False),
            x='artist', y='bpm_avg',
            labels={'artist': 'Artysta', 'bpm_avg': 'Średnie BPM'},
            color_discrete_sequence=['#00C7F2'],
        )
        fig_bpm.update_layout(height=350, xaxis_title='')
        st.plotly_chart(fig_bpm, use_container_width=True)
    with col_fans:
        fig_fans = px.bar(
            filtered.sort_values('nb_fan_avg', ascending=False),
            x='artist', y='nb_fan_avg',
            labels={'artist': 'Artysta', 'nb_fan_avg': 'Fani Deezer'},
            color_discrete_sequence=['#00C7F2'],
        )
        fig_fans.update_layout(height=350, xaxis_title='')
        st.plotly_chart(fig_fans, use_container_width=True)

st.divider()

st.subheader('Ranking artystów')

ranking_cols = [c for c in [
    'artist', 'genre', 'deezer_popularity_avg', 'nb_fan_avg',
    'lastfm_artist_rank', 'lastfm_artist_listeners', 'lastfm_artist_playcount',
    'lastfm_engagement_ratio', 'cross_platform_score', 'is_viral_candidate',
] if c in df.columns]

ranking_df = (
    df[ranking_cols]
    .sort_values('cross_platform_score', ascending=False)
    .rename(columns={
        'artist': 'Artysta',
        'genre': 'Gatunek',
        'deezer_popularity_avg': 'Deezer popularity',
        'nb_fan_avg': 'Fani Deezer',
        'lastfm_artist_rank': 'Last.fm rank',
        'lastfm_artist_listeners': 'Last.fm listeners',
        'lastfm_artist_playcount': 'Last.fm playcount',
        'lastfm_engagement_ratio': 'Playcount/listener',
        'cross_platform_score': 'Score',
        'is_viral_candidate': 'Viral candidate',
    })
)

st.dataframe(ranking_df, use_container_width=True, hide_index=True)

# ============================================================
# ===  SEKCJA REDDIT TRENDING  ===============================
# ============================================================

st.divider()
st.header('Reddit Trending – ranking artystów 24h')
st.caption('Dane z Reddit: wzmianki artystów w tytułach postów z ostatnich 24h.')

reddit_trending_path = DATA_OUTPUT_DIR / 'reddit_artist_ranking_24h.csv'
if reddit_trending_path.exists():
    reddit_df = pd.read_csv(reddit_trending_path)
    if not reddit_df.empty:
        rt1, rt2 = st.columns(2)
        rt1.metric('Artystów w rankingu', len(reddit_df))
        score_col = next((c for c in ['score', 'total_score', 'mentions'] if c in reddit_df.columns), None)
        if score_col:
            rt2.metric('Top score', f"{reddit_df[score_col].max():.0f}")

        artist_col = next((c for c in ['artist', 'name'] if c in reddit_df.columns), reddit_df.columns[0])
        if score_col and artist_col:
            fig_reddit = px.bar(
                reddit_df.head(20).sort_values(score_col, ascending=True),
                x=score_col,
                y=artist_col,
                orientation='h',
                color=score_col,
                color_continuous_scale='Oranges',
                labels={score_col: 'Score', artist_col: 'Artysta'},
                title='Top 20 artystów – Reddit trending score (ostatnie 24h)',
            )
            fig_reddit.update_layout(height=500, coloraxis_showscale=False)
            st.plotly_chart(fig_reddit, use_container_width=True)

        st.dataframe(reddit_df, use_container_width=True, hide_index=True)
    else:
        st.info('Plik Reddit trending jest pusty.')
else:
    st.info('Brak danych Reddit trending. Uruchom: `python scripts/run_reddit_trending_24h.py`')

reddit_mentions_path = RAW_DIR / 'reddit_artist_title_mentions_monthly.csv'
if reddit_mentions_path.exists():
    st.subheader('Reddit – wzmianki miesięczne')
    mentions_df = pd.read_csv(reddit_mentions_path)
    st.dataframe(mentions_df, use_container_width=True, hide_index=True)

# ============================================================
# ===  SEKCJA BILLBOARD HOT 100  =============================
# ============================================================

st.divider()
st.header('Billboard Hot 100 – analiza historyczna (1958–dziś)')
st.caption('Dane niezależne od Deezer/Last.fm — pełna historia chartu.')


@st.cache_data(ttl=3600)
def load_billboard():
    db = get_db()
    col = db["billboard_raw"]
    if col.estimated_document_count() == 0:
        return None, None, None, None, None

    pipeline_rotation = [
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
    rotation = pd.DataFrame(list(col.aggregate(pipeline_rotation, allowDiskUse=True)))
    if not rotation.empty:
        rotation = rotation.rename(columns={"_id": "year"})

    pipeline_num1 = [
        {"$match": {"this_week": 1}},
        {"$group": {"_id": "$artist", "weeks_at_1": {"$sum": 1}}},
        {"$sort": {"weeks_at_1": -1}},
        {"$limit": 20},
    ]
    num1 = pd.DataFrame(list(col.aggregate(pipeline_num1)))
    if not num1.empty:
        num1 = num1.rename(columns={"_id": "artist"})

    pipeline_season = [
        {"$match": {"peak_position": 1}},
        {"$group": {"_id": "$month", "count": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ]
    season = pd.DataFrame(list(col.aggregate(pipeline_season)))
    if not season.empty:
        season = season.rename(columns={"_id": "month"})
        MONTHS = ["Sty", "Lut", "Mar", "Kwi", "Maj", "Cze",
                  "Lip", "Sie", "Wrz", "Paz", "Lis", "Gru"]
        season["month_name"] = season["month"].apply(lambda m: MONTHS[m - 1] if 1 <= m <= 12 else str(m))

    pipeline_longevity = [
        {"$match": {"this_week": {"$lte": 10}}},
        {"$group": {
            "_id": {"artist": "$artist", "decade": "$decade"},
            "weeks": {"$sum": 1},
        }},
        {"$sort": {"_id.decade": 1, "weeks": -1}},
    ]
    long_rows = list(col.aggregate(pipeline_longevity, allowDiskUse=True))
    longevity_top = {}
    for r in long_rows:
        d = r["_id"]["decade"]
        if d not in longevity_top:
            longevity_top[d] = []
        if len(longevity_top[d]) < 5:
            longevity_top[d].append({"artist": r["_id"]["artist"], "weeks": r["weeks"], "decade": d})
    longevity_df = pd.DataFrame([item for lst in longevity_top.values() for item in lst])

    total_artists_count = len(col.distinct("artist"))
    year_min = int(rotation["year"].min()) if not rotation.empty else 0
    year_max = int(rotation["year"].max()) if not rotation.empty else 0

    meta = {
        "total_artists": total_artists_count,
        "year_min": year_min,
        "year_max": year_max,
    }

    return rotation, num1, season, longevity_df, meta


bb_rotation, bb_num1, bb_season, bb_longevity, bb_meta = load_billboard()

if bb_rotation is None:
    st.warning("Brak danych Billboard. Uruchom kolektor: `python -m src.collectors.billboard_collector`")
else:
    total_dates = bb_rotation["year"].nunique() if bb_rotation is not None and not bb_rotation.empty else 0
    bk1, bk2, bk3 = st.columns(3)
    bk1.metric("Lata na liscie", f"{bb_rotation['year'].min() if not bb_rotation.empty else '-'}-{bb_rotation['year'].max() if not bb_rotation.empty else '-'}")
    bk2.metric("Lat danych", total_dates)
    bk3.metric("Unikalnych artystow (all-time)", bb_meta["total_artists"] if bb_meta else "-")

    st.divider()

    tab_bb_rotation, tab_bb_num1, tab_bb_season, tab_bb_longevity = st.tabs([
        "Rotacja chartu",
        "Dominacja #1",
        "Sezonowosc",
        "Top 10 per dekada",
    ])

    with tab_bb_rotation:
        if bb_rotation is not None and not bb_rotation.empty:
            fig_rot = go.Figure()
            fig_rot.add_trace(go.Scatter(
                x=bb_rotation["year"], y=bb_rotation["avg_weeks"],
                mode="lines", fill="tozeroy",
                name="Zywotnosc piosenki (sr. liczba tygodni)",
                line=dict(color="#00C7F2", width=2),
                fillcolor="rgba(0,199,242,0.12)",
            ))
            fig_rot.add_trace(go.Bar(
                x=bb_rotation["year"], y=bb_rotation["unique_songs"],
                name="Roczna rotacja (liczba utworow)",
                marker_color="rgba(255,107,107,0.35)",
                yaxis="y2",
            ))
            fig_rot.update_layout(
                title="Zastoj czy dynamika? Jak dlugo piosenki utrzymuja sie na liscie Billboardu",
                yaxis=dict(title="Zywotnosc piosenki (sr. liczba tygodni)"),
                yaxis2=dict(title="Roczna rotacja (liczba utworow)", overlaying="y", side="right"),
                legend=dict(orientation="h", y=1.08),
                height=460,
                xaxis_title="Rok",
            )
            st.plotly_chart(fig_rot, use_container_width=True)

    with tab_bb_num1:
        if bb_num1 is not None and not bb_num1.empty:
            fig_n1 = px.bar(
                bb_num1.head(15).sort_values("weeks_at_1"),
                x="weeks_at_1", y="artist",
                orientation="h",
                color="weeks_at_1",
                color_continuous_scale="Turbo",
                labels={"weeks_at_1": "Tygodnie na #1", "artist": "Artysta"},
                title="All-time: artysci z najwieksza liczba tygodni na pozycji #1",
            )
            fig_n1.update_layout(height=500, showlegend=False, coloraxis_showscale=False)
            st.plotly_chart(fig_n1, use_container_width=True)

    with tab_bb_season:
        if bb_season is not None and not bb_season.empty:
            fig_sea = px.bar(
                bb_season,
                x="month_name", y="count",
                color="count",
                color_continuous_scale="Blues",
                labels={"month_name": "Miesiac", "count": "Liczba #1 hitow"},
                title="Sezonowosc: liczba piosenek osiagajacych #1 per miesiac (all-time)",
            )
            fig_sea.update_layout(height=400, coloraxis_showscale=False)
            st.plotly_chart(fig_sea, use_container_width=True)

    with tab_bb_longevity:
        if bb_longevity is not None and not bb_longevity.empty:
            decades_available = sorted(bb_longevity["decade"].unique())
            selected_decade = st.select_slider(
                "Wybierz dekade",
                options=decades_available,
                value=decades_available[-1],
                format_func=lambda d: f"{d}s",
            )
            decade_data = bb_longevity[bb_longevity["decade"] == selected_decade].sort_values("weeks", ascending=True)
            fig_long = px.bar(
                decade_data,
                x="weeks", y="artist",
                orientation="h",
                color="weeks",
                color_continuous_scale="Viridis",
                labels={"weeks": "Tygodnie w Top 10", "artist": "Artysta"},
                title=f"Top 5 artystow w Top 10 – dekada {selected_decade}s",
            )
            fig_long.update_layout(height=360, coloraxis_showscale=False)
            st.plotly_chart(fig_long, use_container_width=True)
