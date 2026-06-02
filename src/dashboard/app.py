import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from pymongo import MongoClient
from src.spark_jobs.viral_regression import run_regression_pipeline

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
    scatter_df = filtered.copy()
    if 'lastfm_artist_playcount' in scatter_df.columns:
        scatter_df['lastfm_artist_playcount_size'] = scatter_df['lastfm_artist_playcount'].clip(lower=0)
    else:
        scatter_df['lastfm_artist_playcount_size'] = 0
    fig_scatter = px.scatter(
        scatter_df,
        x='deezer_popularity_avg',
        y='lastfm_artist_listeners',
        size='lastfm_artist_playcount_size',
        color='cross_platform_score',
        hover_name='artist',
        labels={
            'deezer_popularity_avg': 'Deezer popularity score avg',
            'lastfm_artist_listeners': 'Last.fm listeners',
            'lastfm_artist_playcount_size': 'Last.fm playcount',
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

# ============================================================
# ===  SEKCJA VIRAL REGRESSION  ==============================
# ============================================================
# Wklej ten blok na końcu src/dashboard/app.py
# (po sekcji Billboard, przed ewentualnymi innymi sekcjami)
#
# Wymaga:
#   from src.spark_jobs.viral_regression import run_regression_pipeline
# dodanego do importów na górze app.py
# ============================================================

st.divider()
st.header("🎯 Viral Score – predykcja ML")
st.caption(
    "Regresja liniowa (Spark MLlib) przewiduje `viral_score` na podstawie "
    "danych Deezer × Last.fm. Target: `log1p(listeners) × (1/rank) × log1p(fans)`"
)


@st.cache_data(ttl=120)
def load_predictions():
    db = get_db()
    col = db["viral_predictions"]
    if col.estimated_document_count() == 0:
        return pd.DataFrame()
    rows = list(col.find({}, {"_id": 0}))
    pred_df = pd.DataFrame(rows)
    numeric = [
        "viral_score", "predicted_viral_score",
        "cross_platform_score",
        "lastfm_artist_listeners", "lastfm_artist_rank",
        "nb_fan_avg", "deezer_popularity_avg",
        "bpm_avg", "duration_avg",
        "playcount_per_listener", "fan_density",
        "model_rmse", "model_r2", "model_best_regParam",
    ]
    for c in numeric:
        if c in pred_df.columns:
            pred_df[c] = pd.to_numeric(pred_df[c], errors="coerce")
    return pred_df


pred_df = load_predictions()

if pred_df.empty:
    st.info(
        "Brak predykcji. Uruchom model regresji:\n\n"
        "```bash\n"
        "docker compose run --rm app python -m src.spark_jobs.viral_regression\n"
        "```"
    )
else:
    # --- metryki modelu w nagłówku ---
    if "model_rmse" in pred_df.columns:
        m_rmse = pred_df["model_rmse"].iloc[0]
        m_r2   = pred_df["model_r2"].iloc[0]
        m_reg  = pred_df["model_best_regParam"].iloc[0]

        pm1, pm2, pm3, pm4 = st.columns(4)
        pm1.metric("Rekordy predykcji", len(pred_df))
        pm2.metric("RMSE (test set)", f"{m_rmse:.4f}")
        pm3.metric("R² (test set)",   f"{m_r2:.4f}")
        pm4.metric("Best regParam",   f"{m_reg}")

    st.divider()

    tab_pred_ranking, tab_pred_scatter, tab_pred_residuals, tab_pred_features = st.tabs([
        "Ranking viral score",
        "Predicted vs Actual",
        "Residuals",
        "Czynniki viralności",
    ])

    # ------------------------------------------------------------------
    with tab_pred_ranking:
        st.subheader("Artyści posortowani wg przewidywanego viral score")

        top_n = st.slider("Pokaż top N artystów", min_value=5, max_value=min(50, len(pred_df)), value=20, key="pred_top_n")

        ranking_pred = (
            pred_df
            .sort_values("predicted_viral_score", ascending=False)
            .head(top_n)
        )

        fig_pred_rank = go.Figure()
        fig_pred_rank.add_trace(go.Bar(
            x=ranking_pred["predicted_viral_score"],
            y=ranking_pred["artist"],
            orientation="h",
            name="Predicted viral score",
            marker_color="#00C7F2",
        ))
        if "viral_score" in ranking_pred.columns:
            fig_pred_rank.add_trace(go.Scatter(
                x=ranking_pred["viral_score"],
                y=ranking_pred["artist"],
                mode="markers",
                name="Actual viral score",
                marker=dict(color="#FF6B6B", size=8, symbol="diamond"),
            ))
        fig_pred_rank.update_layout(
            height=max(400, top_n * 22),
            xaxis_title="Viral Score",
            yaxis=dict(autorange="reversed"),
            legend=dict(orientation="h", y=1.05),
            margin=dict(l=160),
        )
        st.plotly_chart(fig_pred_rank, use_container_width=True)

        # tabela szczegółowa
        show_cols = [c for c in [
            "artist", "genre",
            "predicted_viral_score", "viral_score",
            "cross_platform_score", "is_viral_candidate",
            "lastfm_artist_listeners", "lastfm_artist_rank",
            "nb_fan_avg", "playcount_per_listener",
        ] if c in pred_df.columns]

        st.dataframe(
            ranking_pred[show_cols]
            .rename(columns={
                "predicted_viral_score": "Predicted",
                "viral_score":           "Actual",
                "cross_platform_score":  "Cross-plat. score",
                "is_viral_candidate":    "Viral?",
                "lastfm_artist_listeners": "Listeners",
                "lastfm_artist_rank":    "LFM rank",
                "nb_fan_avg":            "Fani Deezer",
                "playcount_per_listener": "Plays/listener",
            }),
            use_container_width=True,
            hide_index=True,
        )

    # ------------------------------------------------------------------
    with tab_pred_scatter:
        if "viral_score" in pred_df.columns and "predicted_viral_score" in pred_df.columns:
            st.subheader("Predicted vs Actual viral score")
            st.caption("Punkty leżące blisko czerwonej linii = dobra predykcja modelu.")

            v_min = float(pred_df[["viral_score", "predicted_viral_score"]].min().min())
            v_max = float(pred_df[["viral_score", "predicted_viral_score"]].max().max())

            fig_pva = go.Figure()
            # linia idealna (y=x)
            fig_pva.add_trace(go.Scatter(
                x=[v_min, v_max], y=[v_min, v_max],
                mode="lines",
                name="Idealna predykcja",
                line=dict(color="#FF6B6B", dash="dash", width=1.5),
            ))
            fig_pva.add_trace(go.Scatter(
                x=pred_df["viral_score"],
                y=pred_df["predicted_viral_score"],
                mode="markers",
                text=pred_df["artist"] if "artist" in pred_df.columns else None,
                hovertemplate="<b>%{text}</b><br>Actual: %{x:.3f}<br>Predicted: %{y:.3f}",
                marker=dict(
                    color=pred_df["cross_platform_score"] if "cross_platform_score" in pred_df.columns else "#00C7F2",
                    colorscale="Viridis",
                    size=8,
                    showscale=True,
                    colorbar=dict(title="Cross-plat.<br>score"),
                ),
                name="Artyści",
            ))
            fig_pva.update_layout(
                height=480,
                xaxis_title="Actual viral score",
                yaxis_title="Predicted viral score",
            )
            st.plotly_chart(fig_pva, use_container_width=True)
        else:
            st.info("Brak kolumn viral_score lub predicted_viral_score w predykcjach.")

    # ------------------------------------------------------------------
    with tab_pred_residuals:
        if "viral_score" in pred_df.columns and "predicted_viral_score" in pred_df.columns:
            st.subheader("Rozkład residuałów (actual − predicted)")
            st.caption(
                "Dobry model ma residuały skupione wokół 0 bez wyraźnego wzorca. "
                "Duże odchylenia wskazują artystów, których model nie potrafi dobrze wycenić."
            )

            pred_df["residual"] = pred_df["viral_score"] - pred_df["predicted_viral_score"]

            col_hist, col_scatter = st.columns(2)

            with col_hist:
                fig_hist = px.histogram(
                    pred_df, x="residual",
                    nbins=30,
                    color_discrete_sequence=["#00C7F2"],
                    labels={"residual": "Residual (actual − predicted)"},
                    title="Histogram residuałów",
                )
                fig_hist.add_vline(x=0, line_dash="dash", line_color="#FF6B6B")
                fig_hist.update_layout(height=360)
                st.plotly_chart(fig_hist, use_container_width=True)

            with col_scatter:
                fig_res_scatter = px.scatter(
                    pred_df,
                    x="predicted_viral_score",
                    y="residual",
                    hover_name="artist" if "artist" in pred_df.columns else None,
                    color_discrete_sequence=["#00C7F2"],
                    labels={
                        "predicted_viral_score": "Predicted viral score",
                        "residual": "Residual",
                    },
                    title="Residuals vs Predicted",
                )
                fig_res_scatter.add_hline(y=0, line_dash="dash", line_color="#FF6B6B")
                fig_res_scatter.update_layout(height=360)
                st.plotly_chart(fig_res_scatter, use_container_width=True)

            # top outlierzy
            st.subheader("Największe odchylenia – artyści zaskakujący model")
            outliers = (
                pred_df
                .assign(abs_residual=pred_df["residual"].abs())
                .sort_values("abs_residual", ascending=False)
                .head(10)
            )
            out_cols = [c for c in [
                "artist", "viral_score", "predicted_viral_score", "residual",
                "lastfm_artist_listeners", "cross_platform_score",
            ] if c in outliers.columns]
            st.dataframe(outliers[out_cols], use_container_width=True, hide_index=True)

    # ------------------------------------------------------------------
    with tab_pred_features:
        st.subheader("Co napędza viralność?")
        st.caption(
            "Korelacje Pearsona między featurami a `viral_score`. "
            "Im wyższa wartość bezwzględna, tym silniejszy związek z viralnością."
        )

        feature_cols = [c for c in [
            "deezer_popularity_avg", "deezer_popularity_max",
            "nb_fan_avg", "deezer_tracks_count",
            "bpm_avg", "duration_avg",
            "lastfm_artist_listeners", "lastfm_artist_rank",
            "lastfm_engagement_ratio", "lastfm_tracks_count",
            "cross_platform_score",
            "playcount_per_listener", "fan_density",
        ] if c in pred_df.columns and "viral_score" in pred_df.columns]

        if feature_cols:
            corr_data = []
            for fc in feature_cols:
                corr_val = pred_df[fc].corr(pred_df["viral_score"])
                corr_data.append({"feature": fc, "pearson_r": round(corr_val, 4)})

            corr_df = (
                pd.DataFrame(corr_data)
                .dropna()
                .sort_values("pearson_r", key=abs, ascending=False)
            )

            fig_corr = px.bar(
                corr_df,
                x="pearson_r",
                y="feature",
                orientation="h",
                color="pearson_r",
                color_continuous_scale="RdBu",
                color_continuous_midpoint=0,
                range_color=[-1, 1],
                labels={"pearson_r": "Korelacja Pearsona (r)", "feature": "Czynnik"},
                title="Korelacja czynników z viral_score",
            )
            fig_corr.update_layout(
                height=460,
                coloraxis_showscale=True,
                yaxis=dict(autorange="reversed"),
            )
            st.plotly_chart(fig_corr, use_container_width=True)

            st.dataframe(corr_df, use_container_width=True, hide_index=True)
        else:
            st.info("Za mało kolumn do obliczenia korelacji.")

    # --- przycisk do przetreniowania modelu z poziomu dashboardu ---
    st.divider()
    st.subheader("Retrenuj model")
    st.caption(
        "Uruchamia `src.spark_jobs.viral_regression` jako subprocess "
        "(Spark wymaga osobnego procesu JVM – nie może działać wewnątrz Streamlit)."
    )

    if st.button("▶ Uruchom viral_regression pipeline", type="primary"):
        import subprocess, re

        log_box   = st.empty()          # na żywy podgląd logów
        log_lines = []

        # regex do wyciągania metryk z output
        _re_rmse = re.compile(r"\[Regression\] RMSE\s*:\s*([\d.]+)")
        _re_r2   = re.compile(r"\[Regression\] R²\s*:\s*([\d.]+)")
        _re_mae  = re.compile(r"\[Regression\] MAE\s*:\s*([\d.]+)")

        rmse_val = mae_val = r2_val = None

        with st.spinner("Spark pipeline w toku... (1–3 min)"):
            proc = subprocess.Popen(
                ["python", "-m", "src.spark_jobs.viral_regression"],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,   # stderr → razem z stdout
                text=True,
                bufsize=1,                  # line-buffered
            )

            for line in proc.stdout:
                line = line.rstrip()

                # pokaż tylko linie z [Regression] żeby nie zalewać ekranu Spark WARN
                if "[Regression]" in line or "ERROR" in line.upper():
                    log_lines.append(line)
                    log_box.code("\n".join(log_lines[-30:]), language="text")

                # wyciągnij metryki na bieżąco
                m = _re_rmse.search(line)
                if m: rmse_val = float(m.group(1))
                m = _re_r2.search(line)
                if m: r2_val = float(m.group(1))
                m = _re_mae.search(line)
                if m: mae_val = float(m.group(1))

            proc.wait()

        if proc.returncode == 0:
            st.success(
                f"✅ Model wytrenowany!  "
                f"RMSE={rmse_val}  |  R²={r2_val}  |  MAE={mae_val}"
            )
            st.cache_data.clear()
            st.rerun()
        else:
            st.error(
                f"❌ Pipeline zakończył się błędem (kod {proc.returncode}). "
                "Sprawdź logi powyżej."
            )
