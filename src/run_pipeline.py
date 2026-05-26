from __future__ import annotations

from src.collectors.deezer_collector import collect_deezer
from src.collectors.lastfm_collector import collect_lastfm
from src.spark_jobs.etl_and_analysis import run_etl_and_analysis
from src.visualization.plot_results import create_all_plots


def main() -> None:
    print("=== Music Trends Pipeline ===")
    print("1/4 Collecting Deezer data...")
    collect_deezer()

    print("2/4 Collecting Last.fm data...")
    collect_lastfm()

    print("3/4 Running Spark ETL and analysis...")
    run_etl_and_analysis()

    print("4/4 Creating plots...")
    create_all_plots()

    print("Done. Check output/ and data/processed/.")


if __name__ == "__main__":
    main()
