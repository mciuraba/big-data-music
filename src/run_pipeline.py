from src.collectors.deezer_collector import collect_deezer_data
from src.collectors.lastfm_collector import collect_lastfm_data
from src.collectors.billboard_collector import collect_billboard_data
from src.spark_jobs.etl_and_analysis import run_spark_pipeline
from src.visualization.plot_results import create_plots
from src.visualization.billboard_plots import create_billboard_plots


def main() -> None:
    print('1/5 Collecting Deezer API data into MongoDB raw collections...')
    collect_deezer_data(reset=True)

    print('2/5 Collecting Last.fm API data into MongoDB raw collections...')
    collect_lastfm_data(reset=False, use_deezer_artists=True)

    print('3/5 Running Apache Spark ETL and analytics, then writing results to MongoDB...')
    run_spark_pipeline()

    print('4/5 Creating plots from MongoDB analytics_results...')
    create_plots()

    # Billboard: dane historyczne – pobierane tylko raz (reset=False domyślnie)
    print('5/5 Collecting & plotting Billboard Hot 100 historical data...')
    collect_billboard_data(reset=False)
    create_billboard_plots()

    print('Done. Check MongoDB collections and files in output/.')


if __name__ == '__main__':
    main()
