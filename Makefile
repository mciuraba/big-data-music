up:
	docker compose up -d --build

pipeline:
	docker compose exec dashboard python src/run_pipeline.py

reddit:
	docker compose exec dashboard python scripts/collect_reddit_title_mentions.py

pipeline-reddit:
	docker compose exec dashboard python scripts/run_pipeline_with_reddit.py

trending:
	docker compose exec dashboard python scripts/run_reddit_trending_24h.py

trending-test:
	docker compose exec dashboard python scripts/run_reddit_trending_24h.py --limit-subreddits 10 --days-back 7 --n-artists 500

down:
	docker compose down
