.PHONY: build up run down clean logs shell pipeline reddit pipeline-reddit trending trending-test

build:
	docker compose build

up:
	docker compose up -d mongodb

pipeline:
	docker compose run --rm app

reddit:
	docker compose exec dashboard python scripts/collect_reddit_title_mentions.py

pipeline-reddit:
	docker compose exec dashboard python scripts/run_pipeline_with_reddit.py

trending:
	docker compose exec dashboard python scripts/run_reddit_trending_24h.py

trending-test:
	docker compose exec dashboard python scripts/run_reddit_trending_24h.py --limit-subreddits 10 --days-back 7 --n-artists 500

run:
	docker compose run --rm app

logs:
	docker compose logs -f app

shell:
	docker compose run --rm app bash

down:
	docker compose down

clean:
	docker compose down -v
