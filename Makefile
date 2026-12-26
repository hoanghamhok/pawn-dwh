.PHONY: up down test lint day logs psql

up:            ## build and start everything
	docker compose up -d --build

down:          ## stop, keeping the data
	docker compose down

test:          ## run the tests against a local PostgreSQL
	python -m pytest

lint:
	ruff check .

day:           ## load one day by hand: make day DATE=2026-12-05
	docker compose exec airflow /opt/venv/bin/python -m pipeline run --from $(DATE) --to $(DATE)

logs:
	docker compose logs -f airflow

psql:          ## open the warehouse
	docker compose exec postgres psql -U pawn dwh
