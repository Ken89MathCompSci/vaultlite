.PHONY: up down test lint chaos load
up:    ; docker compose up --build -d
down:  ; docker compose down -v
test:  ; pytest -q
lint:  ; ruff check src tests bench
chaos: ; python chaos/duplicate_storm.py
load:  ; python bench/loadtest.py --rate 120 --duration 60 --db postgresql://postgres:vault@localhost:5432/vault --json bench/last-run.json
