.PHONY: up down test lint chaos
up:    ; docker compose up --build -d
down:  ; docker compose down -v
test:  ; pytest -q
lint:  ; ruff check src tests
chaos: ; python chaos/duplicate_storm.py
