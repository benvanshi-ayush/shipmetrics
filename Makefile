SHELL := cmd.exe
PYTHON := .venv/Scripts/python.exe
PYTEST := .venv/Scripts/pytest.exe
DBT := .venv/Scripts/dbt.exe

.PHONY: help setup up down ui-up ui-down ps logs test dbt-build dbt-test clean

help:
	@echo ShipMetrics targets:
	@echo   make setup      - Create Python .venv, install pinned deps, init .env if missing
	@echo   make up         - Build and start Postgres + Airflow services
	@echo   make ui-up      - Also start Metabase dashboard container (ui profile)
	@echo   make down       - Stop all services
	@echo   make ps         - Show container status
	@echo   make test       - Run pytest suite
	@echo   make dbt-build  - Run dbt deps, seed/run, and tests
	@echo   make clean      - Remove caches and temporary build artifacts

setup:
	@if not exist .env copy .env.example .env
	@if not exist .venv "C:\Program Files\Python313\python.exe" -m venv .venv
	$(PYTHON) -m pip install --upgrade pip
	$(PYTHON) -m pip install -r requirements.txt

up:
	docker compose up -d --build

ui-up:
	docker compose --profile ui up -d --build

ui-down:
	docker compose --profile ui stop metabase

down:
	docker compose --profile ui down

ps:
	docker compose --profile ui ps

logs:
	docker compose logs -f --tail=100

test:
	$(PYTEST)

dbt-build:
	cd dbt && ..\$(DBT) build --profiles-dir .

clean:
	@if exist .pytest_cache rmdir /s /q .pytest_cache
	@if exist dbt\target rmdir /s /q dbt\target
	@if exist dbt\logs rmdir /s /q dbt\logs
