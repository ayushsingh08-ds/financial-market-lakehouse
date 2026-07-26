# ==============================================================================
# FINANCIAL MARKET LAKEHOUSE MAKEFILE
# ==============================================================================
# Simple, beginner-friendly commands to manage containers, testing, and data tasks.
# ==============================================================================

.PHONY: help up down test lint backfill daily

help: ## Show available commands
	@echo "Available commands:"
	@echo "  make up       - Start all Docker containers in background mode"
	@echo "  make down     - Stop and remove all running Docker containers"
	@echo "  make test     - Run unit and integration tests using pytest"
	@echo "  make lint     - Run code linting using flake8"
	@echo "  make backfill - Execute historical market data backfill job"
	@echo "  make daily    - Execute incremental daily market data ingestion"

up: ## Start local infrastructure (Airflow, MinIO, DuckDB, Prometheus, Grafana)
	docker compose up -d

down: ## Stop local infrastructure containers
	docker compose down

test: ## Run tests
	python -m pytest

lint: ## Check code formatting and style
	flake8 src tests

backfill: ## Run historical market data backfill
	python -m src.ingestion.yfinance_backfill

daily: ## Run incremental daily market data ingestion
	python -m src.ingestion.alpha_vantage_incremental
