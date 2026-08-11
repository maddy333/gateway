# Makefile for GenAI Gateway

.PHONY: build up down lint format clean

build:
	docker-compose build

up:
	docker-compose up -d

down:
	docker-compose down

lint:
	pip install ruff && ruff check app/

format:
	ruff format app/

clean:
	rm -rf .pytest_cache .ruff_cache __pycache__ app/__pycache__
