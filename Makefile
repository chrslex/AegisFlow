COMPOSE ?= docker compose
POSTGRES_USER ?= aegis
POSTGRES_DB ?= aegisflow
POSTGRES_PASSWORD ?= aegis_secret
TEST_DATABASE_URL ?= postgres://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@localhost:5432/$(POSTGRES_DB)
TEST_REDIS_URL ?= redis://localhost:6379/15
AGENT_DIR := services/agent-py
AGENT_PYTHON ?= $(AGENT_DIR)/.venv/bin/python
LLM_PROVIDER ?= mock

KAFKA_TOPICS := tx.evaluation.requested tx.agent.completed tx.evaluation.dlq audit.immutable.log
MIGRATIONS := $(filter-out migrations/seed%,$(sort $(wildcard migrations/*.sql)))

.DEFAULT_GOAL := help

.PHONY: help up up-all down stop restart ps logs migrate topics seed agent-setup psql redis-cli test test-integration loadtest loadtest-full loadtest-cold

help: ## Show available make targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

up: ## Start infrastructure stack (postgres, redis, redpanda, prometheus)
	$(COMPOSE) up -d --wait

up-all: ## Start infrastructure and application services (--profile apps)
	LLM_PROVIDER=$(LLM_PROVIDER) $(COMPOSE) --profile apps up -d --build --wait

down: ## Stop all containers and remove volumes
	$(COMPOSE) --profile apps down -v --remove-orphans

stop: ## Stop containers without removing volumes
	$(COMPOSE) --profile apps stop

restart: ## Restart running infrastructure services
	$(COMPOSE) restart

ps: ## Show status of all services
	$(COMPOSE) --profile apps ps

logs: ## Tail logs from all services
	$(COMPOSE) --profile apps logs -f

migrate: ## Apply SQL migrations from migrations/ to PostgreSQL
	@if [ -z "$(MIGRATIONS)" ]; then \
		echo "No migration files found in migrations/."; \
		exit 0; \
	fi
	@echo "Waiting for PostgreSQL to accept connections..."
	@until $(COMPOSE) exec -T postgres pg_isready -U $(POSTGRES_USER) -d $(POSTGRES_DB) >/dev/null 2>&1; do \
		sleep 1; \
	done
	@for f in $(MIGRATIONS); do \
		echo "Applying $$f..."; \
		$(COMPOSE) exec -T postgres psql -v ON_ERROR_STOP=1 -U $(POSTGRES_USER) -d $(POSTGRES_DB) < "$$f"; \
	done
	@echo "Migrations complete."

topics: ## Create Kafka topics in Redpanda (idempotent)
	@echo "Creating Kafka topics..."
	@for topic in $(KAFKA_TOPICS); do \
		$(COMPOSE) exec -T redpanda rpk topic create "$$topic" --partitions 3 --replicas 1 || true; \
	done
	@$(COMPOSE) exec -T redpanda rpk topic list

agent-setup: ## Create the agent-py virtualenv (Python 3.12+) and install dependencies
	cd $(AGENT_DIR) && python3.12 -m venv .venv && .venv/bin/pip install -q -r requirements-dev.txt

seed: ## Seed sample MAS/BNM/HKMA AML regulatory rules into regulatory_rules (idempotent)
	@test -x $(AGENT_PYTHON) || { echo "Run 'make agent-setup' first."; exit 1; }
	cd $(AGENT_DIR) && DATABASE_URL=postgres://$(POSTGRES_USER):$(POSTGRES_PASSWORD)@localhost:5432/$(POSTGRES_DB) LLM_PROVIDER=$(LLM_PROVIDER) .venv/bin/python -m app.seed

psql: ## Open an interactive psql shell
	$(COMPOSE) exec postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)

redis-cli: ## Open an interactive redis-cli shell
	$(COMPOSE) exec redis redis-cli

test: ## Run Go unit tests and Python pytest suite
	@if [ -f services/gateway-go/go.mod ]; then \
		echo "Running Go tests..."; \
		cd services/gateway-go && LLM_PROVIDER=mock go test -v -race ./...; \
	else \
		echo "Skipping Go tests (services/gateway-go/go.mod not found)."; \
	fi
	@if [ -x $(AGENT_PYTHON) ]; then \
		echo "Running Python tests..."; \
		cd $(AGENT_DIR) && LLM_PROVIDER=mock .venv/bin/python -m pytest -q; \
	else \
		echo "Skipping Python tests (run 'make agent-setup' first)."; \
	fi

test-integration: ## Run Go and Python tests that need the running Postgres/Redis (isolated schemas/databases)
	cd services/gateway-go && TEST_DATABASE_URL=$(TEST_DATABASE_URL) LLM_PROVIDER=mock go test -race -count=1 ./...
	cd $(AGENT_DIR) && TEST_DATABASE_URL=$(TEST_DATABASE_URL) TEST_REDIS_URL=$(TEST_REDIS_URL) LLM_PROVIDER=mock .venv/bin/python -m pytest -q

loadtest: ## Run k6 load test against the stack (PROFILE=smoke|full; see README.md)
	k6 run -e PROFILE=$${PROFILE:-smoke} benchmarks/loadtest.k6.js

loadtest-full: ## Sustained load profile (idempotency + cache + e2e ramp to 200 VUs)
	k6 run -e PROFILE=full benchmarks/loadtest.k6.js

loadtest-cold: ## Smoke profile with an emptied semantic cache (cold-start measurement)
	docker exec aegisflow-postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -c "TRUNCATE llm_semantic_cache"
	k6 run -e PROFILE=$${PROFILE:-smoke} benchmarks/loadtest.k6.js
