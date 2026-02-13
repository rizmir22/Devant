# WSO2 Micro Integrator CLI Workflow - Consumer
# Usage:
#   make init    - Download and setup WSO2 MI 4.5.0 (one-time)
#   make dev     - Build and hot-deploy (fast iteration)
#   make start   - Start MI in foreground
#   make stop    - Stop MI
#   make logs    - Tail MI logs
#   make clean   - Clean build artifacts

# Configuration
MI_VERSION := 4.5.0
MI_HOME := ../wso2mi-$(MI_VERSION)
MI_DOWNLOAD_URL := https://github.com/wso2/micro-integrator/releases/download/v$(MI_VERSION)/wso2mi-$(MI_VERSION).zip
CAR_FILE := target/sn-helix-consumer_1.0.0.car
CARBONAPPS_DIR := $(MI_HOME)/repository/deployment/server/carbonapps
DROPINS_DIR := $(MI_HOME)/dropins

# Colors for output
GREEN := \033[0;32m
YELLOW := \033[0;33m
NC := \033[0m # No Color

.PHONY: init dev start stop logs clean help docker-build docker-run docker docker-logs

help:
	@echo "WSO2 Micro Integrator CLI Workflow - Consumer"
	@echo ""
	@echo "Usage:"
	@echo "  make init      - Download and setup WSO2 MI $(MI_VERSION) (one-time)"
	@echo "  make dev       - Build and hot-deploy (fast iteration)"
	@echo "  make start     - Start MI in foreground"
	@echo "  make stop      - Stop MI"
	@echo "  make logs      - Tail MI logs"
	@echo "  make clean     - Clean build artifacts"
	@echo ""
	@echo "Docker commands:"
	@echo "  make docker       - Build and run Docker container"
	@echo "  make docker-build - Build Docker image"
	@echo "  make docker-run   - Run in Docker container"
	@echo "  make docker-logs  - View container logs"

# Download and setup WSO2 MI (one-time)
init:
	@echo "$(GREEN)Setting up WSO2 Micro Integrator $(MI_VERSION)...$(NC)"
	@if [ -d "$(MI_HOME)" ]; then \
		echo "$(YELLOW)WSO2 MI already exists at $(MI_HOME)$(NC)"; \
	else \
		echo "Downloading WSO2 MI $(MI_VERSION)..."; \
		cd .. && curl -L -o wso2mi-$(MI_VERSION).zip $(MI_DOWNLOAD_URL); \
		echo "Extracting..."; \
		cd .. && unzip -q wso2mi-$(MI_VERSION).zip; \
		rm -f ../wso2mi-$(MI_VERSION).zip; \
		echo "$(GREEN)WSO2 MI installed at $(MI_HOME)$(NC)"; \
	fi
	@mkdir -p $(DROPINS_DIR)
	@echo "$(GREEN)Setup complete!$(NC)"

# Build and hot-deploy (fast iteration)
dev: build deploy
	@echo "$(GREEN)Build and deploy complete!$(NC)"

build:
	@echo "$(GREEN)Building CAR file...$(NC)"
	mvn clean package -DskipTests

deploy:
	@echo "$(GREEN)Deploying to WSO2 MI...$(NC)"
	@if [ ! -d "$(MI_HOME)" ]; then \
		echo "$(YELLOW)Error: WSO2 MI not found. Run 'make init' first.$(NC)"; \
		exit 1; \
	fi
	@mkdir -p $(CARBONAPPS_DIR)
	cp $(CAR_FILE) $(CARBONAPPS_DIR)/
	@if [ -d "deployment/libs" ]; then \
		cp deployment/libs/*.zip $(DROPINS_DIR)/ 2>/dev/null || true; \
	fi
	@echo "$(GREEN)Deployed! MI will hot-reload the artifacts.$(NC)"

# Start MI in foreground
start:
	@echo "$(GREEN)Starting WSO2 Micro Integrator...$(NC)"
	@if [ ! -d "$(MI_HOME)" ]; then \
		echo "$(YELLOW)Error: WSO2 MI not found. Run 'make init' first.$(NC)"; \
		exit 1; \
	fi
	$(MI_HOME)/bin/micro-integrator.sh

# Stop MI
stop:
	@echo "$(GREEN)Stopping WSO2 Micro Integrator...$(NC)"
	$(MI_HOME)/bin/micro-integrator.sh stop

# Tail MI logs
logs:
	@if [ ! -d "$(MI_HOME)" ]; then \
		echo "$(YELLOW)Error: WSO2 MI not found. Run 'make init' first.$(NC)"; \
		exit 1; \
	fi
	tail -f $(MI_HOME)/repository/logs/wso2carbon.log

# Clean build artifacts
clean:
	@echo "$(GREEN)Cleaning build artifacts...$(NC)"
	mvn clean
	@echo "$(GREEN)Clean complete!$(NC)"

# Docker commands
docker: docker-build docker-run

docker-build:
	@echo "$(GREEN)Building Docker image...$(NC)"
	mvn clean package -Pdocker

# Environment variables
KAFKA_TOPIC ?= sn-helix-dev-topic-01
KAFKA_BOOTSTRAP_SERVERS ?= kafka-930-choreo.i.aivencloud.com:17307
KAFKA_GROUP_ID ?= sn-helix-dev-consumer-group
KAFKA_RETRY_15M_TOPIC ?= $(KAFKA_TOPIC)-retry-15m
KAFKA_RETRY_30M_TOPIC ?= $(KAFKA_TOPIC)-retry-30m
KAFKA_DLQ_TOPIC ?= $(KAFKA_TOPIC)-dlq
KAFKA_RETRY_15M_GROUP_ID ?= $(KAFKA_GROUP_ID)-retry-15m
KAFKA_RETRY_30M_GROUP_ID ?= $(KAFKA_GROUP_ID)-retry-30m

# ServiceNow environment variables
SN_BASE_URL ?= https://0aea-94-204-4-27.ngrok-free.app/api/now/table/incident
SN_USERNAME ?= wso_snow.Integration
SN_PASSWORD ?= 'asasas'
SN_CLIENT_ID ?= 5977225d06704e1e953a9f38e12c3c07
SN_CLIENT_SECRET ?= REL3^0piuU
# SN_TOKEN_URL ?= https://kuwaittowersdev.service-now.com/oauth_token.do
SN_TOKEN_URL ?= https://0aea-94-204-4-27.ngrok-free.app/oauth_token.do

# Helix/Remedy environment variables
HELIX_BASE_URL ?= https://helix-dev-is.kw.zain.com
HELIX_USERNAME ?= ihs_user
HELIX_PASSWORD ?= P@ssw0rd

docker-run:
	@echo "$(GREEN)Running consumer in Docker container...$(NC)"
	@echo "$(YELLOW)Kafka topic: $(KAFKA_TOPIC)$(NC)"
	@echo "$(YELLOW)ServiceNow URL: $(SN_BASE_URL)$(NC)"
	rm -rf dropins-local/*
	cp -r dropins/* dropins-local/
	docker run -it --rm \
		-p 8291:8290 \
		-p 8254:8253 \
		-p 9165:9164 \
		-e KAFKA_TOPIC_NAME=$(KAFKA_TOPIC) \
		-e KAFKA_BOOTSTRAP_SERVERS=$(KAFKA_BOOTSTRAP_SERVERS) \
		-e KAFKA_GROUP_ID=$(KAFKA_GROUP_ID) \
		-e KAFKA_RETRY_15M_TOPIC=$(KAFKA_RETRY_15M_TOPIC) \
		-e KAFKA_RETRY_30M_TOPIC=$(KAFKA_RETRY_30M_TOPIC) \
		-e KAFKA_DLQ_TOPIC=$(KAFKA_DLQ_TOPIC) \
		-e KAFKA_RETRY_15M_GROUP_ID=$(KAFKA_RETRY_15M_GROUP_ID) \
		-e KAFKA_RETRY_30M_GROUP_ID=$(KAFKA_RETRY_30M_GROUP_ID) \
		-e SN_BASE_URL=$(SN_BASE_URL) \
		-e SN_USERNAME=$(SN_USERNAME) \
		-e SN_PASSWORD=$(SN_PASSWORD) \
		-e SN_CLIENT_ID=$(SN_CLIENT_ID) \
		-e SN_CLIENT_SECRET=$(SN_CLIENT_SECRET) \
		-e SN_TOKEN_URL=$(SN_TOKEN_URL) \
		-e HELIX_BASE_URL=$(HELIX_BASE_URL) \
		-e HELIX_USERNAME=$(HELIX_USERNAME) \
		-e HELIX_PASSWORD=$(HELIX_PASSWORD) \
		-v /Users/nihil/Desktop/adfolks/IHS/Ws02/sn-helix-consumer/dropins-local:/home/wso2carbon/wso2mi-4.5.0/dropins \
		-v /Users/nihil/Desktop/adfolks/IHS/Ws02/sn-helix-consumer/libs:/home/wso2carbon/wso2mi-4.5.0/lib \
		sn-helix-consumer:1.0.0

docker-logs:
	@echo "$(GREEN)Viewing container logs...$(NC)"
	docker logs -f $$(docker ps -q --filter ancestor=sn-helix-consumer:1.0.0)
