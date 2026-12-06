.PHONY: help test test-integration build clean install lint fmt

# متغیرها
GO := go
GOFLAGS := -v
BINARY_NAME := outbox-example

help: ## نمایش راهنما
	@echo "دستورات موجود:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-15s %s\n", $$1, $$2}'

build: ## ساخت مثال
	$(GO) build $(GOFLAGS) -o bin/$(BINARY_NAME) ./examples/basic

test: ## اجرای تست‌های واحد
	$(GO) test $(GOFLAGS) ./...

test-integration: ## اجرای تست‌های یکپارچه (نیاز به MySQL و RabbitMQ دارد)
	$(GO) test $(GOFLAGS) -tags=integration ./...

test-coverage: ## تست با coverage
	$(GO) test -coverprofile=coverage.out ./...
	$(GO) tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"

lint: ## بررسی کد با golangci-lint
	golangci-lint run ./...

fmt: ## فرمت کردن کد
	$(GO) fmt ./...
	goimports -w .

clean: ## پاک کردن فایل‌های ساخته شده
	rm -rf bin/
	rm -f coverage.out coverage.html

install: ## نصب وابستگی‌ها
	$(GO) mod download
	$(GO) mod tidy

docker-up: ## راه‌اندازی MySQL و RabbitMQ با Docker
	docker-compose up -d

docker-down: ## خاموش کردن سرویس‌های Docker
	docker-compose down

run-example: build ## اجرای مثال
	./bin/$(BINARY_NAME)

setup: install docker-up ## راه‌اندازی کامل محیط
	@echo "منتظر راه‌اندازی سرویس‌ها..."
	@sleep 10
	@echo "محیط آماده است!"

.DEFAULT_GOAL := help
