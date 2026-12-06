#!/bin/bash

# رنگ‌ها برای خروجی
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

echo -e "${GREEN}=== Outbox Pattern Demo Setup ===${NC}\n"

# بررسی Docker
if ! command -v docker &> /dev/null; then
    echo -e "${RED}Error: Docker is not installed${NC}"
    exit 1
fi

if ! command -v docker-compose &> /dev/null; then
    echo -e "${RED}Error: Docker Compose is not installed${NC}"
    exit 1
fi

# راه‌اندازی سرویس‌ها
echo -e "${YELLOW}Starting MySQL and RabbitMQ...${NC}"
docker-compose up -d

# منتظر راه‌اندازی کامل سرویس‌ها
echo -e "${YELLOW}Waiting for services to be ready...${NC}"
sleep 10

# بررسی وضعیت MySQL
echo -e "${YELLOW}Checking MySQL...${NC}"
until docker exec outbox-mysql mysqladmin ping -h localhost --silent; do
    echo "Waiting for MySQL..."
    sleep 2
done
echo -e "${GREEN}✓ MySQL is ready${NC}"

# بررسی وضعیت RabbitMQ
echo -e "${YELLOW}Checking RabbitMQ...${NC}"
until docker exec outbox-rabbitmq rabbitmq-diagnostics ping &> /dev/null; do
    echo "Waiting for RabbitMQ..."
    sleep 2
done
echo -e "${GREEN}✓ RabbitMQ is ready${NC}"

# ایجاد دیتابیس
echo -e "${YELLOW}Creating databases...${NC}"
docker exec outbox-mysql mysql -uroot -ppassword -e "CREATE DATABASE IF NOT EXISTS outbox_demo;"
docker exec outbox-mysql mysql -uroot -ppassword -e "CREATE DATABASE IF NOT EXISTS outbox_test;"
echo -e "${GREEN}✓ Databases created${NC}"

echo -e "\n${GREEN}=== Setup Complete ===${NC}"
echo -e "MySQL: localhost:3306 (root/password)"
echo -e "RabbitMQ: localhost:5672"
echo -e "RabbitMQ Management: http://localhost:15672 (guest/guest)"
echo -e "\nRun 'make run-example' to start the example application"
