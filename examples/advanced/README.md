# Advanced Outbox Pattern Example

این مثال پیشرفته‌تر نشان می‌دهد چگونه از Outbox Pattern در یک سناریوی واقعی استفاده کنیم.

## ویژگی‌های این مثال

- **Custom Logger**: استفاده از logger سفارشی با خروجی رنگی
- **Connection Pool**: تنظیمات بهینه connection pool برای MySQL
- **Multiple Workers**: استفاده از چندین worker برای پردازش همزمان
- **Transaction Management**: مدیریت صحیح transactionها
- **Event Simulation**: شبیه‌سازی ایجاد و کنسل کردن سفارش‌ها
- **Multiple Event Types**: مدیریت انواع مختلف eventها

## اجرا

### 1. راه‌اندازی محیط

```bash
# نصب وابستگی‌ها
go mod download

# راه‌اندازی Docker services
../../../setup.sh

# یا دستی
docker-compose up -d
```

### 2. اجرای برنامه

```bash
go run main.go
```

یا با استفاده از Makefile در root:

```bash
cd ../..
make run-example
```

## تنظیمات

می‌توانید از environment variables استفاده کنید:

```bash
export DB_DSN="root:password@tcp(localhost:3306)/outbox_demo?parseTime=true"
export RABBIT_URL="amqp://guest:guest@localhost:5672/"

go run main.go
```

## مشاهده نتایج

### RabbitMQ Management UI
به آدرس http://localhost:15672 بروید (username: guest, password: guest)

در بخش Exchanges، exchange به نام `orders` را مشاهده خواهید کرد.

### پایگاه داده

```bash
docker exec -it outbox-mysql mysql -uroot -ppassword outbox_demo

# مشاهده سفارش‌ها
SELECT * FROM orders;

# مشاهده outbox messages
SELECT * FROM outbox_advanced ORDER BY created_at DESC LIMIT 10;
```

## سناریوی مثال

1. هر 5 ثانیه یک سفارش جدید ایجاد می‌شود
2. سفارش و event مربوطه در یک transaction ذخیره می‌شوند
3. هر 3 سفارش، یکی کنسل می‌شود
4. Processor به صورت خودکار eventها را پردازش و به RabbitMQ ارسال می‌کند
5. پیام‌های پردازش‌شده بعد از 1 ساعت پاک می‌شوند

## Event Types

- `order.created`: زمانی که سفارش جدید ایجاد می‌شود
- `order.cancelled`: زمانی که سفارش کنسل می‌شود

## Routing Keys

پیام‌ها با routing key برابر با event type ارسال می‌شوند:
- `order.created` → routing key: order.created
- `order.cancelled` → routing key: order.cancelled

می‌توانید queue های مختلف را با pattern matching به exchange متصل کنید:
- `order.*` → تمام eventهای order
- `order.created` → فقط eventهای ایجاد سفارش
