// Command observability shows the outbox wired to Prometheus metrics.
//
// It runs the processor with the Prometheus observer, exposes /metrics on
// :2112, and periodically enqueues messages so the dashboard has data.
// Requires MySQL and RabbitMQ (make docker-up).
package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/navidmafakheri/outbox-go"
	"github.com/navidmafakheri/outbox-go/observability/prometheus"
	"github.com/navidmafakheri/outbox-go/processor"
	"github.com/navidmafakheri/outbox-go/publisher/rabbitmq"
	"github.com/navidmafakheri/outbox-go/store/mysql"
	promclient "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	dbDSN := getEnv("DB_DSN", "root:password@tcp(localhost:3306)/outbox_demo?parseTime=true")
	rabbitURL := getEnv("RABBIT_URL", "amqp://guest:guest@localhost:5672/")

	store, err := mysql.NewStore(&mysql.Config{DSN: dbDSN, TableName: "outbox"})
	if err != nil {
		log.Fatalf("store: %v", err)
	}
	defer store.Close()
	if err := store.CreateTable(context.Background()); err != nil {
		log.Fatalf("create table: %v", err)
	}

	pub, err := rabbitmq.NewPublisher(&rabbitmq.Config{
		URL: rabbitURL, Exchange: "events", ExchangeType: "topic", Durable: true,
	})
	if err != nil {
		log.Fatalf("publisher: %v", err)
	}
	defer pub.Close()

	// One observer shared by the write side (enqueue) and read side (dispatch).
	observer := prometheus.NewObserver(promclient.DefaultRegisterer)

	outboxService := outbox.NewOutboxService(store)
	outboxService.SetObserver(observer)

	config := outbox.DefaultConfig()
	config.Workers = 2
	proc, err := processor.NewProcessor(store, pub, config)
	if err != nil {
		log.Fatalf("processor: %v", err)
	}
	proc.SetObserver(observer)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := proc.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	// Expose /metrics for Prometheus to scrape.
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		log.Println("metrics on :2112/metrics")
		if err := http.ListenAndServe(":2112", nil); err != nil {
			log.Printf("metrics server: %v", err)
		}
	}()

	// Enqueue a message every 2s so the dashboard has activity.
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				payload, _ := json.Marshal(map[string]string{"ts": time.Now().Format(time.RFC3339)})
				if err := outboxService.Save(ctx, &outbox.Message{
					AggregateID: "demo", EventType: "demo.tick", Payload: payload,
				}); err != nil {
					log.Printf("enqueue: %v", err)
				}
			}
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")
	_ = proc.Stop()
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
