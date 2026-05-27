package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/google/uuid"
	"github.com/kelseyhightower/envconfig"

	"pulsar-demo/internal/event"
	"pulsar-demo/internal/logging"
)

type Config struct {
	BrokerURL string        `envconfig:"PULSAR_BROKER_URL" default:"pulsar://localhost:6650"`
	Topic     string        `envconfig:"PULSAR_TOPIC" default:"persistent://public/default/events"`
	Count     int           `envconfig:"PRODUCER_COUNT" default:"10"`
	Interval  time.Duration `envconfig:"PRODUCER_INTERVAL" default:"500ms"`
	LogLevel  string        `envconfig:"LOG_LEVEL" default:"info"`
}

func main() {
	var cfg Config
	if err := envconfig.Process("", &cfg); err != nil {
		slog.Error("load config", "err", err)
		os.Exit(1)
	}
	logger := logging.New(cfg.LogLevel)
	slog.SetDefault(logger)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		logger.Info("shutdown requested")
		cancel()
	}()

	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL:               cfg.BrokerURL,
		OperationTimeout:  30 * time.Second,
		ConnectionTimeout: 30 * time.Second,
	})
	if err != nil {
		logger.Error("create client", "err", err)
		os.Exit(1)
	}
	defer client.Close()

	producer, err := client.CreateProducer(pulsar.ProducerOptions{Topic: cfg.Topic})
	if err != nil {
		logger.Error("create producer", "topic", cfg.Topic, "err", err)
		os.Exit(1)
	}
	defer producer.Close()

	logger.Info("producer started",
		"broker", cfg.BrokerURL,
		"topic", cfg.Topic,
		"count", cfg.Count,
		"interval", cfg.Interval,
	)

	for i := 0; cfg.Count == 0 || i < cfg.Count; i++ {
		if ctx.Err() != nil {
			logger.Info("producer canceled", "sent", i)
			return
		}
		evt := event.Event{
			ID:        uuid.NewString(),
			Timestamp: time.Now().UTC().Format(time.RFC3339Nano),
			Payload:   fmt.Sprintf("event #%d", i),
		}
		body, err := json.Marshal(evt)
		if err != nil {
			logger.Error("marshal event", "id", evt.ID, "err", err)
			os.Exit(1)
		}
		msgID, err := producer.Send(ctx, &pulsar.ProducerMessage{Payload: body})
		if err != nil {
			logger.Error("send", "id", evt.ID, "err", err)
			continue
		}
		logger.Info("sent", "id", evt.ID, "msg_id", msgID.String())

		select {
		case <-ctx.Done():
			return
		case <-time.After(cfg.Interval):
		}
	}
	logger.Info("producer done", "sent", cfg.Count)
}
