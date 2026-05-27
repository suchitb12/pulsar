package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/kelseyhightower/envconfig"

	"pulsar-demo/internal/event"
	"pulsar-demo/internal/logging"
)

type Config struct {
	BrokerURL    string `envconfig:"PULSAR_BROKER_URL" default:"pulsar://localhost:6650"`
	Topic        string `envconfig:"PULSAR_TOPIC" default:"persistent://public/default/events"`
	Subscription string `envconfig:"PULSAR_SUBSCRIPTION" default:"csv-writer"`
	OutPath      string `envconfig:"CSV_OUT_PATH" default:"events.csv"`
	LogLevel     string `envconfig:"LOG_LEVEL" default:"info"`
}

func main() {
	var cfg Config
	if err := envconfig.Process("", &cfg); err != nil {
		slog.Error("load config", "err", err)
		os.Exit(1)
	}
	logger := logging.New(cfg.LogLevel)
	slog.SetDefault(logger)

	f, err := os.OpenFile(cfg.OutPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		logger.Error("open csv", "path", cfg.OutPath, "err", err)
		os.Exit(1)
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		logger.Error("stat csv", "path", cfg.OutPath, "err", err)
		os.Exit(1)
	}
	w := csv.NewWriter(f)
	defer w.Flush()
	if stat.Size() == 0 {
		if err := w.Write([]string{"id", "timestamp", "payload"}); err != nil {
			logger.Error("write header", "err", err)
			os.Exit(1)
		}
		w.Flush()
	}

	client, err := pulsar.NewClient(pulsar.ClientOptions{URL: cfg.BrokerURL})
	if err != nil {
		logger.Error("create client", "err", err)
		os.Exit(1)
	}
	defer client.Close()

	consumer, err := client.Subscribe(pulsar.ConsumerOptions{
		Topic:                       cfg.Topic,
		SubscriptionName:            cfg.Subscription,
		Type:                        pulsar.Shared,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest,
	})
	if err != nil {
		logger.Error("subscribe", "topic", cfg.Topic, "sub", cfg.Subscription, "err", err)
		os.Exit(1)
	}
	defer consumer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		logger.Info("shutdown requested")
		cancel()
	}()

	logger.Info("consumer started",
		"broker", cfg.BrokerURL,
		"topic", cfg.Topic,
		"subscription", cfg.Subscription,
		"out", cfg.OutPath,
	)

	for {
		msg, err := consumer.Receive(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				logger.Info("consumer stopped")
				return
			}
			logger.Error("receive", "err", err)
			continue
		}

		var evt event.Event
		if err := json.Unmarshal(msg.Payload(), &evt); err != nil {
			logger.Warn("bad payload, acking to skip",
				"msg_id", msg.ID().String(), "err", err)
			consumer.Ack(msg)
			continue
		}

		if err := w.Write([]string{evt.ID, evt.Timestamp, evt.Payload}); err != nil {
			logger.Error("csv write", "id", evt.ID, "err", err)
			consumer.Nack(msg)
			continue
		}
		w.Flush()
		if err := w.Error(); err != nil {
			logger.Error("csv flush", "id", evt.ID, "err", err)
			consumer.Nack(msg)
			continue
		}
		consumer.Ack(msg)
		logger.Info("wrote", "id", evt.ID, "msg_id", msg.ID().String())
	}
}
