package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"gopay/audit-service/internal/config"
	"gopay/audit-service/internal/consumer"
	"gopay/audit-service/internal/controller"
	"gopay/audit-service/internal/provider"
	"gopay/audit-service/internal/repository"
	"gopay/audit-service/internal/server"
	"gopay/audit-service/internal/usecase"
	"gopay/audit-service/migrations"
	"gopay/pkg/kafkax"
	"gopay/pkg/migrate"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil)).With(slog.String("service", "audit-service"))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, sqlDB, err := provider.NewPostgresDB(cfg.PostgresDSN)
	if err != nil {
		logger.Error("connect postgres", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer sqlDB.Close()

	if applied, err := migrate.Up(ctx, sqlDB, migrations.FS); err != nil {
		logger.Error("migrate database", slog.String("error", err.Error()))
		os.Exit(1)
	} else if len(applied) > 0 {
		logger.Info("migrations applied", slog.Any("versions", applied))
	}

	auditRepo := repository.NewGormAuditRepository(db)
	recordEventUsecase := usecase.NewRecordEventUsecase(auditRepo)
	auditHandler := consumer.NewAuditHandler(recordEventUsecase, logger)

	brokers := cfg.KafkaBrokersList()
	dlqWriter := kafkax.NewWriter(brokers)
	defer dlqWriter.Close()

	// One consumer per topic, each in its own consumer group, all sharing
	// the same handler.
	topics := []struct{ name, topic, group string }{
		{"audit.order_created", cfg.OrderCreatedTopic, cfg.OrderCreatedGroupID},
		{"audit.payment_settled", cfg.PaymentSettledTopic, cfg.PaymentSettledGroupID},
		{"audit.payment_failed", cfg.PaymentFailedTopic, cfg.PaymentFailedGroupID},
	}
	var consumers []*kafkax.Consumer
	for _, t := range topics {
		consumers = append(consumers, kafkax.New(kafkax.Config{
			Name:     t.name,
			Reader:   kafkax.NewReader(brokers, t.topic, t.group),
			Handler:  auditHandler.Handle,
			DLQ:      dlqWriter,
			DLQTopic: cfg.DLQTopic,
			Logger:   logger,
		}))
	}
	// The DLQ's own consumer parks anything it cannot store on a second
	// topic, so a dead letter can never loop back onto audit.dlq.
	consumers = append(consumers, kafkax.New(kafkax.Config{
		Name:       "audit.dead_letters",
		Reader:     kafkax.NewReader(brokers, cfg.DLQTopic, cfg.DLQGroupID),
		Handler:    consumer.NewDeadLetterHandler(auditRepo, logger).Handle,
		DLQ:        dlqWriter,
		DLQTopic:   cfg.DLQTopic + ".parked",
		Logger:     logger,
		MaxRetries: 10,
	}))

	var wg sync.WaitGroup
	for _, c := range consumers {
		wg.Add(1)
		go func(c *kafkax.Consumer) {
			defer wg.Done()
			defer c.Close()
			c.Run(ctx)
		}(c)
	}

	httpServer := &http.Server{
		Addr:    ":" + cfg.HTTPPort,
		Handler: server.NewRouter(controller.NewAuditController(auditRepo)),
	}
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", slog.String("error", err.Error()))
			stop()
		}
	}()
	logger.Info("audit-service started", slog.String("env", cfg.AppEnv), slog.String("addr", httpServer.Addr))

	<-ctx.Done()
	logger.Info("audit-service shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
	wg.Wait()
}
