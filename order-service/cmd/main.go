package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"gopay/order-service/internal/config"
	"gopay/order-service/internal/consumer"
	"gopay/order-service/internal/controller"
	"gopay/order-service/internal/provider"
	"gopay/order-service/internal/repository"
	"gopay/order-service/internal/server"
	"gopay/order-service/internal/usecase"
	"gopay/order-service/migrations"
	"gopay/pkg/kafkax"
	"gopay/pkg/migrate"
	"gopay/pkg/outbox"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil)).With(slog.String("service", "order-service"))

	// ctx is cancelled on Ctrl-C / SIGTERM. Every goroutine below watches it,
	// which is how the whole service shuts down together.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// --- infrastructure -------------------------------------------------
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

	redisClient, err := provider.NewRedisClient(ctx, cfg.RedisAddr)
	if err != nil {
		logger.Error("connect redis", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer redisClient.Close()

	brokers := splitCSV(cfg.KafkaBrokers)
	publisher := provider.NewKafkaPublisher(brokers, logger)
	defer publisher.Close()
	dlqWriter := kafkax.NewWriter(brokers)
	defer dlqWriter.Close()

	// --- the dependency chain: repo -> usecases -> controller -> router ---
	orderRepo := repository.NewGormOrderRepository(db)
	createOrderUsecase := usecase.NewCreateOrderUsecase(orderRepo)
	getOrderUsecase := usecase.NewGetOrderUsecase(orderRepo)
	confirmOrderUsecase := usecase.NewConfirmOrderFromPaymentUseCase(orderRepo)
	cancelOrderUsecase := usecase.NewCancelOrderFromPaymentUsecase(orderRepo)

	healthController := controller.NewHealthController()
	orderController := controller.NewOrderController(createOrderUsecase, getOrderUsecase)
	router := server.NewRouter(healthController, orderController)

	// --- background workers --------------------------------------------
	relay := outbox.NewRelay(outbox.RelayConfig{
		ServiceName:  "order-service",
		DB:           db,
		Redis:        redisClient,
		Publisher:    publisher,
		Logger:       logger,
		PollInterval: 500 * time.Millisecond,
		BatchSize:    100,
	})

	consumers := []*kafkax.Consumer{
		kafkax.New(kafkax.Config{
			Name:     "order.payment_settled",
			Reader:   kafkax.NewReader(brokers, cfg.PaymentSettledTopic, cfg.PaymentSettledGroupID),
			Handler:  consumer.NewPaymentSettledHandler(confirmOrderUsecase, logger).Handle,
			DLQ:      dlqWriter,
			DLQTopic: cfg.DLQTopic,
			Logger:   logger,
		}),
		kafkax.New(kafkax.Config{
			Name:     "order.payment_failed",
			Reader:   kafkax.NewReader(brokers, cfg.PaymentFailedTopic, cfg.PaymentFailedGroupID),
			Handler:  consumer.NewPaymentFailedHandler(cancelOrderUsecase, logger).Handle,
			DLQ:      dlqWriter,
			DLQTopic: cfg.DLQTopic,
			Logger:   logger,
		}),
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		relay.Run(ctx)
	}()
	for _, c := range consumers {
		wg.Add(1)
		go func(c *kafkax.Consumer) {
			defer wg.Done()
			defer c.Close()
			c.Run(ctx)
		}(c)
	}

	httpServer := &http.Server{Addr: cfg.HTTPAddr(), Handler: router}
	go func() {
		logger.Info("starting order-service", slog.String("addr", cfg.HTTPAddr()), slog.String("env", cfg.AppEnv))
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("order-service stopped", slog.String("error", err.Error()))
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("order-service shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("shutdown http server", slog.String("error", err.Error()))
	}
	wg.Wait()
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	items := make([]string, 0, len(parts))
	for _, part := range parts {
		if item := strings.TrimSpace(part); item != "" {
			items = append(items, item)
		}
	}
	return items
}
