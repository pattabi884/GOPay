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

	"gopay/payment-service/internal/config"
	"gopay/payment-service/internal/consumer"
	"gopay/payment-service/internal/controller"
	"gopay/payment-service/internal/gateway"
	"gopay/payment-service/internal/middleware"
	"gopay/payment-service/internal/provider"
	"gopay/payment-service/internal/repository"
	"gopay/payment-service/internal/server"
	"gopay/payment-service/internal/usecase"
	"gopay/payment-service/migrations"
	"gopay/pkg/kafkax"
	"gopay/pkg/migrate"
	"gopay/pkg/outbox"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil)).With(slog.String("service", "payment-service"))
	if cfg.RazorpayWebhookSecret == "" {
		logger.Warn("RAZORPAY_WEBHOOK_SECRET is empty: every webhook will fail signature checks")
	}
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

	brokers := cfg.KafkaBrokersList()
	publisher := provider.NewKafkaPublisher(brokers, logger)
	defer publisher.Close()
	dlqWriter := kafkax.NewWriter(brokers)
	defer dlqWriter.Close()

	// --- dependency chain: repo -> usecases -> controllers -> router ------
	paymentRepo := repository.NewGormPaymentRepository(db, cfg.PlatformFeeBps)
	razorpayGateway := gateway.NewRazorpayClient(cfg.RazorpayBaseURL, cfg.RazorpayKeyID, cfg.RazorpayKeySecret)

	createPaymentUsecase := usecase.NewCreatePaymentFromOrderUsecase(paymentRepo, razorpayGateway)
	handleWebhookUsecase := usecase.NewHandleRazorpayWebhookUsecase(paymentRepo)
	getPaymentUsecase := usecase.NewGetPaymentByOrderUsecase(paymentRepo)

	router := server.NewRouter(
		controller.NewHealthController(),
		controller.NewWebhookController(logger, handleWebhookUsecase),
		controller.NewPaymentController(getPaymentUsecase, db),
		middleware.VerifyRazorpay(cfg.RazorpayWebhookSecret),
	)

	// --- background workers --------------------------------------------
	relay := outbox.NewRelay(outbox.RelayConfig{
		ServiceName:  "payment-service",
		DB:           db,
		Redis:        redisClient,
		Publisher:    publisher,
		Logger:       logger,
		PollInterval: 500 * time.Millisecond,
		BatchSize:    100,
	})
	orderCreated := kafkax.New(kafkax.Config{
		Name:     "payment.order_created",
		Reader:   kafkax.NewReader(brokers, cfg.OrderCreatedTopic, cfg.ConsumerGroupID),
		Handler:  consumer.NewOrderCreatedHandler(createPaymentUsecase, logger).Handle,
		DLQ:      dlqWriter,
		DLQTopic: cfg.DLQTopic,
		Logger:   logger,
	})
	defer orderCreated.Close()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); relay.Run(ctx) }()
	go func() { defer wg.Done(); orderCreated.Run(ctx) }()

	httpServer := &http.Server{Addr: cfg.HTTPAddr(), Handler: router}
	go func() {
		logger.Info("http server started", slog.String("addr", cfg.HTTPAddr()))
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", slog.String("error", err.Error()))
			stop()
		}
	}()
	logger.Info("payment-service started",
		slog.String("env", cfg.AppEnv),
		slog.String("razorpay_base_url", cfg.RazorpayBaseURL),
		slog.Int64("platform_fee_bps", cfg.PlatformFeeBps),
	)

	<-ctx.Done()
	logger.Info("payment-service shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown", slog.String("error", err.Error()))
	}
	wg.Wait()
}
