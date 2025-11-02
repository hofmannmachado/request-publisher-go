package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"go.uber.org/zap"

	"request-publisher/config"
	"request-publisher/db"
	"request-publisher/logger"
	"request-publisher/mq"
)

type App struct {
	cfg        *config.AppConfig
	log        *zap.Logger
	payloadLog *zap.Logger

	sqlDB    *sql.DB
	DBRepo   *db.Repository
	mqClient *mq.Client
}

// New inicializa logger, banco e RabbitMQ.
func New(ctx context.Context, cfg *config.AppConfig) (*App, error) {
	// 1️⃣ Configura loggers
	logs, err := logger.New(logger.Config{
		Level:       cfg.Log.Level,
		JSON:        cfg.Log.JSON,
		AppFile:     cfg.Log.AppFile,
		PayloadFile: cfg.Log.PayloadFile,
		MaxSizeMB:   cfg.Log.MaxSizeMB,
		MaxBackups:  cfg.Log.MaxBackups,
		MaxAgeDays:  cfg.Log.MaxAgeDays,
	})
	if err != nil {
		return nil, fmt.Errorf("setup logger: %w", err)
	}

	logs.App.Info("logger initialized",
		zap.String("level", cfg.Log.Level),
		zap.String("app_file", cfg.Log.AppFile),
		zap.String("payload_file", cfg.Log.PayloadFile),
		zap.Bool("json", cfg.Log.JSON),
	)

	// 2️⃣ Conecta no Oracle
	sqlDB, err := db.Connect(
		cfg.DB.Host,
		cfg.DB.Port,
		cfg.DB.Service,
		cfg.DB.Username,
		cfg.DB.Password,
		cfg.DB.Options.MaxOpenConns,
		cfg.DB.Options.MaxIdleConns,
		cfg.DB.Options.ConnMaxLifetime,
		cfg.DB.Options.PingTimeout,
	)
	if err != nil {
		logs.App.Error("oracle connect failed", zap.Error(err))
		_ = logs.App.Sync()
		_ = logs.Payload.Sync()
		return nil, fmt.Errorf("oracle connect: %w", err)
	}

	repo := db.NewRepository(sqlDB)
	logs.App.Info("oracle connected",
		zap.String("host", cfg.DB.Host),
		zap.Int("port", cfg.DB.Port),
		zap.String("service", cfg.DB.Service),
	)

	// 3️⃣ Conecta no RabbitMQ
	mqClient, err := mq.New(
		cfg.MQ.Host,
		cfg.MQ.Port,
		cfg.MQ.Username,
		cfg.MQ.Password,
		cfg.MQ.Vhost,
		cfg.MQ.Exchange,
		cfg.MQ.RoutingKey,
	)
	if err != nil {
		logs.App.Error("rabbitmq connect failed", zap.Error(err))
		_ = sqlDB.Close()
		_ = logs.App.Sync()
		_ = logs.Payload.Sync()
		return nil, fmt.Errorf("rabbitmq connect: %w", err)
	}

	logs.App.Info("rabbitmq connected",
		zap.String("host", cfg.MQ.Host),
		zap.Int("port", cfg.MQ.Port),
		zap.String("vhost", cfg.MQ.Vhost),
		zap.String("exchange", cfg.MQ.Exchange),
		zap.String("routing_key", cfg.MQ.RoutingKey),
	)

	return &App{
		cfg:        cfg,
		log:        logs.App,
		payloadLog: logs.Payload,
		sqlDB:      sqlDB,
		DBRepo:     repo,
		mqClient:   mqClient,
	}, nil
}

// Run executa o loop principal (polling + processamento concorrente).
func (a *App) Run(ctx context.Context) error {
	a.log.Info("application started",
		zap.String("name", a.cfg.App.Name),
		zap.String("env", a.cfg.App.Env),
		zap.Duration("poll_interval", a.cfg.App.PollInterval),
		zap.Int("max_concurrent_jobs", a.cfg.App.MaxConcurrentJobs),
	)

	pollInterval := a.cfg.App.PollInterval
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}

	for {
		select {
		case <-ctx.Done():
			a.log.Info("context canceled, stopping main loop")
			return ctx.Err()
		default:
		}

		cycleStart := time.Now()

		// 1️⃣ Busca jobs pendentes
		pendingJobs, err := a.DBRepo.GetPendingJobs(ctx)
		if err != nil {
			a.log.Error("error fetching pending jobs", zap.Error(err))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Second):
				continue
			}
		}

		a.log.Info("poll cycle: fetched jobs", zap.Int("count", len(pendingJobs)))

		// 2️⃣ Processa jobs em paralelo
		a.runBatch(ctx, pendingJobs)

		// 3️⃣ Finaliza ciclo
		a.log.Info("poll cycle completed",
			zap.Int("processed", len(pendingJobs)),
			zap.Duration("took", time.Since(cycleStart)),
		)

		// 4️⃣ Aguarda próximo ciclo
		select {
		case <-ctx.Done():
			a.log.Info("context canceled during sleep, exiting")
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// runBatch processa os jobs com concorrência limitada.
func (a *App) runBatch(ctx context.Context, pendingJobs []db.PendingJob) {
	maxConcurrent := a.cfg.App.MaxConcurrentJobs
	if maxConcurrent <= 0 {
		maxConcurrent = 3
	}

	a.log.Info("starting batch",
		zap.Int("jobs", len(pendingJobs)),
		zap.Int("max_concurrent_jobs", maxConcurrent),
	)

	sem := make(chan struct{}, maxConcurrent)
	var wg sync.WaitGroup

	for _, pendingJob := range pendingJobs {
		select {
		case <-ctx.Done():
			a.log.Warn("batch aborted due to context cancel")
			return
		default:
		}

		sem <- struct{}{}
		wg.Add(1)

		go func(job db.PendingJob) {
			defer wg.Done()
			defer func() { <-sem }()
			a.processItem(ctx, job)
		}(pendingJob)
	}

	wg.Wait()
}

// processItem executa todo o pipeline de um job individual.
func (a *App) processItem(ctx context.Context, pendingJob db.PendingJob) {
	a.log.Info("processing started", zap.Int("job_id", pendingJob.JobID))

	// 1️⃣ Monta o Flight
	flight, err := a.buildRequest(ctx, pendingJob)
	if err != nil {
		a.log.Error("buildRequest failed", zap.Int("job_id", pendingJob.JobID), zap.Error(err))
		return
	}

	// 2️⃣ Publica mensagem no RabbitMQ
	if err := a.publishMessage(ctx, flight); err != nil {
		a.log.Error("publishMessage failed",
			zap.Int("job_id", pendingJob.JobID),
			zap.Int("flight_id", flight.FlightID),
			zap.Error(err),
		)
		a.payloadLog.Info("publish_failed",
			zap.Int("job_id", pendingJob.JobID),
			zap.Int("flight_id", pendingJob.FlightID),
			zap.String("reason", err.Error()),
		)
		return
	}
	// 4️⃣ Loga payload processado
	a.payloadLog.Info("request_payload",
		zap.Int("job_id", pendingJob.JobID),
		zap.Any("flight", flight),
	)

	// 3️⃣ Atualiza DB (update + insert com retry)
	if err := a.updateDB(ctx, pendingJob.JobID, flight); err != nil {
		a.log.Error("updateDB failed",
			zap.Int("job_id", pendingJob.JobID),
			zap.Any("flight", flight),
			zap.Error(err),
		)
		return
	}

	// 5️⃣ Sleep randômico
	sleep := time.Duration(rand.Intn(5)+1) * time.Second
	select {
	case <-ctx.Done():
		a.log.Warn("processing aborted", zap.Int("job_id", pendingJob.JobID))
		return
	case <-time.After(sleep):
	}

	a.log.Info("processing finished", zap.Int("job_id", pendingJob.JobID), zap.Duration("duration", sleep))
}

// buildRequest busca os dados do voo no Oracle.
func (a *App) buildRequest(ctx context.Context, job db.PendingJob) (*db.Flight, error) {
	a.log.Info("buildRequest", zap.Int("job_id", job.JobID))

	flight, err := a.DBRepo.GetFlightByID(ctx, job.FlightID)
	if err != nil {
		a.log.Error("GetFlightByID failed", zap.Int("job_id", job.JobID), zap.Error(err))
		return nil, err
	}

	a.log.Info("flight loaded",
		zap.Int("flight_id", flight.FlightID),
		zap.String("flight_name", flight.FlightName),
		zap.Time("flight_date", flight.FlightDate),
		zap.Int("items", len(flight.Items)),
	)

	return flight, nil
}

// publishMessage envia o Flight no RabbitMQ com retry e backoff.
func (a *App) publishMessage(ctx context.Context, flight *db.Flight) error {
	payload := struct {
		Flight *db.Flight `json:"flight"`
		SentAt time.Time  `json:"sent_at_utc"`
	}{
		Flight: flight,
		SentAt: time.Now().UTC(),
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	if a.mqClient == nil {
		return fmt.Errorf("mqClient is nil")
	}

	const maxAttempts = 3
	var lastErr error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := a.mqClient.Publish(ctx, body)
		if err == nil {
			a.log.Info("message published",
				zap.Int("flight_id", flight.FlightID),
				zap.Int("attempt", attempt),
			)
			return nil
		}

		lastErr = err
		a.log.Warn("publish failed", zap.Int("flight_id", flight.FlightID), zap.Int("attempt", attempt), zap.Error(err))

		if attempt < maxAttempts {
			backoff := time.Duration(1<<uint(attempt-1)) * time.Second
			a.log.Info("retrying publish", zap.Int("flight_id", flight.FlightID), zap.Duration("wait", backoff))
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
		}
	}

	return fmt.Errorf("publish failed after %d attempts: %w", maxAttempts, lastErr)
}

// updateDB realiza UPDATE + INSERT transacional com retry/backoff.
func (a *App) updateDB(ctx context.Context, jobID int, flight *db.Flight) error {
	a.log.Info("updateDB start",
		zap.Int("job_id", jobID),
		zap.Int("flight_id", flight.FlightID),
		zap.String("flight_name", flight.FlightName),
	)

	err := a.DBRepo.UpdateJobAndInsertFlightWithRetry(ctx, jobID, flight)
	if err != nil {
		a.log.Error("updateDB failed after retries",
			zap.Int("job_id", jobID),
			zap.Any("flight", flight),
			zap.Error(err),
		)
		return err
	}

	a.log.Info("updateDB success",
		zap.Int("job_id", jobID),
		zap.Any("flight", flight),
	)
	return nil
}

// Shutdown encerra conexões e flush dos loggers.
func (a *App) Shutdown() {
	a.log.Info("shutdown requested")

	if a.mqClient != nil {
		a.mqClient.Close()
	}
	if a.sqlDB != nil {
		_ = a.sqlDB.Close()
	}

	_ = a.log.Sync()
	_ = a.payloadLog.Sync()

	a.log.Info("application stopped cleanly")
}
