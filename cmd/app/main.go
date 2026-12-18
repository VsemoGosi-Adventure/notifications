package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/VsemoGosi-Adventure/notifications/internal/config"
	"github.com/VsemoGosi-Adventure/notifications/internal/consumer"
	"github.com/VsemoGosi-Adventure/notifications/internal/httpapi"
	"github.com/VsemoGosi-Adventure/notifications/internal/push"
	"github.com/VsemoGosi-Adventure/notifications/internal/realtime"
	"github.com/VsemoGosi-Adventure/notifications/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

func run(log *slog.Logger) error {
	cfg, e := config.Load()
	if e != nil {
		return e
	}
	signalCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startup, done := context.WithTimeout(signalCtx, 25*time.Second)
	defer done()
	if e = store.Migrate(startup, cfg.DSN); e != nil {
		return fmt.Errorf("PostgreSQL migrations failed (%T); check connectivity and migration permissions", e)
	}
	pool, e := pgxpool.New(startup, cfg.DSN)
	if e != nil {
		return errors.New("invalid database connection configuration")
	}
	defer pool.Close()
	if e = pool.Ping(startup); e != nil {
		return errors.New("PostgreSQL did not respond at startup")
	}
	done()
	s := store.Store{Pool: pool}
	hub := realtime.New(cfg.WSMaxAge, cfg.Origins)
	defer hub.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: cfg.Brokers, GroupID: cfg.Group, Topic: cfg.Topic, StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 1 << 20, MaxWait: time.Second})
	defer reader.Close()
	worker := consumer.Worker{Reader: reader, Store: s, Log: log}
	devices := push.Repository{Pool: pool}
	dispatch := push.Worker{Repo: devices, Hub: hub, Enabled: cfg.PushMode == "expo", Log: log,
		Expo: push.Expo{BaseURL: cfg.ExpoURL, AccessToken: cfg.ExpoToken}}

	api := httpapi.API{Store: s, Hub: hub, Log: log, Devices: devices}
	server := http.Server{Handler: api.Routes(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	listener, e := net.Listen("tcp", cfg.Address)
	if e != nil {
		return e
	}
	workerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	worked := make(chan struct{})
	go func() { defer close(worked); worker.Run(workerCtx) }()
	pushed := make(chan struct{})
	go func() { defer close(pushed); dispatch.Run(workerCtx) }()
	failed := make(chan error, 1)
	go func() { failed <- server.Serve(listener) }()
	log.Info("notifications ready", "addr", listener.Addr().String())
	select {
	case <-signalCtx.Done():
	case e = <-failed:
	}
	cancel()
	hub.Close()
	shutdown, finish := context.WithTimeout(context.Background(), 7*time.Second)
	defer finish()
	if err := server.Shutdown(shutdown); err != nil {
		server.Close()
	}
	<-worked
	<-pushed
	if errors.Is(e, http.ErrServerClosed) {
		return nil
	}
	return e
}
func main() {
	l := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if e := run(l); e != nil {
		l.Error("service stopped", "reason", e.Error())
		os.Exit(1)
	}
}
