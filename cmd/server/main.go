package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/xenkrypt/qren/internal/api"
	"github.com/xenkrypt/qren/internal/model"
	"github.com/xenkrypt/qren/internal/queue"
	"github.com/xenkrypt/qren/internal/store"
	"github.com/xenkrypt/qren/internal/worker"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	n, err := strconv.Atoi(env(key, strconv.Itoa(def)))
	if err != nil || n < 1 {
		log.Fatalf("invalid %s", key)
	}
	return n
}

func main() {
	port := env("PORT", "8080")
	redisAddr := env("REDIS_ADDR", "localhost:6379")
	dbPath := env("DB_PATH", "qren.db")
	workers := envInt("WORKER_COUNT", 4)
	leaseTimeout := time.Duration(envInt("LEASE_TIMEOUT_SEC", 15)) * time.Second

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := store.Open(dbPath)
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	defer db.Close()

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("redis: %v", err)
	}
	q := queue.New(rdb)

	pool := worker.NewPool(db, q, worker.DefaultHandlers(), workers, leaseTimeout)
	pool.Start(ctx)

	reaper := queue.NewReaper(q, func(ctx context.Context, id string) error {
		job, err := db.GetJob(ctx, id)
		if err != nil {
			return err
		}
		return db.UpdateJobStatus(ctx, id, model.StatusPending, job.Attempts, "lease expired")
	})
	scheduler := queue.NewScheduler(q, func(ctx context.Context, id string) error {
		job, err := db.GetJob(ctx, id)
		if err != nil {
			return err
		}
		return db.UpdateJobStatus(ctx, id, model.StatusPending, job.Attempts, job.LastError)
	})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); reaper.Start(ctx) }()
	go func() { defer wg.Done(); scheduler.Start(ctx) }()

	srv := &http.Server{Addr: ":" + port, Handler: api.NewRouter(db, q, workers), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("http: %v", err)
			stop()
		}
	}()
	log.Printf("qren listening on :%s (workers=%d, lease=%s, redis=%s, db=%s)", port, workers, leaseTimeout, redisAddr, dbPath)

	<-ctx.Done()
	log.Println("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	pool.Wait()
	wg.Wait()
	log.Println("stopped")
}
