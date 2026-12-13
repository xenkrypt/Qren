package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/xenkrypt/qren/internal/api"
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

func main() {
	port := env("PORT", "8080")
	redisAddr := env("REDIS_ADDR", "localhost:6379")
	dbPath := env("DB_PATH", "qren.db")
	workers, err := strconv.Atoi(env("WORKER_COUNT", "4"))
	if err != nil || workers < 1 {
		log.Fatalf("invalid WORKER_COUNT")
	}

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

	pool := worker.NewPool(db, q, worker.DefaultHandlers(), workers)
	pool.Start(ctx)

	srv := &http.Server{Addr: ":" + port, Handler: api.NewRouter(db, q), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("http: %v", err)
			stop()
		}
	}()
	log.Printf("qren listening on :%s (workers=%d, redis=%s, db=%s)", port, workers, redisAddr, dbPath)

	<-ctx.Done()
	log.Println("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	pool.Wait()
	log.Println("stopped")
}
