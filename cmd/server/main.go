package main

import (
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/task-queue/internal/api"
	"github.com/task-queue/internal/config"
	"github.com/task-queue/internal/handlers"
	"github.com/task-queue/internal/jobmiddleware"
	"github.com/task-queue/internal/queue"
	"github.com/task-queue/internal/ratelimit"
	"github.com/task-queue/internal/scheduler"
	"github.com/task-queue/internal/store"
	"github.com/task-queue/internal/worker"
	"github.com/task-queue/internal/ws"
)

func main() {
	log.Println("Starting Task Queue Service...")

	cfg := config.Load()

	redisQueue, err := queue.NewRedisQueue(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	if err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}
	defer redisQueue.Close()

	pgStore, err := store.NewPostgresStore(cfg.DatabaseURL)
	if err != nil {
		log.Fatalf("Failed to connect to PostgreSQL: %v", err)
	}
	defer pgStore.Close()

	registry := handlers.NewRegistry()
	log.Printf("Registered task types: %v", registry.ListTypes())

	// Rate limiter
	rateLimiter := ratelimit.NewLimiter(redisQueue.Client())
	rateLimiter.SetLimit("send_email", 5)
	rateLimiter.SetLimit("webhook", 10)
	rateLimiter.SetLimit("web_scrape", 3)
	rateLimiter.SetLimit("image_process", 5)

	// WebSocket hub with Redis Pub/Sub for cross-instance event broadcast
	wsHub := ws.NewHub(redisQueue.Client())

	// Worker pool with middleware chain, rate limiter, and live broadcast
	workerPool := worker.NewPool(redisQueue, pgStore, registry, cfg.NumWorkers, cfg.MaxRetries)
	workerPool.SetRateLimiter(rateLimiter)
	workerPool.SetBroadcaster(wsHub)
	workerPool.Use(jobmiddleware.Recovery)
	workerPool.Use(jobmiddleware.Logging)
	workerPool.Use(jobmiddleware.Metrics)
	workerPool.Start()

	// Cron scheduler
	cronScheduler := scheduler.New(pgStore, redisQueue)
	cronScheduler.Start()

	// API
	apiHandler := api.NewHandler(redisQueue, pgStore, registry, workerPool, rateLimiter, cronScheduler, wsHub, cfg.MaxRetries)
	router := api.SetupRoutes(apiHandler)

	addr := ":" + cfg.Port
	log.Printf("Server listening on http://localhost%s", addr)
	log.Printf("Dashboard: http://localhost%s/dashboard", addr)
	log.Printf("API: http://localhost%s/api/jobs", addr)

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("Shutting down...")
		cronScheduler.Stop()
		workerPool.Stop()
		os.Exit(0)
	}()

	if err := http.ListenAndServe(addr, router); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}
}
