package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/seu-usuario/go-event-stream-processor/internal/cache"
	"github.com/seu-usuario/go-event-stream-processor/internal/config"
	"github.com/seu-usuario/go-event-stream-processor/internal/event"
	"github.com/seu-usuario/go-event-stream-processor/internal/ingestion"
	"github.com/seu-usuario/go-event-stream-processor/internal/processor"
	"github.com/seu-usuario/go-event-stream-processor/internal/storage"
)

func main() {
	log.Println("Starting Go Event Stream Processor...")

	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		log.Fatalf("Invalid configuration: %v", err)
	}

	log.Printf("Configuration loaded: Workers=%d, QueueSize=%d, Port=%d",
		cfg.Processor.WorkerCount,
		cfg.Processor.QueueSize,
		cfg.Server.Port,
	)

	log.Println("Connecting to MongoDB...")
	store, err := storage.NewMongoDBStorage(
		cfg.MongoDB.URI,
		cfg.MongoDB.Database,
		cfg.MongoDB.Timeout,
	)
	if err != nil {
		log.Fatalf("Failed to connect to MongoDB: %v", err)
	}
	log.Println("MongoDB connected successfully")
	defer store.Close()

	log.Println("Connecting to Redis...")
	redisCache, err := cache.NewRedisCache(
		cfg.Redis.Addr,
		cfg.Redis.Password,
		cfg.Redis.DB,
		5*time.Minute,
	)
	if err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}
	log.Println("Redis connected successfully")
	defer redisCache.Close()

	eventQueue := make(chan *event.Event, cfg.Processor.QueueSize)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	proc := processor.New(cfg.Processor.WorkerCount, eventQueue, store, redisCache)
	proc.Start(ctx)

	server := ingestion.NewServer(cfg.Server.Port, eventQueue, store, redisCache)
	go func() {
		if err := server.Start(); err != nil {
			log.Fatalf("Failed to start server: %v", err)
		}
	}()

	log.Println("System running. Press Ctrl+C to stop.")
	log.Printf("HTTP Server: http://localhost:%d", cfg.Server.Port)
	log.Println("Endpoints:")
	log.Println("  POST   /events       - Send event")
	log.Println("  GET    /events       - Get all events")
	log.Println("  GET    /events/:id   - Get event by ID")
	log.Println("  GET    /health       - Health check")
	log.Println("  GET    /metrics      - System metrics")

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutdown signal received, stopping gracefully...")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := server.Stop(shutdownCtx); err != nil {
		log.Printf("Error stopping server: %v", err)
	}

	close(eventQueue)

	cancel()

	proc.Stop()

	log.Println("Shutdown complete")
}
