package ingestion

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/seu-usuario/go-event-stream-processor/internal/cache"
	"github.com/seu-usuario/go-event-stream-processor/internal/event"
	"github.com/seu-usuario/go-event-stream-processor/internal/storage"
)

type Server struct {
	handler    *Handler
	httpServer *http.Server
	port       int
}

func NewServer(port int, eventQueue chan<- *event.Event, store storage.Storage, redisCache *cache.RedisCache) *Server {
	handler := New(eventQueue, store, redisCache)

	mux := http.NewServeMux()
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			handler.HandleEvent(w, r)
		case http.MethodGet:
			handler.HandleGetAllEvents(w, r)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/events/", handler.HandleGetEvent)
	mux.HandleFunc("/health", handler.HandleHealth)
	mux.HandleFunc("/metrics", handler.HandleMetrics)

	return &Server{
		handler: handler,
		httpServer: &http.Server{
			Addr:         fmt.Sprintf(":%d", port),
			Handler:      mux,
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 10 * time.Second,
		},
		port: port,
	}
}

func (s *Server) Start() error {
	log.Printf("Starting HTTP server on port %d", s.port)
	return s.httpServer.ListenAndServe()
}

func (s *Server) Stop(ctx context.Context) error {
	log.Println("Stopping HTTP server...")
	return s.httpServer.Shutdown(ctx)
}
