package ingestion

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"

	"github.com/seu-usuario/go-event-stream-processor/internal/cache"
	"github.com/seu-usuario/go-event-stream-processor/internal/event"
	"github.com/seu-usuario/go-event-stream-processor/internal/storage"
)

type Handler struct {
	eventQueue chan<- *event.Event
	storage    storage.Storage
	cache      *cache.RedisCache
}

func New(eventQueue chan<- *event.Event, store storage.Storage, redisCache *cache.RedisCache) *Handler {
	return &Handler{
		eventQueue: eventQueue,
		storage:    store,
		cache:      redisCache,
	}
}

func (h *Handler) HandleEvent(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var evt event.Event
	if err := json.NewDecoder(r.Body).Decode(&evt); err != nil {
		log.Printf("Error decoding event: %v", err)
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	defer r.Body.Close()

	if evt.ID == "" {
		newEvt, err := event.New(evt.Type, evt.Source, evt.Data)
		if err != nil {
			log.Printf("Invalid event: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		evt = *newEvt
	} else {
		if err := evt.Validate(); err != nil {
			log.Printf("Invalid event: %v", err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	}

	select {
	case h.eventQueue <- &evt:
		log.Printf("Event queued: %s (type: %s)", evt.ID, evt.Type)
		w.WriteHeader(http.StatusAccepted)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"id":     evt.ID,
			"status": "queued",
		})
	default:
		log.Printf("Event queue full, rejecting event: %s", evt.ID)
		http.Error(w, "queue is full", http.StatusServiceUnavailable)
	}
}

func (h *Handler) HandleGetEvent(w http.ResponseWriter, r *http.Request) {
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/events/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		http.Error(w, "event ID is required", http.StatusBadRequest)
		return
	}
	id := parts[0]

	ctx := context.Background()

	if h.cache != nil {
		cachedEvt, err := h.cache.Get(ctx, id)
		if err == nil && cachedEvt != nil {
			log.Printf("Event %s found in cache", id)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Cache", "HIT")
			json.NewEncoder(w).Encode(cachedEvt)
			return
		}
	}

	evt, err := h.storage.Get(id)
	if err != nil {
		if err == storage.ErrEventNotFound {
			http.Error(w, "event not found", http.StatusNotFound)
			return
		}
		log.Printf("Error getting event: %v", err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	if h.cache != nil {
		if err := h.cache.Set(ctx, evt); err != nil {
			log.Printf("Warning: failed to cache event: %v", err)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Cache", "MISS")
	json.NewEncoder(w).Encode(evt)
}

func (h *Handler) HandleGetAllEvents(w http.ResponseWriter, r *http.Request) {
	events, err := h.storage.GetAll()
	if err != nil {
		log.Printf("Error getting all events: %v", err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"total":  len(events),
		"events": events,
	})
}

func (h *Handler) HandleHealth(w http.ResponseWriter, r *http.Request) {
	ctx := context.Background()

	health := map[string]interface{}{
		"status": "healthy",
	}

	count, err := h.storage.Count()
	if err != nil {
		health["mongodb"] = "unhealthy"
		health["status"] = "degraded"
	} else {
		health["mongodb"] = "healthy"
		health["events_count"] = count
	}

	if h.cache != nil {
		_, err := h.cache.GetCounter(ctx, "test")
		if err != nil {
			health["redis"] = "unhealthy"
			health["status"] = "degraded"
		} else {
			health["redis"] = "healthy"
		}
	}

	w.Header().Set("Content-Type", "application/json")
	if health["status"] == "degraded" {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	json.NewEncoder(w).Encode(health)
}

func (h *Handler) HandleMetrics(w http.ResponseWriter, r *http.Request) {
	ctx := context.Background()

	count, _ := h.storage.Count()

	metrics := map[string]interface{}{
		"queue_length":   len(h.eventQueue),
		"queue_capacity": cap(h.eventQueue),
		"total_events":   count,
	}

	if h.cache != nil {
		eventTypes := []string{
			event.TypeUserCreated,
			event.TypeUserUpdated,
			event.TypeUserDeleted,
			event.TypeOrderPlaced,
			event.TypeOrderCancelled,
			event.TypePaymentProcessed,
		}

		counters := make(map[string]int64)
		for _, eventType := range eventTypes {
			key := "event:count:" + eventType
			count, err := h.cache.GetCounter(ctx, key)
			if err == nil {
				counters[eventType] = count
			}
		}
		metrics["event_counters"] = counters
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(metrics)
}
