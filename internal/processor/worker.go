package processor

import (
	"context"
	"fmt"
	"log"
	"sync"

	"github.com/seu-usuario/go-event-stream-processor/internal/cache"
	"github.com/seu-usuario/go-event-stream-processor/internal/event"
	"github.com/seu-usuario/go-event-stream-processor/internal/storage"
)

type Processor struct {
	workerCount int
	eventQueue  chan *event.Event
	storage     storage.Storage
	cache       *cache.RedisCache
	wg          sync.WaitGroup
}

func New(workerCount int, eventQueue chan *event.Event, store storage.Storage, redisCache *cache.RedisCache) *Processor {
	return &Processor{
		workerCount: workerCount,
		eventQueue:  eventQueue,
		storage:     store,
		cache:       redisCache,
	}
}

// Start inicia o pool de workers.
func (p *Processor) Start(ctx context.Context) {
	log.Printf("Starting %d workers", p.workerCount)

	for i := 0; i < p.workerCount; i++ {
		p.wg.Add(1)
		go p.worker(ctx, i)
	}
}

// Stop aguarda todos os workers finalizarem.
func (p *Processor) Stop() {
	log.Println("Stopping workers...")
	p.wg.Wait()
	log.Println("All workers stopped")
}

// worker processa eventos da fila.
func (p *Processor) worker(ctx context.Context, id int) {
	defer p.wg.Done()

	log.Printf("Worker %d started", id)

	for {
		select {
		case <-ctx.Done():
			log.Printf("Worker %d stopping", id)
			return

		case evt, ok := <-p.eventQueue:
			if !ok {
				log.Printf("Worker %d: event queue closed", id)
				return
			}

			if err := p.processEvent(ctx, evt, id); err != nil {
				log.Printf("Worker %d: error processing event %s: %v", id, evt.ID, err)
			}
		}
	}
}

// processEvent processa um único evento.
func (p *Processor) processEvent(ctx context.Context, evt *event.Event, workerID int) error {
	log.Printf("Worker %d: processing event %s (type: %s)", workerID, evt.ID, evt.Type)

	// Salvar evento no MongoDB
	if err := p.storage.Save(evt); err != nil {
		return fmt.Errorf("failed to save event to MongoDB: %w", err)
	}

	log.Printf("Worker %d: event %s saved to MongoDB", workerID, evt.ID)

	// Salvar no cache Redis
	if p.cache != nil {
		if err := p.cache.Set(ctx, evt); err != nil {
			log.Printf("Worker %d: warning - failed to cache event: %v", workerID, err)
		} else {
			log.Printf("Worker %d: event %s cached in Redis", workerID, evt.ID)
		}

		// Incrementar contador por tipo de evento
		counterKey := fmt.Sprintf("event:count:%s", evt.Type)
		if _, err := p.cache.IncrementCounter(ctx, counterKey); err != nil {
			log.Printf("Worker %d: warning - failed to increment counter: %v", workerID, err)
		}
	}

	// Processar baseado no tipo
	switch evt.Type {
	case event.TypeUserCreated:
		return p.handleUserCreated(evt, workerID)
	case event.TypeOrderPlaced:
		return p.handleOrderPlaced(evt, workerID)
	default:
		return p.handleDefault(evt, workerID)
	}
}

// handleUserCreated processa eventos de usuário criado.
func (p *Processor) handleUserCreated(evt *event.Event, workerID int) error {
	userID, ok := evt.Data["user_id"].(string)
	if !ok {
		return fmt.Errorf("invalid user_id in event data")
	}

	log.Printf("Worker %d: user created - ID: %s", workerID, userID)

	// Aqui você adicionaria a lógica real:
	// - Enviar email de boas-vindas
	// - Criar perfil em outro sistema
	// - Publicar em outro tópico

	return nil
}

// handleOrderPlaced processa eventos de pedido criado.
func (p *Processor) handleOrderPlaced(evt *event.Event, workerID int) error {
	orderID, ok := evt.Data["order_id"].(string)
	if !ok {
		return fmt.Errorf("invalid order_id in event data")
	}

	log.Printf("Worker %d: order placed - ID: %s", workerID, orderID)

	// Lógica de processamento do pedido:
	// - Atualizar estoque
	// - Processar pagamento
	// - Notificar vendedor

	return nil
}

func (p *Processor) handleDefault(evt *event.Event, workerID int) error {
	log.Printf("Worker %d: processing generic event type: %s", workerID, evt.Type)
	return nil
}
