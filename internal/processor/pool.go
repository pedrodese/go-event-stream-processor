package processor

import "github.com/seu-usuario/go-event-stream-processor/internal/event"

type Handler interface {
	Handle(evt *event.Event) error
}

type HandlerFunc func(evt *event.Event) error

func (f HandlerFunc) Handle(evt *event.Event) error {
	return f(evt)
}

type Router struct {
	handlers map[string]Handler
}

func NewRouter() *Router {
	return &Router{
		handlers: make(map[string]Handler),
	}
}

func (r *Router) Register(eventType string, handler Handler) {
	r.handlers[eventType] = handler
}

func (r *Router) RegisterFunc(eventType string, fn HandlerFunc) {
	r.handlers[eventType] = fn
}

func (r *Router) Route(evt *event.Event) error {
	handler, ok := r.handlers[evt.Type]
	if !ok {
		// Handler padrão se não houver específico
		return nil
	}
	return handler.Handle(evt)
}
