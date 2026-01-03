package storage

import (
	"errors"

	"github.com/seu-usuario/go-event-stream-processor/internal/event"
)

var (
	ErrEventNotFound = errors.New("event not found")
)

type Storage interface {
	Save(event *event.Event) error
	Get(id string) (*event.Event, error)
	GetAll() ([]*event.Event, error)
	GetByType(eventType string) ([]*event.Event, error)
	Delete(id string) error
	Count() (int64, error)
	Close() error
}
