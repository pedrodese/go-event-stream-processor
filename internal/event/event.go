package event

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

var (
	ErrInvalidEventType   = errors.New("event type cannot be empty")
	ErrInvalidEventSource = errors.New("event source cannot be empty")
	ErrInvalidEventData   = errors.New("event data cannot be nil")
)

type Event struct {
	ID        string                 `json:"id" bson:"id"`
	Type      string                 `json:"type" bson:"type"`
	Source    string                 `json:"source" bson:"source"`
	Timestamp time.Time              `json:"timestamp" bson:"timestamp"`
	Data      map[string]interface{} `json:"data" bson:"data"`
	Metadata  map[string]string      `json:"metadata,omitempty" bson:"metadata,omitempty"`
}

func New(eventType, source string, data map[string]interface{}) (*Event, error) {
	e := &Event{
		ID:        uuid.New().String(),
		Type:      eventType,
		Source:    source,
		Timestamp: time.Now().UTC(),
		Data:      data,
		Metadata:  make(map[string]string),
	}

	if err := e.Validate(); err != nil {
		return nil, err
	}

	return e, nil
}

func (e *Event) Validate() error {
	if e.Type == "" {
		return ErrInvalidEventType
	}
	if e.Source == "" {
		return ErrInvalidEventSource
	}
	if e.Data == nil {
		return ErrInvalidEventData
	}
	return nil
}

func (e *Event) ToJSON() ([]byte, error) {
	return json.Marshal(e)
}

func FromJSON(data []byte) (*Event, error) {
	var event Event
	if err := json.Unmarshal(data, &event); err != nil {
		return nil, err
	}
	return &event, nil
}

func (e *Event) SetMetadata(key, value string) {
	if e.Metadata == nil {
		e.Metadata = make(map[string]string)
	}
	e.Metadata[key] = value
}

func (e *Event) GetMetadata(key string) string {
	if e.Metadata == nil {
		return ""
	}
	return e.Metadata[key]
}
