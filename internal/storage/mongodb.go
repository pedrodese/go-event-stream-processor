package storage

import (
	"context"
	"time"

	"github.com/seu-usuario/go-event-stream-processor/internal/event"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type MongoDBStorage struct {
	client     *mongo.Client
	collection *mongo.Collection
	timeout    time.Duration
}

func NewMongoDBStorage(uri, database string, timeout time.Duration) (*MongoDBStorage, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	clientOptions := options.Client().ApplyURI(uri)
	client, err := mongo.Connect(ctx, clientOptions)
	if err != nil {
		return nil, err
	}

	if err := client.Ping(ctx, nil); err != nil {
		return nil, err
	}

	collection := client.Database(database).Collection("events")

	indexModel := mongo.IndexModel{
		Keys: bson.D{
			{Key: "type", Value: 1},
			{Key: "timestamp", Value: -1},
		},
	}

	_, err = collection.Indexes().CreateOne(ctx, indexModel)
	if err != nil {
		return nil, err
	}

	return &MongoDBStorage{
		client:     client,
		collection: collection,
		timeout:    timeout,
	}, nil
}

func (m *MongoDBStorage) Save(evt *event.Event) error {
	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()

	_, err := m.collection.InsertOne(ctx, evt)
	return err
}

func (m *MongoDBStorage) Get(id string) (*event.Event, error) {
	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()

	var evt event.Event
	filter := bson.M{"id": id}

	err := m.collection.FindOne(ctx, filter).Decode(&evt)
	if err == mongo.ErrNoDocuments {
		return nil, ErrEventNotFound
	}
	if err != nil {
		return nil, err
	}

	return &evt, nil
}

func (m *MongoDBStorage) GetAll() ([]*event.Event, error) {
	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()

	cursor, err := m.collection.Find(ctx, bson.M{})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var events []*event.Event
	if err := cursor.All(ctx, &events); err != nil {
		return nil, err
	}

	return events, nil
}

func (m *MongoDBStorage) GetByType(eventType string) ([]*event.Event, error) {
	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()

	filter := bson.M{"type": eventType}
	cursor, err := m.collection.Find(ctx, filter)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	var events []*event.Event
	if err := cursor.All(ctx, &events); err != nil {
		return nil, err
	}

	return events, nil
}

func (m *MongoDBStorage) Delete(id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()

	filter := bson.M{"id": id}
	result, err := m.collection.DeleteOne(ctx, filter)
	if err != nil {
		return err
	}

	if result.DeletedCount == 0 {
		return ErrEventNotFound
	}

	return nil
}

func (m *MongoDBStorage) Count() (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()

	return m.collection.CountDocuments(ctx, bson.M{})
}

func (m *MongoDBStorage) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), m.timeout)
	defer cancel()

	return m.client.Disconnect(ctx)
}
