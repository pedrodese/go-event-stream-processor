# Go Event Stream Processor

Sistema de processamento de eventos em tempo real construído em Go, utilizando arquitetura orientada a eventos com MongoDB e Redis.

## Tecnologias

- **Go 1.22+** - Linguagem de programação
- **MongoDB 7.0** - Banco de dados para persistência de eventos
- **Redis 7.2** - Cache em memória e contadores
- **Docker & Docker Compose** - Containerização e orquestração

## Pré-requisitos

- [Docker](https://www.docker.com/get-started) instalado
- [Docker Compose](https://docs.docker.com/compose/install/) instalado
- (Opcional) [Go 1.22+](https://golang.org/dl/) para desenvolvimento local

## Quick Start

### Com Docker (Recomendado)

```bash
# 1. Clone o repositório
git clone https://github.com/seu-usuario/go-event-stream-processor.git
cd go-event-stream-processor

# 2. Suba todos os serviços
docker-compose up -d

# 3. Verifique os logs
docker-compose logs -f app

# 4. Acesse a aplicação
curl http://localhost:8080/health
```

### Sem Docker (Local)

```bash
# 1. Suba apenas MongoDB e Redis
docker-compose up -d mongodb redis

# 2. Instale as dependências
go mod download

# 3. Execute a aplicação
go run cmd/server/main.go
```

## Endpoints da API

| Endpoint | Método | Descrição |
|----------|--------|-----------|
| `/events` | POST | Enviar novo evento |
| `/events` | GET | Listar todos os eventos |
| `/events/:id` | GET | Buscar evento por ID |
| `/health` | GET | Health check (MongoDB + Redis) |
| `/metrics` | GET | Métricas do sistema |

## Exemplos de Uso

### Enviar um Evento

```bash
curl -X POST http://localhost:8080/events \
  -H "Content-Type: application/json" \
  -d '{
    "type": "user.created",
    "source": "user-service",
    "data": {
      "user_id": "123",
      "email": "user@example.com",
      "username": "john_doe"
    }
  }'
```

**Resposta:**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "queued"
}
```

### Listar Eventos

```bash
curl http://localhost:8080/events
```

### Buscar Evento por ID

```bash
curl http://localhost:8080/events/550e8400-e29b-41d4-a716-446655440000
```

### Health Check

```bash
curl http://localhost:8080/health
```

**Resposta:**
```json
{
  "status": "healthy",
  "mongodb": "healthy",
  "redis": "healthy",
  "events_count": 150
}
```

### Métricas

```bash
curl http://localhost:8080/metrics
```

**Resposta:**
```json
{
  "queue_length": 0,
  "queue_capacity": 1000,
  "total_events": 150,
  "event_counters": {
    "user.created": 50,
    "order.placed": 30,
    "payment.processed": 20
  }
}
```

## Arquitetura

Cliente → HTTP API → Event Queue → Worker Pool → MongoDB + Redis
![Diagrama de Arquitetura](docs/go-event-architecture.png)

**Componentes:**

- **HTTP API**: Recebe e valida eventos
- **Event Queue**: Buffered channel (1000 eventos)
- **Worker Pool**: 10 goroutines processando eventos em paralelo
- **MongoDB**: Persistência permanente
- **Redis**: Cache com TTL de 5 minutos + contadores

## Configuração

Configure via variáveis de ambiente ou arquivo `.env`:

```bash
# Server
SERVER_PORT=8080
SERVER_READ_TIMEOUT=10s
SERVER_WRITE_TIMEOUT=10s

# Processor
WORKER_COUNT=10
QUEUE_SIZE=1000

# MongoDB
MONGODB_URI=mongodb://localhost:27017
MONGODB_DATABASE=event_processor
MONGODB_TIMEOUT=10s

# Redis
REDIS_ADDR=localhost:6379
REDIS_PASSWORD=
REDIS_DB=0
```

## Monitoramento

### Logs em Tempo Real

```bash
docker-compose logs -f app
```

### MongoDB (Mongo Express)

- URL: http://localhost:8081
- Usuário: `admin`
- Senha: `admin123`

### Redis (RedisInsight)

- URL: http://localhost:8082

### Métricas em Tempo Real

```bash
watch -n 1 curl -s http://localhost:8080/metrics
```

## Testando

### Com Postman

Importe a collection localizada em: `postman/go-event-stream-processor.postman_collection.json`

### Com cURL

```bash
# Criar 10 eventos de teste
for i in {1..10}; do
  curl -X POST http://localhost:8080/events \
    -H "Content-Type: application/json" \
    -d "{
      \"type\": \"user.created\",
      \"source\": \"test\",
      \"data\": {
        \"user_id\": \"user-$i\",
        \"email\": \"user$i@example.com\"
      }
    }"
  sleep 0.1
done

# Verificar resultados
curl http://localhost:8080/metrics
```

## Comandos Úteis

```bash
# Rebuild e restart
docker-compose up -d --build

# Ver logs de um serviço específico
docker-compose logs -f mongodb
docker-compose logs -f redis

# Parar tudo
docker-compose down

# Parar e remover volumes
docker-compose down -v

# Acessar MongoDB CLI
docker exec -it mongodb mongosh event_processor

# Acessar Redis CLI
docker exec -it redis redis-cli

# Build local
go build -o bin/server cmd/server/main.go


## Troubleshooting

### Porta 8080 já em uso

```bash
# Mudar porta no docker-compose.yml ou .env
SERVER_PORT=8081
```

### MongoDB não conecta

```bash
# Verificar se está rodando
docker-compose ps mongodb

# Ver logs
docker-compose logs mongodb

# Restart
docker-compose restart mongodb
```

### Redis não conecta

```bash
# Verificar se está rodando
docker-compose ps redis

# Ver logs
docker-compose logs redis

# Restart
docker-compose restart redis
```

### Fila de eventos cheia

Aumente o tamanho da fila no `.env`:
```bash
QUEUE_SIZE=5000
```

Ou aumente o número de workers:
```bash
WORKER_COUNT=20
```