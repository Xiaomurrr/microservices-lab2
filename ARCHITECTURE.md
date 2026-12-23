# Архитектура микросервисной системы (ЛР №9)

## 1. Общая схема (C4 Level 1 / Container Diagram)

```mermaid
flowchart TB
    Client["Клиент / k6 / E2E-скрипт"]

    subgraph Edge["Точка входа"]
        Nginx["Nginx :80<br/>балансировка catalog_backend"]
        GW["API Gateway :8080<br/>JWT + RBAC + Rate Limit + OTel"]
        GQL["GraphQL Gateway :8006"]
    end

    subgraph Business["Бизнес-сервисы"]
        Auth["Auth Service :8001<br/>JWT, RBAC"]
        Cat1["Catalog-1 :8000"]
        Cat2["Catalog-2 :8000"]
        Order["Order Service :8003<br/>CQRS + Event Sourcing + Saga"]
        Pay["Payment Service :8002 / gRPC :50051<br/>Circuit Breaker"]
        Notif["Notification Service :8004"]
        Analyt["Analytics Service :8005<br/>CQRS-агрегаты"]
    end

    subgraph Infra["Инфраструктура"]
        Consul["Consul :8500<br/>Service Discovery"]
        RMQ["RabbitMQ :5672<br/>exchange saga_events"]
        Kafka["Kafka :9092<br/>topic orders-events"]
        ZK["ZooKeeper :2181"]
    end

    subgraph Obs["Observability"]
        Prom["Prometheus :9090"]
        Graf["Grafana :3000"]
        Jaeger["Jaeger :16686"]
        Loki["Loki :3100"] --> Promtail["Promtail"]
    end

    Client -->|"HTTP :80 / :8080"| Nginx
    Client -->|"HTTP :8080"| GW
    Nginx --> GQL
    Nginx -->|"/api/"| GW
    Nginx -->|"/catalog/ (round-robin)"| Cat1
    Nginx -->|"/catalog/ (round-robin)"| Cat2
    Nginx --> Order
    Nginx --> Analyt

    GW --> Auth
    GW -->|"catalog_backend"| Cat1
    GW -->|"catalog_backend"| Cat2
    GW --> Order
    GW --> Pay
    GW --> Notif
    GW --> Analyt

    Order -->|"HTTP /process_payment + gRPC"| Pay
    Order -->|"OrderCreated"| RMQ
    Pay -->|"PaymentCompleted / PaymentFailed"| RMQ
    RMQ -->|"PaymentCompleted"| Order
    RMQ -->|"PaymentCompleted / OrderCancelled"| Notif
    Order -->|"OrderCreated / OrderPaid / OrderCancelled"| Kafka
    Kafka --> Analyt
    ZK --- Kafka

    Auth -.->|"register"| Consul
    Cat1 -.->|"register"| Consul
    Cat2 -.->|"register"| Consul
    Order -.->|"register"| Consul
    Pay -.->|"register"| Consul
    Notif -.->|"register"| Consul
    Analyt -.->|"register"| Consul

    Prom -->|"scrape /metrics"| GW
    Prom -->|"scrape"| Auth
    Prom -->|"scrape"| Cat1
    Prom -->|"scrape"| Cat2
    Prom -->|"scrape"| Order
    Prom -->|"scrape"| Pay
    Prom -->|"scrape"| Notif
    Prom -->|"scrape"| Analyt
    Graf --> Prom
    Graf --> Jaeger
    Graf --> Loki
    Promtail --> Loki
    GW -->|"OTLP traces"| Jaeger
    Order -->|"OTLP traces"| Jaeger
    Pay -->|"OTLP traces"| Jaeger
    Notif -->|"OTLP traces"| Jaeger
```

## 2. Описание сервисов

| Сервис | Зона ответственности | Порт | Технологии |
|---|---|---|---|
| API Gateway | JWT-валидация, RBAC-заголовки `X-User-Id`/`X-User-Role`, rate limiting, маршрутизация, W3C TraceContext, метрики | 8080 | FastAPI, httpx, PyJWT, OpenTelemetry, Prometheus |
| Nginx | Внешний балансировщик (`catalog_backend`: catalog-1, catalog-2), маршрутизация `/api/`, `/auth/`, `/orders/`, `/analytics/`, `/graphql` | 80 | Nginx 1.25-alpine |
| Auth Service | Регистрация, bcrypt-хеширование, выдача JWT (HS256, 60 мин), профиль `/me`, регистрация в Consul | 8001 | FastAPI, passlib/bcrypt, PyJWT, requests |
| Catalog Service (×2) | CRUD товаров, проверка роли `admin` на запись, `instance_id` в ответе, health check, Consul | 8000 (internal) | FastAPI, requests, Prometheus |
| Order Service | CQRS + Event Sourcing (`event_store`, `read_model`), Saga оплаты, Kafka-продюсер/консьюмер, RabbitMQ-консьюмер, gRPC + Circuit Breaker | 8003 / 8000 | FastAPI, confluent-kafka, pika, grpcio, pybreaker |
| Payment Service | Синхронная обработка `/process_payment` (сквозной трейс), gRPC-сервер `:50051`, публикация `PaymentCompleted` в RabbitMQ | 8002 / 50051 | FastAPI, pika, grpcio |
| Notification Service | Подписка на `PaymentCompleted` и `OrderCancelled`, журнал `/notifications`, метрики отправок | 8004 | FastAPI, pika, OpenTelemetry |
| Analytics Service | Консьюмер `orders-events`, агрегация `total_orders`, `total_paid_amount`, `status_counts`, Prometheus Gauges | 8005 | FastAPI, confluent-kafka, Prometheus |
| GraphQL Gateway | GraphQL-фасад над Catalog и Order | 8006 | Strawberry GraphQL, FastAPI |
| Consul | Service Discovery, проверки здоровья сервисов, UI | 8500 | hashicorp/consul 1.17 |
| Kafka + ZooKeeper | Шина событий заказов `orders-events` (CQRS / аналитика) | 9092 / 29092, 2181 | Confluent Platform 7.5.0 |
| RabbitMQ | Saga-события `saga_events` (OrderCreated, PaymentCompleted, OrderCancelled) | 5672 / 15672 | rabbitmq 3.12-management |
| Prometheus / Grafana / Jaeger / Loki / Promtail | Метрики, дашборды, распределённые трассировки, агрегация JSON-логов | 9090 / 3000 / 16686 / 3100 | Prometheus v2.47, Grafana 10.1, Jaeger 1.50, Loki 2.9 |

## 3. Последовательность end-to-end сценария

```mermaid
sequenceDiagram
    autonumber
    participant C as E2E / Kлиент
    participant GW as API Gateway
    participant A as Auth
    participant Cat as Catalog (1|2)
    participant O as Order
    participant P as Payment
    participant R as RabbitMQ
    participant N as Notification
    participant K as Kafka
    participant An as Analytics

    C->>GW: POST /auth/register
    GW->>A: POST /register
    A-->>C: 201 Created
    C->>GW: POST /auth/login
    GW->>A: POST /login
    A-->>C: 200 access_token (JWT)
    C->>GW: GET /products (Bearer JWT)
    GW->>Cat: GET /products
    Cat-->>C: 200 instance_id + products
    C->>GW: POST /orders (Bearer JWT)
    GW->>O: POST /orders
    O->>K: OrderCreated
    O->>P: POST /process_payment (traceparent)
    P-->>O: 200 processed
    O->>R: OrderCreated
    R->>P: PaymentCompleted
    P->>R: PaymentCompleted (traceparent)
    R->>O: PaymentCompleted
    O->>K: OrderPaid (status CONFIRMED)
    O->>R: OrderCancelled? (нет)
    R->>N: PaymentCompleted
    K->>An: OrderCreated / OrderPaid
    C->>GW: GET /orders/{id}
    GW->>O: GET /orders/{id}
    O-->>C: 200 status=CONFIRMED
    C->>GW: GET /notifications
    GW->>N: GET /notifications
    N-->>C: 200 PaymentCompleted
    C->>GW: GET /analytics/summary
    GW->>An: GET /analytics/summary
    An-->>C: 200 total_orders, status_counts.PAID
```

## 4. Ключевые API

| Метод | Путь (через Gateway :8080 / Nginx :80/api/) | Описание |
|---|---|---|
| POST | `/auth/register` | Регистрация (`username`, `password`, `role`) |
| POST | `/auth/login` | Выдача JWT (`access_token`) |
| GET | `/auth/me` | Профиль (требует JWT) |
| GET / POST / DELETE | `/products`, `/products/{id}` | Каталог (запись — только `admin`) |
| POST / GET | `/orders`, `/orders/{id}` | Создание и получение заказа |
| GET | `/orders/{id}/events` | История событий Event Sourcing |
| POST | `/orders/{id}/pay`, `/orders/{id}/cancel` | Оплата / отмена заказа |
| GET | `/notifications` | Журнал уведомлений |
| GET | `/analytics/summary` | Сводная статистика |
| GET | `/health`, `/metrics` | Health check и Prometheus-метрики каждого сервиса |

Swagger: `http://localhost:8080/docs`, `http://localhost:8001/docs`, `http://localhost:8003/docs`.

## 5. Инженерные решения

- **Запуск на чистой машине:** `docker compose up -d --build`, все секреты вынесены в `.env` (шаблон `.env.example`).
- **Порядок старта:** `depends_on` с `condition: service_healthy` для Consul, ZooKeeper, Kafka, RabbitMQ, Jaeger, Loki и всех бизнес-сервисов.
- **Балансировка и отказоустойчивость:** `nginx` и `api-gateway` используют upstream `catalog_backend` с двумя инстансами Catalog (`max_fails=2 fail_timeout=5s`), плюс повтор запроса в Gateway при 502.
- **Сквозная трассировка:** W3C `traceparent` передаётся в HTTP-заголовках и в заголовках сообщений RabbitMQ (`PaymentCompleted` → Notification), поэтому E2E-сценарий виден единым трейсом в Jaeger.
- **Идемпотентность:** в Order Service `PaymentCompleted` обрабатывается только при `status == CREATED`; повторные события не создают дубликат `OrderPaid`.
- **Observability:** единый дашборд Grafana с RPS, p50/p95/p99, error rate, CPU и бизнес-метриками, авто-провISIONING источников Prometheus/Loki/Jaeger.
