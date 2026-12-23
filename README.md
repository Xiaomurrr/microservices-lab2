# Микросервисная экосистема — ЛР №9 (Финальная интеграция и нагрузочное тестирование)

Единая система, объединяющая 6 бизнес-сервисов, API Gateway, Nginx, Kafka, RabbitMQ, Consul и Observability-стек (Prometheus, Grafana, Jaeger, Loki, Promtail). Вся инфраструктура поднимается одной командой `docker compose up -d`.

## Быстрый старт

```bash
git clone https://github.com/Xiaomurrr/microservices-lab2.git
cd microservices-lab2
copy .env.example .env      # Linux/macOS: cp .env.example .env
docker compose up -d --build
docker compose ps
```

Проверка готовности: все контейнеры в статусе `healthy` (Enterprise-сервисы стартуют по `depends_on: condition: service_healthy`).

### Основные адреса

| Компонент | URL | Назначение |
|---|---|---|
| API Gateway | http://localhost:8080 | JWT + RBAC + Rate Limiting + сквозные трассировки |
| Nginx (балансировщик) | http://localhost | `/api/`, `/catalog/`, `/orders/`, `/analytics/`, `/graphql`, `/health` |
| Swagger Gateway | http://localhost:8080/docs | OpenAPI документация |
| Consul UI | http://localhost:8500 | Service Discovery и health-checks |
| Jaeger UI | http://localhost:16686 | Распределённые трассировки |
| Prometheus | http://localhost:9090 | Метрики |
| Grafana | http://localhost:3000 | Дашборд «ЛР9 — Нагрузочное тестирование» (admin/admin) |
| Kafka UI | http://localhost:8081 | Топик `orders-events` |
| RabbitMQManagement | http://localhost:15672 | Exchange `saga_events` (guest/guest) |

## End-to-end сценарий (автоматически)

```bash
python tests/e2e_scenario.py
```

Скрипт выполняет: `POST /auth/register` → `POST /auth/login` (JWT) → `GET /products` → `POST /orders` → ожидание `PaymentCompleted` из RabbitMQ → `GET /orders/{id}` (`CONFIRMED`) → `GET /notifications` → `GET /analytics/summary` (Kafka). Результат сохраняется в `tests/e2e_result.json`.

Дополнительно доступна Postman-коллекция `tests/Postman_Collection_LR9.json` с теми же 7 шагами и авто-проверками.

## Нагрузочное тестирование (k6)

```bash
k6 run tests/load_test.js
```

Профиль: ramping-vus 0 → 20 (20с) → 50 (40с) → 100 (30с) → 0 (15с), итого 105 секунд. Сценарий одного VU: логин → просмотр каталога → создание заказа. Во время теста метрики наблюдаются в Grafana (`http://localhost:3000`, дашборд «ЛР9 — Нагрузочное тестирование»): RPS, p50/p95/p99 latency, error rate, CPU, бизнес-метрики.

> Лимиты Gateway задаются в `.env`: `RATE_LIMIT_GLOBAL` (по умолчанию 1000/900с), `RATE_LIMIT_LOGIN` (100/900с). Для проверки labelling rate limiting используйте `test_rate_limit.py` с лимитами по умолчанию из ЛР7.

## Отказоустойчивость

```bash
docker stop catalog_1
python tests/e2e_scenario.py     # Nginx исключает упавший инстанс и направляет трафик на catalog_2
docker start catalog_1
```

## Переменные окружения (`.env`)

| Переменная | Назначение | По умолчанию |
|---|---|---|
| `JWT_SECRET` | Секрет подписи JWT (должен совпадать в Auth и Gateway) | `lab7_super_secret_key_2026_change_me` |
| `RABBITMQ_USER` / `RABBITMQ_PASSWORD` | Учётные данные RabbitMQ | `guest` / `guest` |
| `GRAFANA_USER` / `GRAFANA_PASSWORD` | Администратор Grafana | `admin` / `admin` |
| `RATE_LIMIT_GLOBAL` / `RATE_LIMIT_LOGIN` / `RATE_LIMIT_WINDOW` | Лимиты API Gateway | `1000` / `100` / `900` |

## Структура проекта

```
api_gateway/          JWT, RBAC, Rate Limiting, Prometheus, OTel, проксирование
auth_service/         Регистрация, логин, JWT, Consul
catalog_service/      CRUD товаров, 2 инстанса, Consul, балансировка Nginx
order_service/        CQRS + Event Sourcing, Saga, Kafka, RabbitMQ, gRPC + Circuit Breaker
payment_service/      HTTP + gRPC, публикация PaymentCompleted в RabbitMQ
notification_service/ Подписка на PaymentCompleted / OrderCancelled, журнал уведомлений
analytics_service/    Consumer Kafka orders-events, агрегаты и Prometheus Gauges
graphql_gateway/      GraphQL фасад
nginx/                Балансировщик catalog_backend, маршрутизация
grafana/              Provisioning источников и дашборд нагрузочного теста
tests/                E2E-скрипт, Postman-коллекция, k6-тест
```

Подробная архитектура — в [ARCHITECTURE.md](ARCHITECTURE.md).
