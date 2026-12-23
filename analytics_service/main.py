import os
import json
import time
import threading
import requests
import atexit
from typing import Dict, Any
from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import BaseModel

from confluent_kafka import Consumer, KafkaError

# Observability imports
from opentelemetry import trace, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import set_global_textmap, extract
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
import structlog

# JSON Logging configuration
structlog.configure(
    processors=[
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer(),
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
)
logger = structlog.get_logger("analytics_service")

# OpenTelemetry initialization
JAEGER_ENDPOINT = os.getenv("JAEGER_ENDPOINT", "http://jaeger:4318/v1/traces")
resource = Resource.create({"service.name": "analytics_service"})
provider = TracerProvider(resource=resource)
exporter = OTLPSpanExporter(endpoint=JAEGER_ENDPOINT)
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)
set_global_textmap(TraceContextTextMapPropagator())
tracer = trace.get_tracer("analytics_service")

# Prometheus metrics
HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["method", "endpoint", "status"]
)
HTTP_REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "endpoint"]
)
ERRORS_TOTAL = Counter(
    "errors_total",
    "Total errors",
    ["service", "error_type"]
)

# Business metrics
KAFKA_EVENTS_PROCESSED_TOTAL = Counter(
    "kafka_events_processed_total",
    "Total Kafka events processed",
    ["event_type"]
)
KAFKA_EVENTS_ERRORS_TOTAL = Counter(
    "kafka_events_errors_total",
    "Total Kafka event processing errors"
)

# Gauges для live-статистики
GAUGE_TOTAL_ORDERS = Gauge(
    "analytics_total_orders",
    "Current total orders count"
)
GAUGE_TOTAL_PAID_AMOUNT = Gauge(
    "analytics_total_paid_amount",
    "Current total paid amount"
)
GAUGE_AVERAGE_ORDER_AMOUNT = Gauge(
    "analytics_average_order_amount",
    "Current average order amount"
)
GAUGE_ORDERS_CREATED = Gauge(
    "analytics_orders_created",
    "Current orders in CREATED status"
)
GAUGE_ORDERS_PAID = Gauge(
    "analytics_orders_paid",
    "Current orders in PAID status"
)
GAUGE_ORDERS_CANCELLED = Gauge(
    "analytics_orders_cancelled",
    "Current orders in CANCELLED status"
)

app = FastAPI(
    title="Analytics Service API",
    description="Сервис аналитики, агрегирующий данные из Kafka-топика orders-events. + Observability",
    version="1.0.0",
    root_path="/analytics",
    docs_url="/docs",
    redoc_url="/redoc"
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "orders-events"
INSTANCE_ID = os.environ.get("INSTANCE_NAME", "analytics-1")

# Храним текущее состояние каждого заказа
orders_state: Dict[str, Dict[str, Any]] = {}

# Итоговая статистика
stats = {
    "total_orders": 0,
    "total_paid_amount": 0.0,
    "status_counts": {"CREATED": 0, "PAID": 0, "CANCELLED": 0},
    "average_order_amount": 0.0
}

# Metrics middleware
@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start_time = time.time()
    carrier = dict(request.headers)
    ctx = extract(carrier)
    token = context.attach(ctx)

    try:
        response = await call_next(request)
        duration = time.time() - start_time
        status = str(response.status_code)

        HTTP_REQUESTS_TOTAL.labels(
            method=request.method,
            endpoint=request.url.path,
            status=status
        ).inc()
        HTTP_REQUEST_DURATION.labels(
            method=request.method,
            endpoint=request.url.path
        ).observe(duration)

        current_span = trace.get_current_span()
        trace_id = format(current_span.get_span_context().trace_id, '032x') if current_span.is_recording() else "none"

        logger.info(
            "request_processed",
            method=request.method,
            endpoint=request.url.path,
            status=status,
            duration=round(duration, 3),
            trace_id=trace_id,
            service_name="analytics_service"
        )
        return response
    except Exception as e:
        ERRORS_TOTAL.labels(service="analytics_service", error_type=type(e).__name__).inc()
        raise
    finally:
        context.detach(token)

# Metrics endpoint
@app.get("/metrics")
async def metrics():
    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST
    )

def update_gauges():
    """Обновляет Prometheus Gauges текущими значениями статистики"""
    GAUGE_TOTAL_ORDERS.set(stats["total_orders"])
    GAUGE_TOTAL_PAID_AMOUNT.set(stats["total_paid_amount"])
    GAUGE_AVERAGE_ORDER_AMOUNT.set(stats["average_order_amount"])
    GAUGE_ORDERS_CREATED.set(stats["status_counts"]["CREATED"])
    GAUGE_ORDERS_PAID.set(stats["status_counts"]["PAID"])
    GAUGE_ORDERS_CANCELLED.set(stats["status_counts"]["CANCELLED"])

def process_event(event: Dict[str, Any]):
    """Обработка события и обновление статистики"""
    order_id = event.get("orderId")
    event_type = event.get("eventType")
    payload = event.get("payload", {})

    if not order_id or not event_type:
        return

    with tracer.start_as_current_span("process_kafka_event") as span:
        span.set_attribute("kafka.event_type", event_type)
        span.set_attribute("kafka.order_id", order_id)
        span.set_attribute("kafka.topic", KAFKA_TOPIC)

        logger.info(
            "kafka_event_processing",
            event_type=event_type,
            order_id=order_id,
            service_name="analytics_service"
        )

        if event_type == "OrderCreated":
            amount = payload.get("totalAmount", 0.0)
            orders_state[order_id] = {"status": "CREATED", "amount": amount}
            stats["total_orders"] += 1
            stats["status_counts"]["CREATED"] += 1

            span.set_attribute("order.amount", amount)
            KAFKA_EVENTS_PROCESSED_TOTAL.labels(event_type="OrderCreated").inc()

        elif event_type == "OrderPaid":
            if order_id in orders_state:
                old_status = orders_state[order_id]["status"]
                stats["status_counts"][old_status] -= 1

                orders_state[order_id]["status"] = "PAID"
                stats["status_counts"]["PAID"] += 1
                stats["total_paid_amount"] += orders_state[order_id]["amount"]

                span.set_attribute("order.amount", orders_state[order_id]["amount"])
                KAFKA_EVENTS_PROCESSED_TOTAL.labels(event_type="OrderPaid").inc()

        elif event_type == "OrderCancelled":
            if order_id in orders_state:
                old_status = orders_state[order_id]["status"]
                stats["status_counts"][old_status] -= 1

                orders_state[order_id]["status"] = "CANCELLED"
                stats["status_counts"]["CANCELLED"] += 1

                KAFKA_EVENTS_PROCESSED_TOTAL.labels(event_type="OrderCancelled").inc()

        # Пересчет среднего чека
        if stats["total_orders"] > 0:
            total_amount = sum(o["amount"] for o in orders_state.values())
            stats["average_order_amount"] = round(total_amount / stats["total_orders"], 2)
        else:
            stats["average_order_amount"] = 0.0

        # Обновляем Gauges для Prometheus
        update_gauges()

        logger.info(
            "kafka_event_processed",
            event_type=event_type,
            order_id=order_id,
            total_orders=stats["total_orders"],
            service_name="analytics_service"
        )

# KAFKA CONSUMER
def consume_kafka_events():
    """Подписка на топик orders-events"""
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'analytics-service-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    })

    consumer.subscribe([KAFKA_TOPIC])
    logger.info(
        "kafka_consumer_subscribed",
        topic=KAFKA_TOPIC,
        group_id="analytics-service-group",
        service_name="analytics_service"
    )

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                logger.error(
                    "kafka_consumer_error",
                    error=str(msg.error()),
                    service_name="analytics_service"
                )
                KAFKA_EVENTS_ERRORS_TOTAL.inc()
                continue

        carrier = {}
        try:
            # Извлекаем trace context из Kafka-заголовков (сквозной трейс Saga)
            if msg.headers():
                for k, v in msg.headers():
                    carrier[k] = v.decode('utf-8') if isinstance(v, bytes) else str(v)
            ctx = extract(carrier)
            token = context.attach(ctx)
            try:
                event = json.loads(msg.value().decode('utf-8'))
                process_event(event)
            finally:
                context.detach(token)
        except Exception as e:
            logger.error(
                "kafka_event_processing_error",
                error=str(e),
                service_name="analytics_service"
            )
            KAFKA_EVENTS_ERRORS_TOTAL.inc()

# Запуск consumer в фоновом потоке
threading.Thread(target=consume_kafka_events, daemon=True).start()

# API ENDPOINTS
@app.get("/summary")
def get_analytics_summary():
    with tracer.start_as_current_span("get_analytics_summary"):
        logger.info(
            "analytics_summary_requested",
            total_orders=stats["total_orders"],
            service_name="analytics_service"
        )
        return {
            "total_orders": stats["total_orders"],
            "total_paid_amount": stats["total_paid_amount"],
            "status_counts": stats["status_counts"],
            "average_order_amount": stats["average_order_amount"]
        }

@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "instance": INSTANCE_ID,
        "tracked_orders": len(orders_state)
    }

# CONSUL REGISTRATION
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")

def register_to_consul():
    payload = {
        "Name": "analytics-service",
        "ID": INSTANCE_ID,
        "Address": "analytics-service",
        "Port": 8000,
        "Check": {
            "HTTP": "http://analytics-service:8000/health",
            "Interval": "10s",
            "Timeout": "5s"
        }
    }
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/register", json=payload)
        logger.info("consul_registered", instance_id=INSTANCE_ID, service_name="analytics_service")
    except Exception as e:
        logger.error("consul_registration_error", error=str(e), service_name="analytics_service")

def deregister_from_consul():
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/deregister/{INSTANCE_ID}")
        logger.info("consul_deregistered", instance_id=INSTANCE_ID, service_name="analytics_service")
    except Exception as e:
        logger.error("consul_deregistration_error", error=str(e), service_name="analytics_service")

atexit.register(deregister_from_consul)
register_to_consul()