import json
import os
import threading
import time
import pika
from fastapi import FastAPI, Response
from opentelemetry import trace, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import set_global_textmap, extract, inject
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import structlog

# LOGGING (JSON)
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
logger = structlog.get_logger("notification_service")

# OPENTELEMETRY INIT
JAEGER_ENDPOINT = os.getenv("JAEGER_ENDPOINT", "http://jaeger:4318/v1/traces")

resource = Resource.create({"service.name": "notification_service"})
provider = TracerProvider(resource=resource)
exporter = OTLPSpanExporter(endpoint=JAEGER_ENDPOINT)
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)

# W3C Trace Context для propagation между сервисами
set_global_textmap(TraceContextTextMapPropagator())

tracer = trace.get_tracer("notification_service")

# PROMETHEUS METRICS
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

# БИЗНЕС-МЕТРИКИ
NOTIFICATIONS_SENT_TOTAL = Counter(
    "notifications_sent_total",
    "Total notifications sent",
    ["event_type", "status"]
)

NOTIFICATION_PROCESSING_TIME = Histogram(
    "notification_processing_seconds",
    "Time to process notification",
    ["event_type"]
)

# FASTAPI APP
app = FastAPI(
    title="Notification Service API",
    description="Микросервис уведомлений. Слушает события и логирует отправку уведомлений. + Observability",
    version="1.0.0"
)

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

# METRICS MIDDLEWARE
@app.middleware("http")
async def metrics_middleware(request, call_next):
    start_time = time.time()
    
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
            service_name="notification_service"
        )
        
        return response
    except Exception as e:
        ERRORS_TOTAL.labels(service="notification_service", error_type=type(e).__name__).inc()
        raise

# METRICS ENDPOINT
@app.get("/metrics")
async def metrics():
    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST
    )

# RABBITMQ HELPERS
def get_rabbitmq_connection():
    """Создание соединения с RabbitMQ"""
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))

def consume_events():
    """Подписка на события для отправки уведомлений"""
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
        
        result = channel.queue_declare(queue='notification_service_queue', durable=True)
        queue_name = result.method.queue
        
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='PaymentCompleted')
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='OrderCancelled')
        
        logger.info(
            "rabbitmq_consumer_subscribed",
            routing_keys=["PaymentCompleted", "OrderCancelled"],
            service_name="notification_service"
        )
        
        def callback(ch, method, properties, body):
            # Извлекаем trace context из headers сообщения
            carrier = {}
            if properties.headers:
                for key, value in properties.headers.items():
                    if isinstance(value, bytes):
                        carrier[key] = value.decode('utf-8')
                    else:
                        carrier[key] = str(value)
            
            ctx = extract(carrier)
            token = context.attach(ctx)
            
            try:
                with tracer.start_as_current_span("send_notification") as span:
                    event = json.loads(body)
                    event_type = method.routing_key
                    order_id = event.get("orderId")
                    
                    span.set_attribute("messaging.routing_key", event_type)
                    span.set_attribute("order.id", order_id)
                    
                    trace_id = format(span.get_span_context().trace_id, '032x')
                    
                    start_time = time.time()
                    
                    logger.info(
                        "notification_processing_started",
                        event_type=event_type,
                        order_id=order_id,
                        trace_id=trace_id,
                        service_name="notification_service"
                    )
                    
                    if event_type == 'PaymentCompleted':
                        transaction_id = event.get("transactionId", "N/A")
                        span.set_attribute("notification.transaction_id", transaction_id)
                        span.set_attribute("notification.type", "payment_success")

                        notifications_log.append({
                            "eventType": event_type,
                            "orderId": order_id,
                            "transactionId": transaction_id,
                            "message": f"Оплата заказа {order_id} успешна (Транзакция: {transaction_id})",
                            "receivedAt": time.strftime("%Y-%m-%dT%H:%M:%S")
                        })

                        logger.info(
                            "notification_sent",
                            event_type=event_type,
                            order_id=order_id,
                            transaction_id=transaction_id,
                            message=f"Оплата заказа {order_id} успешна (Транзакция: {transaction_id})",
                            service_name="notification_service"
                        )
                        
                        NOTIFICATIONS_SENT_TOTAL.labels(
                            event_type="PaymentCompleted",
                            status="success"
                        ).inc()
                        
                    elif event_type == 'OrderCancelled':
                        reason = event.get("reason", "Неизвестная причина")
                        span.set_attribute("notification.cancel_reason", reason)
                        span.set_attribute("notification.type", "order_cancelled")

                        notifications_log.append({
                            "eventType": event_type,
                            "orderId": order_id,
                            "reason": reason,
                            "message": f"Заказ {order_id} отменен. Причина: {reason}",
                            "receivedAt": time.strftime("%Y-%m-%dT%H:%M:%S")
                        })

                        logger.info(
                            "notification_sent",
                            event_type=event_type,
                            order_id=order_id,
                            reason=reason,
                            message=f"Заказ {order_id} отменен. Причина: {reason}",
                            service_name="notification_service"
                        )
                        
                        NOTIFICATIONS_SENT_TOTAL.labels(
                            event_type="OrderCancelled",
                            status="success"
                        ).inc()
                    
                    duration = time.time() - start_time
                    NOTIFICATION_PROCESSING_TIME.labels(event_type=event_type).observe(duration)
                    
                    span.set_attribute("notification.processing_time", duration)
                    
            except Exception as e:
                span.set_attribute("error", True)
                span.set_attribute("error.message", str(e))
                ERRORS_TOTAL.labels(
                    service="notification_service",
                    error_type="notification_processing"
                ).inc()
                
                NOTIFICATIONS_SENT_TOTAL.labels(
                    event_type=event_type if 'event_type' in locals() else "unknown",
                    status="error"
                ).inc()
                
                logger.error(
                    "notification_processing_error",
                    error=str(e),
                    service_name="notification_service"
                )
            finally:
                context.detach(token)
        
        channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
        channel.start_consuming()
        
    except Exception as e:
        logger.error(
            "rabbitmq_subscription_error",
            error=str(e),
            service_name="notification_service"
        )
        threading.Timer(5.0, consume_events).start()

# Запускаем consumer
threading.Thread(target=consume_events, daemon=True).start()

# Журнал отправленных уведомлений (для проверки E2E сценария)
notifications_log = []

# HEALTH CHECK
@app.get("/health")
def health_check():
    return {"status": "healthy", "service": "notification-service", "notifications": len(notifications_log)}

@app.get("/notifications")
def get_notifications():
    return notifications_log

# CONSUL REGISTRATION
import requests
import atexit

CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")

def register_to_consul():
    payload = {
        "Name": "notification-service",
        "ID": "notification-service-1",
        "Address": "notification-service",
        "Port": 8000,
        "Check": {"HTTP": "http://notification-service:8000/health", "Interval": "10s", "Timeout": "5s"}
    }
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/register", json=payload, timeout=2)
        logger.info("consul_registered", service_name="notification_service")
    except Exception as e:
        logger.error("consul_registration_error", error=str(e), service_name="notification_service")

def deregister_from_consul():
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/deregister/notification-service-1", timeout=2)
    except Exception:
        pass

atexit.register(deregister_from_consul)
register_to_consul()