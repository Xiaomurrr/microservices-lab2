import json
import os
import uuid
import threading
import pika
import time
import logging
from fastapi import FastAPI, Response
from opentelemetry import trace, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import set_global_textmap, extract, inject
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import structlog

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
logger = structlog.get_logger("payment_service")

JAEGER_ENDPOINT = os.getenv("JAEGER_ENDPOINT", "http://jaeger:4318/v1/traces")

provider = TracerProvider()
exporter = OTLPSpanExporter(endpoint=JAEGER_ENDPOINT)
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)

#  W3C Trace Context для propagation между сервисами
set_global_textmap(TraceContextTextMapPropagator())

tracer = trace.get_tracer("payment_service")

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
PAYMENTS_PROCESSED_TOTAL = Counter(
    "payments_processed_total",
    "Total payments processed",
    ["status"]
)

PAYMENTS_COMPLETED_TOTAL = Counter(
    "payments_completed_total",
    "Total successful payments"
)

PAYMENTS_FAILED_TOTAL = Counter(
    "payments_failed_total",
    "Total failed payments",
    ["reason"]
)

PAYMENT_PROCESSING_TIME = Histogram(
    "payment_processing_seconds",
    "Time to process payment",
    ["status"]
)

app = FastAPI(
    title="Payment Service API",
    description="Микросервис оплаты. Реагирует на события OrderCreated и публикует результаты оплаты. + Observability",
    version="1.0.0"
)

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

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
        
        # Логируем запрос
        current_span = trace.get_current_span()
        trace_id = format(current_span.get_span_context().trace_id, '032x') if current_span.is_recording() else "none"
        
        logger.info(
            "request_processed",
            method=request.method,
            endpoint=request.url.path,
            status=status,
            duration=round(duration, 3),
            trace_id=trace_id,
            service_name="payment_service"
        )
        
        return response
    except Exception as e:
        ERRORS_TOTAL.labels(service="payment_service", error_type=type(e).__name__).inc()
        raise

@app.get("/metrics")
async def metrics():
    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST
    )

def get_rabbitmq_connection():
    """Создание соединения с RabbitMQ"""
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))

def publish_event(routing_key, event_data, trace_context=None):
    """Публикация события в RabbitMQ с propagation trace context"""
    with tracer.start_as_current_span("publish_rabbitmq_event") as span:
        span.set_attribute("messaging.routing_key", routing_key)
        span.set_attribute("messaging.order_id", event_data.get('orderId', 'unknown'))
        
        # Inject trace context в message properties для propagation
        carrier = {}
        inject(carrier)
        
        try:
            connection = get_rabbitmq_connection()
            channel = connection.channel()
            
            channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
            
            # Добавляем trace context в headers сообщения
            headers = {k: v for k, v in carrier.items()}
            
            channel.basic_publish(
                exchange="saga_events",
                routing_key=routing_key,
                body=json.dumps(event_data),
                properties=pika.BasicProperties(
                    delivery_mode=2,
                    content_type='application/json',
                    headers=headers
                )
            )
            connection.close()
            
            span.set_attribute("messaging.status", "published")
            
            logger.info(
                "rabbitmq_event_published",
                routing_key=routing_key,
                order_id=event_data.get('orderId'),
                service_name="payment_service"
            )
        except Exception as e:
            span.set_attribute("error", True)
            span.set_attribute("error.message", str(e))
            ERRORS_TOTAL.labels(service="payment_service", error_type="rabbitmq_publish").inc()
            logger.error(
                "rabbitmq_publish_error",
                routing_key=routing_key,
                error=str(e),
                service_name="payment_service"
            )

def consume_events():
    """Подписка на события от Order Service"""
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
        
        result = channel.queue_declare(queue='payment_service_queue', durable=True)
        queue_name = result.method.queue
        
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='OrderCreated')
        
        logger.info("rabbitmq_consumer_subscribed", routing_key="OrderCreated", service_name="payment_service")
        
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
                with tracer.start_as_current_span("process_payment") as span:
                    event = json.loads(body)
                    order_id = event.get("orderId")
                    total_amount = event.get("totalAmount", 0.0)
                    
                    span.set_attribute("order.id", order_id)
                    span.set_attribute("payment.amount", total_amount)
                    
                    trace_id = format(span.get_span_context().trace_id, '032x')
                    
                    logger.info(
                        "payment_processing_started",
                        order_id=order_id,
                        amount=total_amount,
                        trace_id=trace_id,
                        service_name="payment_service"
                    )
                    
                    PAYMENTS_PROCESSED_TOTAL.labels(status="processing").inc()
                    
                    start_time = time.time()
                    
                    # ДЕТЕРМИНИРОВАННАЯ ЛОГИКА ДЛЯ ДЕМОНСТРАЦИИ КОМПЕНСАЦИИ
                    if total_amount < 0:
                        logger.warning(
                            "payment_rejected",
                            order_id=order_id,
                            reason="Negative total amount",
                            service_name="payment_service"
                        )
                        
                        PAYMENTS_FAILED_TOTAL.labels(reason="negative_amount").inc()
                        PAYMENT_PROCESSING_TIME.labels(status="failed").observe(time.time() - start_time)
                        
                        publish_event('PaymentFailed', {
                            "orderId": order_id,
                            "reason": "Negative total amount"
                        })
                    else:
                        transaction_id = str(uuid.uuid4())
                        
                        span.set_attribute("payment.transaction_id", transaction_id)
                        span.set_attribute("payment.status", "completed")
                        
                        PAYMENTS_COMPLETED_TOTAL.inc()
                        PAYMENT_PROCESSING_TIME.labels(status="success").observe(time.time() - start_time)
                        
                        logger.info(
                            "payment_completed",
                            order_id=order_id,
                            transaction_id=transaction_id,
                            amount=total_amount,
                            trace_id=trace_id,
                            service_name="payment_service"
                        )
                        
                        publish_event('PaymentCompleted', {
                            "orderId": order_id,
                            "transactionId": transaction_id
                        })
                        
            except Exception as e:
                span.set_attribute("error", True)
                span.set_attribute("error.message", str(e))
                ERRORS_TOTAL.labels(service="payment_service", error_type="payment_processing").inc()
                logger.error(
                    "payment_processing_error",
                    error=str(e),
                    service_name="payment_service"
                )
            finally:
                context.detach(token)
        
        channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
        channel.start_consuming()
        
    except Exception as e:
        logger.error("rabbitmq_subscription_error", error=str(e), service_name="payment_service")
        threading.Timer(5.0, consume_events).start()

# Запускаем consumer
threading.Thread(target=consume_events, daemon=True).start()

from concurrent import futures
import grpc
import payment_pb2_grpc
from grpc_server import PaymentServiceServicer

def start_grpc_server():
    try:
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
        payment_pb2_grpc.add_PaymentServiceServicer_to_server(PaymentServiceServicer(), server)
        server.add_insecure_port('[::]:50051')
        server.start()
        logger.info("grpc_server_started", port=50051, service_name="payment_service")
        server.wait_for_termination()
    except Exception as e:
        logger.error("grpc_server_start_error", error=str(e), service_name="payment_service")

threading.Thread(target=start_grpc_server, daemon=True).start()

@app.get("/health")
def health_check():
    return {"status": "healthy", "service": "payment-service"}