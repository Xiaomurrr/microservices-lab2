from fastapi import FastAPI, Query, HTTPException, Request, Depends, Response
from pydantic import BaseModel
from typing import List, Optional, Dict, Any
from datetime import datetime
import os
import requests
import atexit
import json
import threading
import uuid
import pika
import grpc
import pybreaker
import time
import logging
from confluent_kafka import Producer, Consumer, KafkaError

# ==================== OBSERVABILITY IMPORTS ====================
from opentelemetry import trace, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import set_global_textmap, extract, inject
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import structlog

# ==================== LOGGING (JSON) ====================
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
logger = structlog.get_logger("order_service")

# ==================== OPENTELEMETRY INIT ====================
JAEGER_ENDPOINT = os.getenv("JAEGER_ENDPOINT", "http://jaeger:4318/v1/traces")

provider = TracerProvider()
exporter = OTLPSpanExporter(endpoint=JAEGER_ENDPOINT)
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)

# ВАЖНО: W3C Trace Context для propagation между сервисами
set_global_textmap(TraceContextTextMapPropagator())

tracer = trace.get_tracer("order_service")

# ==================== PROMETHEUS METRICS ====================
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
ORDERS_CREATED_TOTAL = Counter(
    "orders_created_total",
    "Total orders created",
    ["status"]
)

ORDERS_PAID_TOTAL = Counter(
    "orders_paid_total",
    "Total orders paid"
)

ORDERS_CANCELLED_TOTAL = Counter(
    "orders_cancelled_total",
    "Total orders cancelled",
    ["reason"]
)

PAYMENT_GRPC_CALLS_TOTAL = Counter(
    "payment_grpc_calls_total",
    "Total gRPC calls to payment service",
    ["status"]
)

# ==================== FASTAPI APP ====================
app = FastAPI(
    title="Order Service API (CQRS + Event Sourcing)",
    description="Микросервис заказов с паттернами CQRS и Event Sourcing + Observability",
    version="2.0.0",
    root_path="/orders",
    docs_url="/docs",
    redoc_url="/redoc"
)

INSTANCE_ID = os.environ.get("INSTANCE_NAME", "order-1")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = "orders-events"

# ==================== METRICS MIDDLEWARE ====================
@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start_time = time.time()
    
    # Извлекаем trace context из входящих заголовков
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
            service_name="order_service"
        )
        
        return response
    except Exception as e:
        ERRORS_TOTAL.labels(service="order_service", error_type=type(e).__name__).inc()
        raise
    finally:
        context.detach(token)

# ==================== METRICS ENDPOINT ====================
@app.get("/metrics")
async def metrics():
    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST
    )

# ==================== RBAC (ЛР7) ====================
def get_user(request: Request):
    user_id = request.headers.get("X-User-Id")
    role = request.headers.get("X-User-Role")
    if not user_id:
        raise HTTPException(status_code=401, detail="Unauthorized: нет данных пользователя от Gateway")
    return {"user_id": user_id, "role": role}

# ==================== МОДЕЛИ ДАННЫХ ====================
class OrderItem(BaseModel):
    productId: int
    quantity: int

class OrderCreate(BaseModel):
    userId: str
    items: List[OrderItem]
    totalAmount: float

# ==================== EVENT STORE ====================
event_store: Dict[str, List[Dict[str, Any]]] = {}

def save_event(order_id: str, event_type: str, payload: Dict[str, Any]):
    """Сохраняет событие в Event Store"""
    if order_id not in event_store:
        event_store[order_id] = []
    
    version = len(event_store[order_id]) + 1
    event = {
        "eventId": str(uuid.uuid4()),
        "orderId": order_id,
        "eventType": event_type,
        "payload": payload,
        "timestamp": datetime.utcnow().isoformat(),
        "version": version
    }
    event_store[order_id].append(event)
    
    logger.info(
        "event_saved",
        event_type=event_type,
        order_id=order_id,
        version=version,
        service_name="order_service"
    )
    return event

# ==================== REHYDRATION ====================
def rehydrate(order_id: str) -> Dict[str, Any]:
    """Восстанавливает текущее состояние заказа из событий"""
    if order_id not in event_store:
        return None
    
    state = {
        "id": order_id,
        "userId": None,
        "createdAt": None,
        "items": [],
        "totalAmount": 0.0,
        "status": "CREATED"
    }
    
    for event in event_store[order_id]:
        event_type = event["eventType"]
        payload = event["payload"]
        
        if event_type == "OrderCreated":
            state["userId"] = payload["userId"]
            state["createdAt"] = payload["createdAt"]
            state["items"] = payload["items"]
            state["totalAmount"] = payload["totalAmount"]
            state["status"] = "CREATED"
        
        elif event_type == "OrderPaid":
            state["status"] = "PAID"
            state["paidAt"] = payload.get("paidAt")
        
        elif event_type == "OrderCancelled":
            state["status"] = "CANCELLED"
            state["cancelledAt"] = payload.get("cancelledAt")
            state["cancelReason"] = payload.get("reason")
    
    return state

# ==================== READ MODEL ====================
read_model: Dict[str, Dict[str, Any]] = {}

def update_read_model(order_id: str):
    """Обновляет read-модель после появления нового события"""
    state = rehydrate(order_id)
    if state:
        read_model[order_id] = state
        logger.info(
            "read_model_updated",
            order_id=order_id,
            status=state['status'],
            service_name="order_service"
        )

# ==================== KAFKA PRODUCER ====================
def get_kafka_producer() -> Producer:
    """Создает Kafka Producer"""
    return Producer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'order-service-producer'
    })

def publish_event_to_kafka(event: Dict[str, Any]):
    """Публикует событие в Kafka"""
    if Producer is None:
        return
    try:
        producer = get_kafka_producer()
        if producer is None:
            return
        producer.produce(
            topic=KAFKA_TOPIC,
            key=event["orderId"],
            value=json.dumps(event, ensure_ascii=False),
            callback=lambda err, msg: None
        )
        producer.flush(timeout=1)
        logger.info(
            "kafka_event_published",
            event_type=event['eventType'],
            order_id=event['orderId'],
            service_name="order_service"
        )
    except Exception as e:
        logger.error(
            "kafka_publish_error",
            error=str(e),
            service_name="order_service"
        )

# ==================== KAFKA CONSUMER ====================
def consume_kafka_events():
    """Подписка на Kafka для обновления read-модели"""
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'order-service-read-model',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    })
    
    consumer.subscribe([KAFKA_TOPIC])
    logger.info("kafka_consumer_subscribed", topic=KAFKA_TOPIC, service_name="order_service")
    
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                logger.error("kafka_consumer_error", error=str(msg.error()), service_name="order_service")
                continue
        
        try:
            event = json.loads(msg.value().decode('utf-8'))
            order_id = event.get("orderId")
            if order_id:
                update_read_model(order_id)
        except Exception as e:
            logger.error("kafka_consumer_processing_error", error=str(e), service_name="order_service")

# Запускаем Kafka consumer в отдельном потоке
KAFKA_ENABLED = os.getenv("KAFKA_ENABLED", "false").lower() == "true"
if KAFKA_ENABLED and Consumer is not None:
    threading.Thread(target=consume_kafka_events, daemon=True).start()
else:
    logger.info("kafka_disabled", service_name="order_service")

# ==================== WRITE SIDE (Команды) ====================

@app.post(
    "/orders",
    summary="Создать новый заказ (Command)",
    description="Создает заказ и сохраняет событие OrderCreated в Event Store",
    tags=["Commands - Write Side"],
    responses={
        201: {"description": "Заказ успешно создан"},
        400: {"description": "Некорректные данные заказа"}
    }
)
def create_order(order: OrderCreate, user: dict = Depends(get_user)):
    with tracer.start_as_current_span("create_order") as span:
        order_id = str(uuid.uuid4())
        real_user_id = user["user_id"]
        
        span.set_attribute("order.id", order_id)
        span.set_attribute("order.user_id", real_user_id)
        span.set_attribute("order.total_amount", order.totalAmount)
        span.set_attribute("order.items_count", len(order.items))
        
        logger.info(
            "order_creation_started",
            order_id=order_id,
            user_id=real_user_id,
            total_amount=order.totalAmount,
            service_name="order_service"
        )
        
        payload = {
            "userId": real_user_id,
            "items": [{"productId": item.productId, "quantity": item.quantity} for item in order.items],
            "totalAmount": order.totalAmount,
            "createdAt": datetime.utcnow().isoformat()
        }
        
        # Сохраняем в Event Store
        event = save_event(order_id, "OrderCreated", payload)
        
        # Публикуем в Kafka
        publish_event_to_kafka(event)
        
        # Обновляем read-модель
        update_read_model(order_id)
        
        # БИЗНЕС-МЕТРИКА
        ORDERS_CREATED_TOTAL.labels(status="created").inc()
        
        logger.info(
            "order_created",
            order_id=order_id,
            status="CREATED",
            service_name="order_service"
        )
        
        return {"message": "Order created", "orderId": order_id, "status": "CREATED"}

@app.post(
    "/orders/{order_id}/pay",
    summary="Оплатить заказ (Command)",
    description="Оплачивает заказ и сохраняет событие OrderPaid",
    tags=["Commands - Write Side"],
    responses={
        200: {"description": "Заказ оплачен"},
        404: {"description": "Заказ не найден"},
        400: {"description": "Нельзя оплатить заказ"}
    }
)
def pay_order(order_id: str, user: dict = Depends(get_user)):
    with tracer.start_as_current_span("pay_order") as span:
        span.set_attribute("order.id", order_id)
        
        # Восстанавливаем состояние
        state = rehydrate(order_id)
        if not state:
            logger.warning("order_not_found", order_id=order_id, service_name="order_service")
            raise HTTPException(status_code=404, detail="Заказ не найден")
        
        # Проверяем бизнес-правила
        if state["status"] == "PAID":
            logger.warning("order_already_paid", order_id=order_id, service_name="order_service")
            raise HTTPException(status_code=400, detail="Заказ уже оплачен")
        if state["status"] == "CANCELLED":
            logger.warning("order_cancelled_cannot_pay", order_id=order_id, service_name="order_service")
            raise HTTPException(status_code=400, detail="Нельзя оплатить отмененный заказ")
        
        # Создаем событие
        payload = {
            "paidAt": datetime.utcnow().isoformat(),
            "totalAmount": state["totalAmount"]
        }
        
        # Сохраняем в Event Store
        event = save_event(order_id, "OrderPaid", payload)
        
        # Публикуем в Kafka
        publish_event_to_kafka(event)
        
        # Обновляем read-модель
        update_read_model(order_id)
        
        # БИЗНЕС-МЕТРИКА
        ORDERS_PAID_TOTAL.inc()
        
        logger.info(
            "order_paid",
            order_id=order_id,
            amount=state["totalAmount"],
            service_name="order_service"
        )
        
        return {"message": "Order paid", "orderId": order_id, "status": "PAID"}

@app.post(
    "/orders/{order_id}/cancel",
    summary="Отменить заказ (Command)",
    description="Отменяет заказ и сохраняет событие OrderCancelled",
    tags=["Commands - Write Side"],
    responses={
        200: {"description": "Заказ отменен"},
        404: {"description": "Заказ не найден"},
        400: {"description": "Нельзя отменить заказ"}
    }
)
def cancel_order(order_id: str, reason: str = "Cancelled by user", user: dict = Depends(get_user)):
    with tracer.start_as_current_span("cancel_order") as span:
        span.set_attribute("order.id", order_id)
        span.set_attribute("cancel.reason", reason)
        
        # Восстанавливаем состояние
        state = rehydrate(order_id)
        if not state:
            logger.warning("order_not_found", order_id=order_id, service_name="order_service")
            raise HTTPException(status_code=404, detail="Заказ не найден")
        
        # Проверяем бизнес-правила
        if state["status"] == "CANCELLED":
            logger.warning("order_already_cancelled", order_id=order_id, service_name="order_service")
            raise HTTPException(status_code=400, detail="Заказ уже отменен")
        
        # Создаем событие
        payload = {
            "cancelledAt": datetime.utcnow().isoformat(),
            "reason": reason,
            "previousStatus": state["status"],
            "refundAmount": state["totalAmount"] if state["status"] == "PAID" else 0.0
        }
        
        # Сохраняем в Event Store
        event = save_event(order_id, "OrderCancelled", payload)
        
        # Публикуем в Kafka
        publish_event_to_kafka(event)
        
        # Обновляем read-модель
        update_read_model(order_id)
        
        # БИЗНЕС-МЕТРИКА
        ORDERS_CANCELLED_TOTAL.labels(reason=reason).inc()
        
        logger.info(
            "order_cancelled",
            order_id=order_id,
            reason=reason,
            previous_status=state["status"],
            service_name="order_service"
        )
        
        return {"message": "Order cancelled", "orderId": order_id, "status": "CANCELLED"}

# ==================== READ SIDE (Запросы) ====================

@app.get(
    "/orders",
    summary="Получить все заказы (Query)",
    description="Возвращает список заказов из read-модели",
    tags=["Queries - Read Side"],
    responses={
        200: {"description": "Список заказов"}
    }
)
def get_all_orders(user: dict = Depends(get_user)):
    with tracer.start_as_current_span("get_all_orders"):
        logger.info("orders_listed", count=len(read_model), service_name="order_service")
        return list(read_model.values())

@app.get(
    "/orders/{order_id}",
    summary="Получить заказ по ID (Query)",
    description="Возвращает детали заказа из read-модели",
    tags=["Queries - Read Side"],
    responses={
        200: {"description": "Детали заказа"},
        404: {"description": "Заказ не найден"}
    }
)
def get_order_by_id(order_id: str, user: dict = Depends(get_user)):
    with tracer.start_as_current_span("get_order_by_id") as span:
        span.set_attribute("order.id", order_id)
        
        if order_id not in read_model:
            logger.warning("order_not_found", order_id=order_id, service_name="order_service")
            raise HTTPException(status_code=404, detail="Заказ не найден")
        return read_model[order_id]

@app.get(
    "/orders/{order_id}/events",
    summary="Получить все события заказа",
    description="Возвращает все события из Event Store для заказа",
    tags=["Event Store"],
    responses={
        200: {"description": "Список событий"},
        404: {"description": "Заказ не найден"}
    }
)
def get_order_events(order_id: str, user: dict = Depends(get_user)):
    with tracer.start_as_current_span("get_order_events") as span:
        span.set_attribute("order.id", order_id)
        
        if order_id not in event_store:
            logger.warning("order_events_not_found", order_id=order_id, service_name="order_service")
            raise HTTPException(status_code=404, detail="Заказ не найден")
        return event_store[order_id]

# ==================== HEALTH CHECK ====================

@app.get(
    "/health",
    summary="Проверка здоровья сервиса",
    tags=["Health"]
)
def health_check():
    return {
        "status": "healthy",
        "instance": INSTANCE_ID,
        "event_store_size": len(event_store),
        "read_model_size": len(read_model)
    }

# ==================== RABBITMQ (Saga ЛР4) ====================

def get_rabbitmq_connection():
    """Создание соединения с RabbitMQ"""
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))

def publish_event_rabbitmq(routing_key, event_data):
    """Публикация события в RabbitMQ"""
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
        channel.basic_publish(
            exchange="saga_events",
            routing_key=routing_key,
            body=json.dumps(event_data),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type='application/json'
            )
        )
        connection.close()
        logger.info(
            "rabbitmq_event_published",
            routing_key=routing_key,
            order_id=event_data.get('orderId'),
            service_name="order_service"
        )
    except Exception as e:
        logger.error(
            "rabbitmq_publish_error",
            error=str(e),
            service_name="order_service"
        )

def consume_rabbitmq_events():
    """Подписка на события от Payment Service (Saga)"""
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
        result = channel.queue_declare(queue='order_service_queue', durable=True)
        queue_name = result.method.queue
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='PaymentCompleted')
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='PaymentFailed')
        logger.info("rabbitmq_consumer_subscribed", service_name="order_service")
        
        def callback(ch, method, properties, body):
            try:
                event = json.loads(body)
                event_type = method.routing_key
                order_id = event.get("orderId")
                logger.info(
                    "rabbitmq_event_received",
                    event_type=event_type,
                    order_id=order_id,
                    service_name="order_service"
                )
                
                if order_id not in event_store:
                    logger.warning("order_not_found_in_event_store", order_id=order_id, service_name="order_service")
                    return
                
                # Обработка успешной оплаты
                if event_type == 'PaymentCompleted':
                    state = rehydrate(order_id)
                    if state and state["status"] == "CREATED":
                        payload = {
                            "paidAt": datetime.utcnow().isoformat(),
                            "totalAmount": state["totalAmount"],
                            "transactionId": event.get("transactionId")
                        }
                        save_event(order_id, "OrderPaid", payload)
                        publish_event_to_kafka(event_store[order_id][-1])
                        update_read_model(order_id)
                        ORDERS_PAID_TOTAL.inc()
                        logger.info("order_paid_via_rabbitmq", order_id=order_id, service_name="order_service")
                
                # Обработка ошибки оплаты (КОМПЕНСАЦИЯ)
                elif event_type == 'PaymentFailed':
                    state = rehydrate(order_id)
                    if state and state["status"] != "CANCELLED":
                        payload = {
                            "cancelledAt": datetime.utcnow().isoformat(),
                            "reason": event.get("reason", "Payment failed")
                        }
                        save_event(order_id, "OrderCancelled", payload)
                        publish_event_to_kafka(event_store[order_id][-1])
                        update_read_model(order_id)
                        ORDERS_CANCELLED_TOTAL.labels(reason="payment_failed").inc()
                        logger.info("order_cancelled_via_rabbitmq", order_id=order_id, service_name="order_service")
                        
                        # Публикуем событие OrderCancelled для Notification Service
                        cancel_event = {
                            "orderId": order_id,
                            "userId": state["userId"],
                            "reason": event.get("reason", "Payment failed"),
                            "cancelledAt": datetime.utcnow().isoformat()
                        }
                        publish_event_rabbitmq('OrderCancelled', cancel_event)
                        
            except Exception as e:
                logger.error("rabbitmq_callback_error", error=str(e), service_name="order_service")
        
        channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
        channel.start_consuming()
    except Exception as e:
        logger.error("rabbitmq_subscription_error", error=str(e), service_name="order_service")
        threading.Timer(5.0, consume_rabbitmq_events).start()

# Запускаем RabbitMQ consumer в отдельном потоке
RABBITMQ_ENABLED = os.getenv("RABBITMQ_ENABLED", "false").lower() == "true"
if RABBITMQ_ENABLED and pika is not None:
    threading.Thread(target=consume_rabbitmq_events, daemon=True).start()
else:
    logger.info("rabbitmq_disabled", service_name="order_service")

# ==================== CIRCUIT BREAKER (gRPC ЛР5) ====================

import payment_pb2
import payment_pb2_grpc

class CBLogger(pybreaker.CircuitBreakerListener):
    def state_change(self, breaker, old_state, new_state):
        logger.info(
            "circuit_breaker_state_changed",
            old_state=str(old_state),
            new_state=str(new_state),
            service_name="order_service"
        )

breaker = pybreaker.CircuitBreaker(
    fail_max=2,
    reset_timeout=10,
    listeners=[CBLogger()]
)

@breaker
def call_payment_grpc(order_id: str, amount: float, simulate_failure: bool):
    with tracer.start_as_current_span("call_payment_grpc") as span:
        span.set_attribute("order.id", order_id)
        span.set_attribute("payment.amount", amount)
        
        logger.info(
            "grpc_call_attempt",
            order_id=order_id,
            amount=amount,
            breaker_state=str(breaker.current_state),
            service_name="order_service"
        )
        
        try:
            start_time = time.time()
            with grpc.insecure_channel('payment-service:50051') as channel:
                stub = payment_pb2_grpc.PaymentServiceStub(channel)
                request = payment_pb2.PaymentRequest(
                    order_id=order_id,
                    amount=amount,
                    simulate_failure=simulate_failure
                )
                response = stub.CheckPaymentStatus(request, timeout=3.0)
                duration = time.time() - start_time
                
                span.set_attribute("grpc.duration", duration)
                span.set_attribute("grpc.status", response.status)
                
                PAYMENT_GRPC_CALLS_TOTAL.labels(status="success").inc()
                
                logger.info(
                    "grpc_call_success",
                    order_id=order_id,
                    duration=round(duration, 3),
                    service_name="order_service"
                )
                
                return {
                    "transaction_id": response.transaction_id,
                    "status": response.status,
                    "message": response.message
                }
        except grpc.RpcError as e:
            span.set_attribute("error", True)
            span.set_attribute("error.message", str(e))
            PAYMENT_GRPC_CALLS_TOTAL.labels(status="error").inc()
            logger.error(
                "grpc_call_error",
                order_id=order_id,
                error=str(e),
                service_name="order_service"
            )
            raise

def get_payment_with_fallback(order_id: str, amount: float, simulate_failure: bool):
    try:
        return call_payment_grpc(order_id, amount, simulate_failure)
    except pybreaker.CircuitBreakerError:
        logger.warning(
            "circuit_breaker_open_fallback",
            order_id=order_id,
            service_name="order_service"
        )
        return {
            "transaction_id": "fallback-tx",
            "status": "PROCESSING",
            "message": "Платежная система временно недоступна, попробуйте позже",
            "reason": "circuit_open"
        }
    except grpc.RpcError as e:
        logger.warning(
            "grpc_error_fallback",
            order_id=order_id,
            error=str(e),
            service_name="order_service"
        )
        return {
            "transaction_id": "fallback-tx",
            "status": "PROCESSING",
            "message": "Платежная система временно недоступна, попробуйте позже",
            "reason": "rpc_error"
        }

@app.get(
    "/check-payment/{order_id}",
    summary="Тест Circuit Breaker (ЛР 5)",
    tags=["Testing LR5"]
)
def test_circuit_breaker(order_id: str, simulate_failure: bool = False, amount: float = 100.0):
    with tracer.start_as_current_span("test_circuit_breaker"):
        result = get_payment_with_fallback(order_id, amount, simulate_failure)
        is_success = result.get("status") == "SUCCESS"
        return {
            "circuit_state": str(breaker.current_state),
            "success": is_success,
            "result": result
        }

# ==================== CONSUL REGISTRATION ====================

CONSUL_URL = "http://consul:8500"

def register_to_consul():
    payload = {
        "Name": "order-service",
        "ID": INSTANCE_ID,
        "Address": "order-service",
        "Port": 8000,
        "Check": {
            "HTTP": "http://order-service:8000/orders/health",
            "Interval": "10s",
            "Timeout": "5s"
        }
    }
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/register", json=payload)
        logger.info("consul_registered", instance=INSTANCE_ID, service_name="order_service")
    except Exception as e:
        logger.error("consul_registration_error", error=str(e), service_name="order_service")

def deregister_from_consul():
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/deregister/{INSTANCE_ID}")
        logger.info("consul_deregistered", instance=INSTANCE_ID, service_name="order_service")
    except Exception as e:
        logger.error("consul_deregistration_error", error=str(e), service_name="order_service")

atexit.register(deregister_from_consul)
register_to_consul()