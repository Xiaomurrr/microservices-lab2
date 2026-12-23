import os
import json
import time
import atexit
import threading
import uuid
from datetime import datetime
from typing import List, Dict, Any, Optional
from contextlib import asynccontextmanager

import requests
import pika
import grpc
import pybreaker
from confluent_kafka import Producer, Consumer, KafkaError
from fastapi import FastAPI, HTTPException, Request, Depends, Response
from pydantic import BaseModel

from opentelemetry import trace, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import set_global_textmap, extract, inject
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import structlog
import psycopg2
from psycopg2.extras import Json

# ===== LOGGING =====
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

# ===== OPENTELEMETRY =====
JAEGER_ENDPOINT = os.getenv("JAEGER_ENDPOINT", "http://jaeger:4318/v1/traces")
resource = Resource.create({"service.name": "order_service"})
provider = TracerProvider(resource=resource)
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=JAEGER_ENDPOINT)))
trace.set_tracer_provider(provider)
set_global_textmap(TraceContextTextMapPropagator())
tracer = trace.get_tracer("order_service")

# ===== PROMETHEUS METRICS =====
HTTP_REQUESTS_TOTAL = Counter("http_requests_total", "Total HTTP requests", ["method", "endpoint", "status"])
HTTP_REQUEST_DURATION = Histogram("http_request_duration_seconds", "HTTP request duration", ["method", "endpoint"])
ERRORS_TOTAL = Counter("errors_total", "Total errors", ["service", "error_type"])
ORDERS_CREATED_TOTAL = Counter("orders_created_total", "Total orders created", ["status"])
ORDERS_PAID_TOTAL = Counter("orders_paid_total", "Total orders paid")
ORDERS_CANCELLED_TOTAL = Counter("orders_cancelled_total", "Total orders cancelled", ["reason"])
PAYMENT_GRPC_CALLS_TOTAL = Counter("payment_grpc_calls_total", "Total gRPC calls to payment", ["status"])

# ===== CONFIG =====
INSTANCE_ID = os.environ.get("INSTANCE_NAME", "order-1")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = "orders-events"
PAYMENT_SERVICE_URL = os.getenv("PAYMENT_SERVICE_URL", "http://payment-service:8000")
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://lab:lab_secret_2026@postgres:5432/microservices"
)

# ===== IN-MEMORY STORES =====
event_store: Dict[str, List[Dict[str, Any]]] = {}
read_model: Dict[str, Dict[str, Any]] = {}

# ===== PYDANTIC MODELS =====
class OrderItem(BaseModel):
    productId: int
    quantity: int

class OrderCreate(BaseModel):
    userId: str
    items: List[OrderItem]
    totalAmount: float

# ===== DB HELPERS =====
_db_pool = None

def get_db():
    global _db_pool
    if _db_pool is None:
        _db_pool = psycopg2.connect(DATABASE_URL)
        _db_pool.autocommit = True
    return _db_pool

def init_postgres():
    """Создать таблицу events и восстановить read_model из БД."""
    for attempt in range(15):
        try:
            conn = psycopg2.connect(DATABASE_URL)
            conn.autocommit = True
            cur = conn.cursor()
            cur.execute("""
                CREATE TABLE IF NOT EXISTS order_events (
                    event_id   TEXT PRIMARY KEY,
                    order_id   TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    payload    JSONB NOT NULL,
                    version    INT NOT NULL,
                    created_at TIMESTAMPTZ DEFAULT now()
                );
                CREATE INDEX IF NOT EXISTS idx_oe_order ON order_events(order_id);
            """)
            cur.execute("""
                SELECT order_id, event_type, payload, version, event_id, created_at
                FROM order_events ORDER BY created_at
            """)
            for oid, et, payload, ver, eid, ts in cur.fetchall():
                event_store.setdefault(oid, []).append({
                    "eventId": eid, "orderId": oid, "eventType": et,
                    "payload": payload, "version": ver,
                    "timestamp": ts.isoformat() if ts else ""
                })
                update_read_model(oid)
            conn.close()
            logger.info("postgres_ready", orders=len(event_store))
            return
        except Exception as e:
            logger.warning("postgres_not_ready", attempt=attempt, error=str(e))
            time.sleep(3)

# ===== EVENT SOURCING =====
def save_event(order_id: str, event_type: str, payload: Dict[str, Any]):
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
    # Запись в PostgreSQL
    try:
        conn = get_db()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO order_events (event_id, order_id, event_type, payload, version) "
            "VALUES (%s,%s,%s,%s,%s) ON CONFLICT (event_id) DO NOTHING",
            (event["eventId"], order_id, event_type, Json(payload), version)
        )
    except Exception as e:
        logger.error("db_write_error", error=str(e))
    logger.info("event_saved", event_type=event_type, order_id=order_id, version=version, service_name="order_service")
    return event

def rehydrate(order_id: str) -> Optional[Dict[str, Any]]:
    if order_id not in event_store:
        return None
    state = {"id": order_id, "userId": None, "createdAt": None, "items": [], "totalAmount": 0.0, "status": "CREATED"}
    for event in event_store[order_id]:
        et = event["eventType"]
        p = event["payload"]
        if et == "OrderCreated":
            state["userId"] = p["userId"]
            state["createdAt"] = p["createdAt"]
            state["items"] = p["items"]
            state["totalAmount"] = p["totalAmount"]
            state["status"] = "CREATED"
        elif et == "OrderPaid":
            state["status"] = "PAID"
            state["paidAt"] = p.get("paidAt")
        elif et == "OrderCancelled":
            state["status"] = "CANCELLED"
            state["cancelledAt"] = p.get("cancelledAt")
            state["cancelReason"] = p.get("reason")
    return state

def update_read_model(order_id: str):
    state = rehydrate(order_id)
    if state:
        read_model[order_id] = state

# ===== FASTAPP APP =====
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_postgres()
    yield

app = FastAPI(
    title="Order Service API",
    description="CQRS + Event Sourcing + Observability + PostgreSQL",
    version="2.1.0",
    root_path="/orders",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

# ===== MIDDLEWARE =====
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
        HTTP_REQUESTS_TOTAL.labels(method=request.method, endpoint=request.url.path, status=status).inc()
        HTTP_REQUEST_DURATION.labels(method=request.method, endpoint=request.url.path).observe(duration)
        current_span = trace.get_current_span()
        trace_id = format(current_span.get_span_context().trace_id, '032x') if current_span.is_recording() else "none"
        logger.info("request_processed", method=request.method, endpoint=request.url.path,
                    status=status, duration=round(duration, 3), trace_id=trace_id, service_name="order_service")
        return response
    except Exception as e:
        ERRORS_TOTAL.labels(service="order_service", error_type=type(e).__name__).inc()
        raise
    finally:
        context.detach(token)

@app.get("/metrics")
async def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

def get_user(request: Request):
    user_id = request.headers.get("X-User-Id")
    role = request.headers.get("X-User-Role")
    if not user_id:
        raise HTTPException(status_code=401, detail="Unauthorized")
    return {"user_id": user_id, "role": role}

# ===== KAFKA =====
def get_kafka_producer() -> Producer:
    return Producer({'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS, 'client.id': 'order-service-producer'})

def publish_event_to_kafka(event: Dict[str, Any]):
    if Producer is None:
        return
    try:
        producer = get_kafka_producer()
        producer.produce(topic=KAFKA_TOPIC, key=event["orderId"],
                         value=json.dumps(event, ensure_ascii=False), callback=lambda err, msg: None)
        producer.flush(timeout=1)
        logger.info("kafka_event_published", event_type=event['eventType'], order_id=event['orderId'], service_name="order_service")
    except Exception as e:
        logger.error("kafka_publish_error", error=str(e), service_name="order_service")

def consume_kafka_events():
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
            logger.error("kafka_consumer_error", error=str(msg.error()), service_name="order_service")
            continue
        try:
            event = json.loads(msg.value().decode('utf-8'))
            order_id = event.get("orderId")
            if order_id:
                update_read_model(order_id)
        except Exception as e:
            logger.error("kafka_consumer_processing_error", error=str(e), service_name="order_service")

KAFKA_ENABLED = os.getenv("KAFKA_ENABLED", "false").lower() == "true"
if KAFKA_ENABLED and Consumer is not None:
    threading.Thread(target=consume_kafka_events, daemon=True).start()

# ===== ROUTES =====
@app.post("/orders", status_code=201)
def create_order(order: OrderCreate, user: dict = Depends(get_user)):
    with tracer.start_as_current_span("create_order") as span:
        order_id = str(uuid.uuid4())
        real_user_id = user["user_id"]
        span.set_attribute("order.id", order_id)
        span.set_attribute("order.user_id", real_user_id)
        span.set_attribute("order.total_amount", order.totalAmount)
        span.set_attribute("order.items_count", len(order.items))

        payload = {
            "userId": real_user_id,
            "items": [{"productId": i.productId, "quantity": i.quantity} for i in order.items],
            "totalAmount": order.totalAmount,
            "createdAt": datetime.utcnow().isoformat()
        }
        event = save_event(order_id, "OrderCreated", payload)
        publish_event_to_kafka(event)

        publish_event_rabbitmq('OrderCreated', {**event, "userId": real_user_id})

        update_read_model(order_id)
        ORDERS_CREATED_TOTAL.labels(status="created").inc()

        try:
            with tracer.start_as_current_span("call_payment_sync") as payment_span:
                carrier = {}
                inject(carrier)
                headers = {"Content-Type": "application/json"}
                headers.update(carrier)
                r = requests.post(
                    f"{PAYMENT_SERVICE_URL}/process_payment",
                    json={"order_id": order_id, "amount": order.totalAmount},
                    headers=headers,
                    timeout=3.0
                )
                payment_span.set_attribute("payment.http_status", r.status_code)
                logger.info("payment_sync_called", order_id=order_id, status=r.status_code, service_name="order_service")
        except Exception as e:
            logger.warning("payment_sync_failed", order_id=order_id, error=str(e), service_name="order_service")

        logger.info("order_created", order_id=order_id, status="CREATED", service_name="order_service")
        return {"message": "Order created", "orderId": order_id, "status": "CREATED"}

@app.post("/orders/{order_id}/pay")
def pay_order(order_id: str, user: dict = Depends(get_user)):
    with tracer.start_as_current_span("pay_order") as span:
        span.set_attribute("order.id", order_id)
        state = rehydrate(order_id)
        if not state:
            raise HTTPException(status_code=404, detail="Заказ не найден")
        if state["status"] == "PAID":
            raise HTTPException(status_code=400, detail="Заказ уже оплачен")
        if state["status"] == "CANCELLED":
            raise HTTPException(status_code=400, detail="Нельзя оплатить отмененный заказ")
        payload = {"paidAt": datetime.utcnow().isoformat(), "totalAmount": state["totalAmount"]}
        event = save_event(order_id, "OrderPaid", payload)
        publish_event_to_kafka(event)
        update_read_model(order_id)
        ORDERS_PAID_TOTAL.inc()
        logger.info("order_paid", order_id=order_id, amount=state["totalAmount"], service_name="order_service")
        return {"message": "Order paid", "orderId": order_id, "status": "PAID"}

@app.post("/orders/{order_id}/cancel")
def cancel_order(order_id: str, reason: str = "Cancelled by user", user: dict = Depends(get_user)):
    with tracer.start_as_current_span("cancel_order") as span:
        span.set_attribute("order.id", order_id)
        span.set_attribute("cancel.reason", reason)
        state = rehydrate(order_id)
        if not state:
            raise HTTPException(status_code=404, detail="Заказ не найден")
        if state["status"] == "CANCELLED":
            raise HTTPException(status_code=400, detail="Заказ уже отменен")
        payload = {
            "cancelledAt": datetime.utcnow().isoformat(),
            "reason": reason,
            "previousStatus": state["status"],
            "refundAmount": state["totalAmount"] if state["status"] == "PAID" else 0.0
        }
        event = save_event(order_id, "OrderCancelled", payload)
        publish_event_to_kafka(event)
        update_read_model(order_id)
        ORDERS_CANCELLED_TOTAL.labels(reason=reason).inc()
        logger.info("order_cancelled", order_id=order_id, reason=reason, service_name="order_service")
        return {"message": "Order cancelled", "orderId": order_id, "status": "CANCELLED"}

@app.get("/orders")
def get_all_orders(user: dict = Depends(get_user)):
    with tracer.start_as_current_span("get_all_orders"):
        return list(read_model.values())

@app.get("/orders/{order_id}")
def get_order_by_id(order_id: str, user: dict = Depends(get_user)):
    with tracer.start_as_current_span("get_order_by_id") as span:
        span.set_attribute("order.id", order_id)
        if order_id not in read_model:
            raise HTTPException(status_code=404, detail="Заказ не найден")
        return read_model[order_id]

@app.get("/orders/{order_id}/events")
def get_order_events(order_id: str, user: dict = Depends(get_user)):
    with tracer.start_as_current_span("get_order_events") as span:
        span.set_attribute("order.id", order_id)
        if order_id not in event_store:
            raise HTTPException(status_code=404, detail="Заказ не найден")
        return event_store[order_id]

@app.get("/health")
def health_check():
    return {"status": "healthy", "instance": INSTANCE_ID,
            "event_store_size": len(event_store), "read_model_size": len(read_model)}

# ===== RABBITMQ =====
def get_rabbitmq_connection():
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))

def publish_event_rabbitmq(routing_key, event_data):
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
        channel.basic_publish(exchange="saga_events", routing_key=routing_key,
                              body=json.dumps(event_data),
                              properties=pika.BasicProperties(delivery_mode=2, content_type='application/json'))
        connection.close()
        logger.info("rabbitmq_event_published", routing_key=routing_key,
                    order_id=event_data.get('orderId'), service_name="order_service")
    except Exception as e:
        logger.error("rabbitmq_publish_error", error=str(e), service_name="order_service")

def consume_rabbitmq_events():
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
                if order_id not in event_store:
                    return
                if event_type == 'PaymentCompleted':
                    state = rehydrate(order_id)
                    if state and state["status"] == "CREATED":
                        payload = {"paidAt": datetime.utcnow().isoformat(),
                                   "totalAmount": state["totalAmount"],
                                   "transactionId": event.get("transactionId")}
                        save_event(order_id, "OrderPaid", payload)
                        publish_event_to_kafka(event_store[order_id][-1])
                        update_read_model(order_id)
                        ORDERS_PAID_TOTAL.inc()
                elif event_type == 'PaymentFailed':
                    state = rehydrate(order_id)
                    if state and state["status"] != "CANCELLED":
                        payload = {"cancelledAt": datetime.utcnow().isoformat(),
                                   "reason": event.get("reason", "Payment failed")}
                        save_event(order_id, "OrderCancelled", payload)
                        publish_event_to_kafka(event_store[order_id][-1])
                        update_read_model(order_id)
                        ORDERS_CANCELLED_TOTAL.labels(reason="payment_failed").inc()
                        cancel_event = {"orderId": order_id, "userId": state["userId"],
                                        "reason": event.get("reason", "Payment failed"),
                                        "cancelledAt": datetime.utcnow().isoformat()}
                        publish_event_rabbitmq('OrderCancelled', cancel_event)
            except Exception as e:
                logger.error("rabbitmq_callback_error", error=str(e), service_name="order_service")

        channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
        channel.start_consuming()
    except Exception as e:
        logger.error("rabbitmq_subscription_error", error=str(e), service_name="order_service")
        threading.Timer(5.0, consume_rabbitmq_events).start()

RABBITMQ_ENABLED = os.getenv("RABBITMQ_ENABLED", "false").lower() == "true"
if RABBITMQ_ENABLED and pika is not None:
    threading.Thread(target=consume_rabbitmq_events, daemon=True).start()

# ===== gRPC + CIRCUIT BREAKER =====
import payment_pb2
import payment_pb2_grpc

class CBLogger(pybreaker.CircuitBreakerListener):
    def state_change(self, breaker, old_state, new_state):
        logger.info("circuit_breaker_state_changed", old_state=str(old_state),
                    new_state=str(new_state), service_name="order_service")

breaker = pybreaker.CircuitBreaker(fail_max=2, reset_timeout=10, listeners=[CBLogger()])

@breaker
def call_payment_grpc(order_id: str, amount: float, simulate_failure: bool):
    with tracer.start_as_current_span("call_payment_grpc") as span:
        span.set_attribute("order.id", order_id)
        span.set_attribute("payment.amount", amount)
        try:
            start = time.time()
            with grpc.insecure_channel('payment-service:50051') as channel:
                stub = payment_pb2_grpc.PaymentServiceStub(channel)
                request = payment_pb2.PaymentRequest(order_id=order_id, amount=amount, simulate_failure=simulate_failure)
                response = stub.CheckPaymentStatus(request, timeout=3.0)
                duration = time.time() - start
                span.set_attribute("grpc.duration", duration)
                span.set_attribute("grpc.status", response.status)
                PAYMENT_GRPC_CALLS_TOTAL.labels(status="success").inc()
                return {"transaction_id": response.transaction_id, "status": response.status, "message": response.message}
        except grpc.RpcError as e:
            span.set_attribute("error", True)
            span.set_attribute("error.message", str(e))
            PAYMENT_GRPC_CALLS_TOTAL.labels(status="error").inc()
            logger.error("grpc_call_error", order_id=order_id, error=str(e), service_name="order_service")
            raise

def get_payment_with_fallback(order_id: str, amount: float, simulate_failure: bool):
    try:
        return call_payment_grpc(order_id, amount, simulate_failure)
    except pybreaker.CircuitBreakerError:
        return {"transaction_id": "fallback-tx", "status": "PROCESSING",
                "message": "Платежная система временно недоступна", "reason": "circuit_open"}
    except grpc.RpcError as e:
        return {"transaction_id": "fallback-tx", "status": "PROCESSING",
                "message": "Платежная система временно недоступна", "reason": "rpc_error"}

@app.get("/check-payment/{order_id}")
def test_circuit_breaker(order_id: str, simulate_failure: bool = False, amount: float = 100.0):
    with tracer.start_as_current_span("test_circuit_breaker"):
        result = get_payment_with_fallback(order_id, amount, simulate_failure)
        return {"circuit_state": str(breaker.current_state), "success": result.get("status") == "SUCCESS", "result": result}

# ===== CONSUL =====
CONSUL_URL = "http://consul:8500"

def register_to_consul():
    payload = {"Name": "order-service", "ID": INSTANCE_ID, "Address": "order-service", "Port": 8000,
               "Check": {"HTTP": "http://order-service:8000/health", "Interval": "10s", "Timeout": "5s"}}
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/register", json=payload)
        logger.info("consul_registered", instance=INSTANCE_ID, service_name="order_service")
    except Exception as e:
        logger.error("consul_registration_error", error=str(e), service_name="order_service")

def deregister_from_consul():
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/deregister/{INSTANCE_ID}")
    except Exception:
        pass

atexit.register(deregister_from_consul)
register_to_consul()













