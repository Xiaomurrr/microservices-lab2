from fastapi import FastAPI, Query, HTTPException, Request, Depends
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
from confluent_kafka import Producer, Consumer, KafkaError

app = FastAPI(
    title="Order Service API (CQRS + Event Sourcing)",
    description="Микросервис заказов с паттернами CQRS и Event Sourcing",
    version="2.0.0",
    root_path="/orders",
    docs_url="/docs",
    redoc_url="/redoc"
)

INSTANCE_ID = os.environ.get("INSTANCE_NAME", "order-1")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = "orders-events"

#RBAC (ЛР7)
def get_user(request: Request):
    user_id = request.headers.get("X-User-Id")
    role = request.headers.get("X-User-Role")
    if not user_id:
        raise HTTPException(status_code=401, detail="Unauthorized: нет данных пользователя от Gateway")
    return {"user_id": user_id, "role": role}

# МОДЕЛИ ДАННЫХ

class OrderItem(BaseModel):
    productId: int
    quantity: int

class OrderCreate(BaseModel):
    userId: str
    items: List[OrderItem]
    totalAmount: float

# EVENT STORE (Хранилище событий)

event_store: Dict[str, List[Dict[str, Any]]] = {}  # orderId -> список событий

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
    print(f"[EVENT STORE] Сохранено событие: {event_type} для orderId={order_id}, version={version}")
    return event


#  REHYDRATION (Восстановление состояния)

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

# READ MODEL (Отдельное хранилище для чтения)

read_model: Dict[str, Dict[str, Any]] = {}  # orderId -> текущее состояние

def update_read_model(order_id: str):
    """Обновляет read-модель после появления нового события"""
    state = rehydrate(order_id)
    if state:
        read_model[order_id] = state
        print(f"[READ MODEL] Обновлено: orderId={order_id}, status={state['status']}")

#  KAFKA PRODUCER (Публикация событий)

def get_kafka_producer() -> Producer:
    """Создает Kafka Producer"""
    return Producer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'client.id': 'order-service-producer'
    })

def publish_event_to_kafka(event: Dict[str, Any]):
    """Публикует событие в Kafka. Безопасно пропускает, если Kafka недоступна."""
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
        producer.flush(timeout=1)  # ← ГЛАВНАЯ ПРАВКА: 1 сек вместо бесконечности
        print(f"[KAFKA] Опубликовано: {event['eventType']}")
    except Exception as e:
        print(f"[KAFKA] Пропуск (Kafka недоступна): {type(e).__name__}")
# KAFKA CONSUMER (Обновление Read Model)

def consume_kafka_events():
    """Подписка на Kafka для обновления read-модели"""
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'order-service-read-model',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True
    })
    
    consumer.subscribe([KAFKA_TOPIC])
    print(f"[KAFKA CONSUMER] Подписка на топик: {KAFKA_TOPIC}")
    
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"[KAFKA CONSUMER] Ошибка: {msg.error()}")
                continue
        
        try:
            event = json.loads(msg.value().decode('utf-8'))
            order_id = event.get("orderId")
            if order_id:
                update_read_model(order_id)
        except Exception as e:
            print(f"[KAFKA CONSUMER] Ошибка обработки: {e}")

# Запускаем Kafka consumer в отдельном потоке
KAFKA_ENABLED = os.getenv("KAFKA_ENABLED", "false").lower() == "true"
if KAFKA_ENABLED and Consumer is not None:
    threading.Thread(target=consume_kafka_events, daemon=True).start()
else:
    print("[KAFKA] Отключена локально (KAFKA_ENABLED=false) — consumer пропущен")

# WRITE SIDE (Команды)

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
    order_id = str(uuid.uuid4())

    # userId берём из JWT (через заголовок Gateway),
    real_user_id = user["user_id"]

    payload = {
        "userId": real_user_id,  # ← был order.userId, теперь из токена
        "items": [{"productId": item.productId, "quantity": item.quantity} for item in order.items],
        "totalAmount": order.totalAmount,
        "createdAt": datetime.utcnow().isoformat()
    }
    
    # Сохраняем в Event Store
    event = save_event(order_id, "OrderCreated", payload)
    
    # Публикуем в Kafka
    publish_event_to_kafka(event)
    
    # Асинхронно обновится read-модель через Kafka consumer
    # Для демо можно обновить сразу:
    update_read_model(order_id)
    
    print(f"[WRITE SIDE] Создан заказ {order_id} со статусом CREATED")
    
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
    # Восстанавливаем состояние
    state = rehydrate(order_id)
    if not state:
        raise HTTPException(status_code=404, detail="Заказ не найден")
    
    # Проверяем бизнес-правила
    if state["status"] == "PAID":
        raise HTTPException(status_code=400, detail="Заказ уже оплачен")
    if state["status"] == "CANCELLED":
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
    
    print(f"[WRITE SIDE] Заказ {order_id} оплачен")
    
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
    # Восстанавливаем состояние
    state = rehydrate(order_id)
    if not state:
        raise HTTPException(status_code=404, detail="Заказ не найден")
    
    # Проверяем бизнес-правила
    if state["status"] == "CANCELLED":
        raise HTTPException(status_code=400, detail="Заказ уже отменен")
    
    # Разрешаем отмену даже оплаченных заказов (возврат средств)
    # if state["status"] == "PAID":
    #     raise HTTPException(status_code=400, detail="Нельзя отменить оплаченный заказ")
    
    # Создаем событие
    payload = {
        "cancelledAt": datetime.utcnow().isoformat(),
        "reason": reason,
        "previousStatus": state["status"],  # Запоминаем предыдущий статус
        "refundAmount": state["totalAmount"] if state["status"] == "PAID" else 0.0  # Сумма возврата
    }
    
    # Сохраняем в Event Store
    event = save_event(order_id, "OrderCancelled", payload)
    
    # Публикуем в Kafka
    publish_event_to_kafka(event)
    
    # Обновляем read-модель
    update_read_model(order_id)
    
    print(f"[WRITE SIDE] Заказ {order_id} отменен (предыдущий статус: {state['status']})")
    
    return {"message": "Order cancelled", "orderId": order_id, "status": "CANCELLED"}

# READ SIDE (Запросы)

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
    """Читает данные ТОЛЬКО из read-модели"""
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
    """Читает данные ТОЛЬКО из read-модели"""
    if order_id not in read_model:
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
    """Прямой доступ к Event Store (для демонстрации)"""
    if order_id not in event_store:
        raise HTTPException(status_code=404, detail="Заказ не найден")
    return event_store[order_id]

# HEALTH CHECK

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

# RABBITMQ (Saga ЛР4)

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
        print(f"[RABBITMQ] Опубликовано событие: {routing_key} для orderId={event_data.get('orderId')}")
    except Exception as e:
        print(f"[RABBITMQ] Ошибка публикации: {e}")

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
        print("[RABBITMQ] Подписка на события: PaymentCompleted, PaymentFailed")
        
        def callback(ch, method, properties, body):
            try:
                event = json.loads(body)
                event_type = method.routing_key
                order_id = event.get("orderId")
                print(f"[RABBITMQ] Получено событие: {event_type} для orderId={order_id}")
                
                if order_id not in event_store:
                    print(f"[RABBITMQ] Заказ {order_id} не найден в Event Store")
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
                        print(f"[RABBITMQ] Заказ {order_id} переведен в статус PAID")
                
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
                        print(f"[RABBITMQ] Заказ {order_id} переведен в статус CANCELLED (компенсация)")
                        
                        # Публикуем событие OrderCancelled для Notification Service
                        cancel_event = {
                            "orderId": order_id,
                            "userId": state["userId"],
                            "reason": event.get("reason", "Payment failed"),
                            "cancelledAt": datetime.utcnow().isoformat()
                        }
                        publish_event_rabbitmq('OrderCancelled', cancel_event)
                        
            except Exception as e:
                print(f"[RABBITMQ] Ошибка обработки события: {e}")
        
        channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
        channel.start_consuming()
    except Exception as e:
        print(f"[RABBITMQ] Ошибка подписки: {e}")
        threading.Timer(5.0, consume_rabbitmq_events).start()

# Запускаем RabbitMQ consumer в отдельном потоке
RABBITMQ_ENABLED = os.getenv("RABBITMQ_ENABLED", "false").lower() == "true"
if RABBITMQ_ENABLED and pika is not None:
    threading.Thread(target=consume_rabbitmq_events, daemon=True).start()
else:
    print("[RABBITMQ] Отключена локально (RABBITMQ_ENABLED=false) — consumer пропущен")
# CIRCUIT BREAKER (gRPC ЛР5)

import payment_pb2
import payment_pb2_grpc

class CBLogger(pybreaker.CircuitBreakerListener):
    def state_change(self, breaker, old_state, new_state):
        print(f"[ORDER CB] СОСТОЯНИЕ ИЗМЕНЕНО: {old_state} -> {new_state}")

breaker = pybreaker.CircuitBreaker(
    fail_max=2,
    reset_timeout=10,
    listeners=[CBLogger()]
)

@breaker
def call_payment_grpc(order_id: str, amount: float, simulate_failure: bool):
    print(f"[ORDER CB] Попытка вызова gRPC. Текущее состояние: {breaker.current_state}")
    try:
        with grpc.insecure_channel('payment-service:50051') as channel:
            stub = payment_pb2_grpc.PaymentServiceStub(channel)
            request = payment_pb2.PaymentRequest(
                order_id=order_id,
                amount=amount,
                simulate_failure=simulate_failure
            )
            response = stub.CheckPaymentStatus(request, timeout=3.0)
            print(f"[ORDER CB] Успешный ответ от gRPC.")
            return {
                "transaction_id": response.transaction_id,
                "status": response.status,
                "message": response.message
            }
    except grpc.RpcError as e:
        print(f"[ORDER CB] gRPC Ошибка: {e.code()}. Состояние: {breaker.current_state}")
        raise

def get_payment_with_fallback(order_id: str, amount: float, simulate_failure: bool):
    try:
        return call_payment_grpc(order_id, amount, simulate_failure)
    except pybreaker.CircuitBreakerError:
        print(f"[ORDER CB] FALLBACK (цепь OPEN): заказ {order_id}", flush=True)
        return {
            "transaction_id": "fallback-tx",
            "status": "PROCESSING",
            "message": "Платежная система временно недоступна, попробуйте позже",
            "reason": "circuit_open"
        }
    except grpc.RpcError as e:
        print(f"[ORDER CB] FALLBACK (ошибка RPC {e.code()}): заказ {order_id}", flush=True)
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
    result = get_payment_with_fallback(order_id, amount, simulate_failure)
    is_success = result.get("status") == "SUCCESS"
    return {
        "circuit_state": breaker.current_state,
        "success": is_success,
        "result": result
    }

# CONSUL REGISTRATION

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
        print(f"[ORDER] Сервис {INSTANCE_ID} зарегистрирован в Consul")
    except Exception as e:
        print(f"[ORDER] Ошибка регистрации в Consul: {e}")

def deregister_from_consul():
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/deregister/{INSTANCE_ID}")
        print(f"[ORDER] Сервис {INSTANCE_ID} удален из Consul")
    except Exception as e:
        print(f"[ORDER] Ошибка дерегистрации из Consul: {e}")

atexit.register(deregister_from_consul)
register_to_consul()