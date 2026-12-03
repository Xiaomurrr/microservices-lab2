from fastapi import FastAPI, Query, HTTPException
from pydantic import BaseModel
from typing import List, Optional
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

app = FastAPI(
    title="Order Service API",
    description="Микросервис заказов. Хранит заказы пользователей и интегрируется с GraphQL шлюзом.",
    version="1.0.0",
    root_path="/orders",
    docs_url="/docs",
    redoc_url="/redoc"
)

INSTANCE_ID = os.environ.get("INSTANCE_NAME", "order-1")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

# === МОДЕЛИ ДАННЫХ ===
class OrderItem(BaseModel):
    productId: int
    quantity: int

class OrderCreate(BaseModel):
    userId: str
    items: List[OrderItem]
    totalAmount: float

class Order(BaseModel):
    id: int
    userId: str
    createdAt: str
    items: List[OrderItem]
    status: str = "PENDING"
    totalAmount: float = 0.0

# === IN-MEMORY ХРАНИЛИЩЕ ===
orders_db = {
    1: Order(
        id=1,
        userId="123",
        createdAt=datetime.now().isoformat(),
        items=[
            OrderItem(productId=1, quantity=2),
            OrderItem(productId=2, quantity=1)
        ],
        status="PENDING",
        totalAmount=1500.0
    ),
    2: Order(
        id=2,
        userId="123",
        createdAt=datetime.now().isoformat(),
        items=[
            OrderItem(productId=1, quantity=1)
        ],
        status="PENDING",
        totalAmount=500.0
    ),
    3: Order(
        id=3,
        userId="456",
        createdAt=datetime.now().isoformat(),
        items=[
            OrderItem(productId=2, quantity=5)
        ],
        status="PENDING",
        totalAmount=2500.0
    )
}

order_counter = 3  # Счетчик для генерации ID

# === RABBITMQ ФУНКЦИИ ===
def get_rabbitmq_connection():
    """Создание соединения с RabbitMQ"""
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))

def publish_event(routing_key, event_data):
    """Публикация события в RabbitMQ"""
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # Объявляем exchange типа topic
        channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
        
        # Публикуем сообщение
        channel.basic_publish(
            exchange="saga_events",
            routing_key=routing_key,
            body=json.dumps(event_data),
            properties=pika.BasicProperties(
                delivery_mode=2,  # Сохранение на диск
                content_type='application/json'
            )
        )
        connection.close()
        print(f"[ORDER] Опубликовано событие: {routing_key} для orderId={event_data.get('orderId')}")
    except Exception as e:
        print(f"[ORDER] Ошибка публикации события {routing_key}: {e}")

def consume_events():
    """Подписка на события от Payment Service"""
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        # Объявляем exchange
        channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
        
        # Создаем очередь для Order Service
        result = channel.queue_declare(queue='order_service_queue', durable=True)
        queue_name = result.method.queue
        
        # Подписываемся на события от Payment
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='PaymentCompleted')
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='PaymentFailed')
        
        print("[ORDER] 🔄 Подписка на события: PaymentCompleted, PaymentFailed")
        
        def callback(ch, method, properties, body):
            try:
                event = json.loads(body)
                event_type = method.routing_key
                order_id = event.get("orderId")
                
                print(f"[ORDER] Получено событие: {event_type} для orderId={order_id}")
                
                if order_id not in orders_db:
                    print(f"[ORDER] Заказ {order_id} не найден в БД")
                    return
                
                # Обработка успешной оплаты
                if event_type == 'PaymentCompleted':
                    current_status = orders_db[order_id].status
                    if current_status == "PENDING":
                        orders_db[order_id].status = "CONFIRMED"
                        print(f"[ORDER] Заказ {order_id} переведен в статус CONFIRMED")
                    else:
                        print(f"[ORDER] Заказ {order_id} уже в статусе {current_status}, пропуск обновления")
                
                # Обработка ошибки оплаты (КОМПЕНСАЦИЯ)
                elif event_type == 'PaymentFailed':
                    orders_db[order_id].status = "CANCELLED"
                    print(f"[ORDER]  Заказ {order_id} переведен в статус CANCELLED (компенсация)")
                    
                    # Публикуем событие OrderCancelled для Notification Service
                    cancel_event = {
                        "orderId": order_id,
                        "userId": orders_db[order_id].userId,
                        "reason": event.get("reason", "Payment failed"),
                        "cancelledAt": datetime.utcnow().isoformat()
                    }
                    publish_event('OrderCancelled', cancel_event)
                    
            except Exception as e:
                print(f"[ORDER] Ошибка обработки события: {e}")
        
        channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
        channel.start_consuming()
        
    except Exception as e:
        print(f"[ORDER] Ошибка подписки на события: {e}")
        # Переподключение через 5 секунд
        threading.Timer(5.0, consume_events).start()

# Запускаем consumer в отдельном потоке
threading.Thread(target=consume_events, daemon=True).start()

# === API ENDPOINTS ===

@app.post(
    "/orders",
    summary="Создать новый заказ",
    description="Создает заказ и публикует событие OrderCreated в брокер сообщений",
    tags=["Orders"],
    responses={
        201: {"description": "Заказ успешно создан"},
        400: {"description": "Некорректные данные заказа"}
    }
)
def create_order(order: OrderCreate):
    global order_counter
    order_counter += 1
    order_id = order_counter
    
    # Создаем заказ со статусом PENDING
    new_order = Order(
        id=order_id,
        userId=order.userId,
        createdAt=datetime.utcnow().isoformat(),
        items=order.items,
        status="PENDING",
        totalAmount=order.totalAmount
    )
    
    orders_db[order_id] = new_order
    print(f"[ORDER]  Создан заказ {order_id} со статусом PENDING")
    
    # Публикуем событие OrderCreated
    order_event = {
        "orderId": order_id,
        "userId": order.userId,
        "items": [{"productId": item.productId, "quantity": item.quantity} for item in order.items],
        "totalAmount": order.totalAmount,
        "createdAt": new_order.createdAt
    }
    publish_event('OrderCreated', order_event)
    
    return {"message": "Order created", "orderId": order_id, "status": "PENDING"}

@app.get(
    "/orders",
    summary="Получить заказы пользователя",
    description="Возвращает список заказов для указанного userId",
    tags=["Orders"],
    responses={
        200: {"description": "Список заказов пользователя"},
        404: {"description": "Заказы для данного пользователя не найдены"}
    }
)
def get_orders_by_user_id(userId: str = Query(..., description="ID пользователя")):
    user_orders = [order.dict() for order in orders_db.values() if order.userId == userId]
    if not user_orders:
        return [] 
    return user_orders

@app.get(
    "/orders/{order_id}",
    summary="Получить конкретный заказ по ID",
    description="Возвращает детали конкретного заказа",
    tags=["Orders"],
    responses={
        404: {"description": "Заказ не найден"}
    }
)
def get_order_by_id(order_id: int):
    if order_id not in orders_db:
        raise HTTPException(status_code=404, detail="Заказ не найден")
    return orders_db[order_id].dict()

@app.get(
    "/health",
    summary="Проверка здоровья сервиса",
    tags=["Health"]
)
def health_check():
    return {"status": "healthy", "instance": INSTANCE_ID}

import grpc
import pybreaker
import payment_pb2
import payment_pb2_grpc

class CBLogger(pybreaker.CircuitBreakerListener):
    def state_change(self, breaker, old_state, new_state):
        print(f"[ORDER CB] СОСТОЯНИЕ ИЗМЕНЕНО: {old_state} -> {new_state}")

breaker = pybreaker.CircuitBreaker(
    fail_max=2, 
    reset_timeout=10, 
    listeners=[CBLogger()] # Подключаем логгер
)

# Функция вызова gRPC, обернутая в декоратор @breaker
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

#Обертка с Fallback-логикой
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

# === РЕГИСТРАЦИЯ В CONSUL ===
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