from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Dict, Any
import os
import json
import threading
import requests
import atexit
from confluent_kafka import Consumer, KafkaError

app = FastAPI(
    title="Analytics Service API",
    description="Сервис аналитики, агрегирующий данные из Kafka-топика orders-events",
    version="1.0.0",
    root_path="/analytics",
    docs_url="/docs",
    redoc_url="/redoc"
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = "orders-events"
INSTANCE_ID = os.environ.get("INSTANCE_NAME", "analytics-1")

# Храним текущее состояние каждого заказа для корректного пересчета
orders_state: Dict[str, Dict[str, Any]] = {} 

# Итоговая статистика
stats = {
    "total_orders": 0,
    "total_paid_amount": 0.0,
    "status_counts": {"CREATED": 0, "PAID": 0, "CANCELLED": 0},
    "average_order_amount": 0.0
}

def process_event(event: Dict[str, Any]):
    """Обработка события и обновление статистики"""
    order_id = event.get("orderId")
    event_type = event.get("eventType")
    payload = event.get("payload", {})

    if not order_id or not event_type:
        return

    print(f"[ANALYTICS] Обработка события: {event_type} для orderId={order_id}")

    if event_type == "OrderCreated":
        amount = payload.get("totalAmount", 0.0)
        orders_state[order_id] = {"status": "CREATED", "amount": amount}
        stats["total_orders"] += 1
        stats["status_counts"]["CREATED"] += 1

    elif event_type == "OrderPaid":
        if order_id in orders_state:
            old_status = orders_state[order_id]["status"]
            stats["status_counts"][old_status] -= 1
            
            orders_state[order_id]["status"] = "PAID"
            stats["status_counts"]["PAID"] += 1
            stats["total_paid_amount"] += orders_state[order_id]["amount"]

    elif event_type == "OrderCancelled":
        if order_id in orders_state:
            old_status = orders_state[order_id]["status"]
            stats["status_counts"][old_status] -= 1
            
            orders_state[order_id]["status"] = "CANCELLED"
            stats["status_counts"]["CANCELLED"] += 1

    # Пересчет среднего чека
    if stats["total_orders"] > 0:
        total_amount = sum(o["amount"] for o in orders_state.values())
        stats["average_order_amount"] = round(total_amount / stats["total_orders"], 2)
    else:
        stats["average_order_amount"] = 0.0

# KAFKA CONSUMER

def consume_kafka_events():
    """Подписка на топик orders-events"""
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'analytics-service-group',  # Уникальная группа для аналитики
        'auto.offset.reset': 'earliest',        # Читать с самого начала, если нет оффсета
        'enable.auto.commit': True
    })
    
    consumer.subscribe([KAFKA_TOPIC])
    print(f"[ANALYTICS] 🚀 Подписка на топик: {KAFKA_TOPIC} (группа: analytics-service-group)")
    
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"[ANALYTICS] Ошибка Kafka: {msg.error()}")
                continue
        
        try:
            event = json.loads(msg.value().decode('utf-8'))
            process_event(event)
        except Exception as e:
            print(f"[ANALYTICS] Ошибка обработки сообщения: {e}")

# Запуск consumer в фоновом потоке
threading.Thread(target=consume_kafka_events, daemon=True).start()

# API ENDPOINTS

@app.get(
    "/summary",
    summary="Получить сводную статистику",
    description="Возвращает агрегированные данные по заказам из Kafka",
    tags=["Analytics"],
    responses={
        200: {"description": "Статистика успешно получена"}
    }
)
def get_analytics_summary():
    """Возвращает текущую агрегированную статистику"""
    return {
        "total_orders": stats["total_orders"],
        "total_paid_amount": stats["total_paid_amount"],
        "status_counts": stats["status_counts"],
        "average_order_amount": stats["average_order_amount"]
    }

@app.get(
    "/health",
    summary="Проверка здоровья сервиса",
    tags=["Health"]
)
def health_check():
    return {
        "status": "healthy",
        "instance": INSTANCE_ID,
        "tracked_orders": len(orders_state)
    }

# CONSUL REGISTRATION

CONSUL_URL = "http://consul:8500"

def register_to_consul():
    payload = {
        "Name": "analytics-service",
        "ID": INSTANCE_ID,
        "Address": "analytics-service",
        "Port": 8000,
        "Check": {
            "HTTP": "http://analytics-service:8000/analytics/health",
            "Interval": "10s",
            "Timeout": "5s"
        }
    }
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/register", json=payload)
        print(f"[ANALYTICS] Сервис {INSTANCE_ID} зарегистрирован в Consul")
    except Exception as e:
        print(f"[ANALYTICS] Ошибка регистрации в Consul: {e}")

def deregister_from_consul():
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/deregister/{INSTANCE_ID}")
        print(f"[ANALYTICS] Сервис {INSTANCE_ID} удален из Consul")
    except Exception as e:
        print(f"[ANALYTICS] Ошибка дерегистрации из Consul: {e}")

atexit.register(deregister_from_consul)
register_to_consul()