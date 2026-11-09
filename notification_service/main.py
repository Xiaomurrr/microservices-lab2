import json
import os
import threading
import pika
from fastapi import FastAPI

app = FastAPI(
    title="Notification Service API",
    description="Микросервис уведомлений. Слушает события и логирует отправку уведомлений.",
    version="1.0.0"
)

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

def get_rabbitmq_connection():
    """Создание соединения с RabbitMQ"""
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))

def consume_events():
    """Подписка на события для отправки уведомлений"""
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
        
        # Создаем очередь для Notification Service
        result = channel.queue_declare(queue='notification_service_queue', durable=True)
        queue_name = result.method.queue
        
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='PaymentCompleted')
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='OrderCancelled')
        
        print("[NOTIFICATION] Подписка на события: PaymentCompleted, OrderCancelled")
        
        def callback(ch, method, properties, body):
            try:
                event = json.loads(body)
                event_type = method.routing_key
                order_id = event.get("orderId")
                
                if event_type == 'PaymentCompleted':
                    transaction_id = event.get("transactionId", "N/A")
                    print(f" [NOTIFICATION] Отправлено уведомление клиенту: Оплата заказа {order_id} успешна (Транзакция: {transaction_id})")
                
                elif event_type == 'OrderCancelled':
                    reason = event.get("reason", "Неизвестная причина")
                    print(f" [NOTIFICATION] Отправлено уведомление клиенту: Заказ {order_id} отменен. Причина: {reason}")
                    
            except Exception as e:
                print(f"[NOTIFICATION] Ошибка обработки события: {e}")
        
        channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
        channel.start_consuming()
        
    except Exception as e:
        print(f"[NOTIFICATION] Ошибка подписки на события: {e}")
        threading.Timer(5.0, consume_events).start()

# Запускаем consumer
threading.Thread(target=consume_events, daemon=True).start()

@app.get("/health")
def health_check():
    return {"status": "healthy", "service": "notification-service"}