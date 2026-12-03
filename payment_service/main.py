import json
import os
import uuid
import threading
import pika
from fastapi import FastAPI

app = FastAPI(
    title="Payment Service API",
    description="Микросервис оплаты. Реагирует на события OrderCreated и публикует результаты оплаты.",
    version="1.0.0"
)

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")

def get_rabbitmq_connection():
    """Создание соединения с RabbitMQ"""
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))

def publish_event(routing_key, event_data):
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
        print(f"[PAYMENT] Опубликовано событие: {routing_key} для orderId={event_data.get('orderId')}")
    except Exception as e:
        print(f"[PAYMENT] Ошибка публикации события {routing_key}: {e}")

def consume_events():
    """Подписка на события от Order Service"""
    try:
        connection = get_rabbitmq_connection()
        channel = connection.channel()
        
        channel.exchange_declare(exchange="saga_events", exchange_type='topic', durable=True)
        
        result = channel.queue_declare(queue='payment_service_queue', durable=True)
        queue_name = result.method.queue
        
        channel.queue_bind(exchange="saga_events", queue=queue_name, routing_key='OrderCreated')
        
        print("[PAYMENT] Подписка на события: OrderCreated")
        
        def callback(ch, method, properties, body):
            try:
                event = json.loads(body)
                order_id = event.get("orderId")
                total_amount = event.get("totalAmount", 0.0)
                
                print(f"[PAYMENT] Получен OrderCreated для orderId={order_id}, сумма={total_amount}")
                
                # ДЕТЕРМИНИРОВАННАЯ ЛОГИКА ДЛЯ ДЕМОНСТРАЦИИ КОМПЕНСАЦИИ
                if total_amount < 0:
                    print(f"[PAYMENT] Оплата отклонена для orderId={order_id} (отрицательная сумма)")
                    publish_event('PaymentFailed', {
                        "orderId": order_id,
                        "reason": "Negative total amount"
                    })
                else:
                    transaction_id = str(uuid.uuid4())
                    print(f"[PAYMENT] Оплата успешна для orderId={order_id}, transactionId={transaction_id}")
                    publish_event('PaymentCompleted', {
                        "orderId": order_id,
                        "transactionId": transaction_id
                    })
                    
            except Exception as e:
                print(f"[PAYMENT] Ошибка обработки события: {e}")
        
        channel.basic_consume(queue=queue_name, on_message_callback=callback, auto_ack=True)
        channel.start_consuming()
        
    except Exception as e:
        print(f"[PAYMENT] Ошибка подписки на события: {e}")
        threading.Timer(5.0, consume_events).start()

# Запускаем consumer
threading.Thread(target=consume_events, daemon=True).start()

# === ЗАПУСК gRPC-СЕРВЕРА (ЛР 5) ===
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
        print("[PAYMENT gRPC] Сервер запущен на порту 50051" , flush=True)
        server.wait_for_termination()
    except Exception as e:
        print(f"[PAYMENT gRPC] ОШИБКА запуска сервера: {e}" , flush=True)

threading.Thread(target=start_grpc_server, daemon=True).start()

@app.get("/health")
def health_check():
    return {"status": "healthy", "service": "payment-service"}