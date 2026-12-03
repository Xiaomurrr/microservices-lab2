import grpc
import uuid
import time
from concurrent import futures
import payment_pb2
import payment_pb2_grpc

class PaymentServiceServicer(payment_pb2_grpc.PaymentServiceServicer):
    def CheckPaymentStatus(self, request, context):
        print(f"[PAYMENT gRPC] Запрос проверки оплаты: order_id={request.order_id}, amount={request.amount}, simulate_failure={request.simulate_failure}", flush=True)
        
        # Имитация сбоя
        if request.simulate_failure:
            print("[PAYMENT gRPC] ИМИТАЦИЯ СБОЯ: Возврат UNAVAILABLE", flush=True)
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            context.set_details("Платежная система временно недоступна")
            return payment_pb2.PaymentResponse()
        
        # Успешный сценарий
        time.sleep(0.1)  # Небольшая задержка
        transaction_id = str(uuid.uuid4())
        print(f"[PAYMENT gRPC] Успешная оплата: transaction_id={transaction_id}")
        
        return payment_pb2.PaymentResponse(
            transaction_id=transaction_id,
            status="SUCCESS",
            message="Платеж успешно обработан"
        )

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    payment_pb2_grpc.add_PaymentServiceServicer_to_server(PaymentServiceServicer(), server)
    server.add_insecure_port('[::]:50051')
    server.start()
    print("[PAYMENT gRPC] Сервер запущен на порту 50051", flush=True)
    server.wait_for_termination()

if __name__ == '__main__':
    serve()