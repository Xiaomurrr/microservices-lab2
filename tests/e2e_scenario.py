#!/usr/bin/env python3
"""ЛР №9: автоматический end-to-end сценарий для микросервисной экосистемы.

Выполняет полный бизнес-процесс через API Gateway (порт 8080):
  регистрация -> логин (JWT) -> просмотр товаров -> создание заказа ->
  оплата через RabbitMQ (PaymentCompleted) -> статус CONFIRMED ->
  уведомление -> обновление аналитики (Kafka).

Запуск: python tests/e2e_scenario.py
"""
import json
import sys
import time
import uuid
from datetime import datetime

import requests

sys.stdout.reconfigure(encoding="utf-8")

BASE = "http://localhost:8080"
USERNAME = f"e2e_user_{uuid.uuid4().hex[:8]}"
PASSWORD = "password123"

# Единый W3C Trace Context для всего E2E-сценария:
# все HTTP-шаги и события RabbitMQ/Kafka попадают в один трейс Jaeger.
TRACE_ID = uuid.uuid4().hex
ROOT_SPAN_ID = uuid.uuid4().hex[:16]
TRACEPARENT = f"00-{TRACE_ID}-{ROOT_SPAN_ID}-01"
TRACE_HEADERS = {"traceparent": TRACEPARENT}


def show(step, method, path, status, body):
    text = json.dumps(body, ensure_ascii=False)
    if len(text) > 420:
        text = text[:420] + "..."
    print(f"[{step}] {method} {path} -> {status}")
    print(f"       {text}")
    return body


def wait_for(predicate, description, timeout=25, interval=0.5):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"Таймаут ожидания: {description} (последнее значение: {last})")


def main():
    print("=" * 78)
    print("ЛР №9 — END-TO-END СЦЕНАРИЙ")
    print(f"Базовый URL: {BASE} | Пользователь: {USERNAME}")
    print(f"Trace ID: {TRACE_ID} | Jaeger: http://localhost:16686/trace/{TRACE_ID}")
    print("=" * 78)

    t0 = time.time()

    # 1. Регистрация пользователя
    r = requests.post(
        f"{BASE}/auth/register",
        headers=TRACE_HEADERS,
        json={"username": USERNAME, "password": PASSWORD, "role": "user"},
        timeout=10,
    )
    assert r.status_code == 201, f"Регистрация: ожидался 201, получен {r.status_code}: {r.text}"
    show("1/7 Регистрация", "POST", "/auth/register", r.status_code, r.json())

    # 2. Логин и получение JWT
    r = requests.post(
        f"{BASE}/auth/login",
        headers=TRACE_HEADERS,
        json={"username": USERNAME, "password": PASSWORD},
        timeout=10,
    )
    assert r.status_code == 200, f"Логин: ожидался 200, получен {r.status_code}: {r.text}"
    login_data = show("2/7 Логин (JWT)", "POST", "/auth/login", r.status_code, r.json())
    token = login_data["access_token"]
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json",
               "traceparent": TRACEPARENT}

    # 3. Просмотр товаров
    r = requests.get(f"{BASE}/products", headers=headers, timeout=10)
    assert r.status_code == 200, f"Каталог: ожидался 200, получен {r.status_code}: {r.text}"
    catalog = show("3/7 Просмотр товаров", "GET", "/products", r.status_code, r.json())
    products = catalog.get("products", [])
    if products:
        product = products[0]
    else:
        # Каталог изначально пуст: создаём товар через Gateway (нужна роль admin)
        reg_admin = requests.post(
            f"{BASE}/auth/register",
            headers=TRACE_HEADERS,
            json={"username": "admin_e2e", "password": "admin123", "role": "admin"},
            timeout=10,
        )
        if reg_admin.status_code == 201:
            pass
        r_admin = requests.post(
            f"{BASE}/auth/login",
            headers=TRACE_HEADERS,
            json={"username": "admin_e2e", "password": "admin123"},
            timeout=10,
        )
        admin_token = r_admin.json()["access_token"]
        r_create = requests.post(
            f"{BASE}/products",
            headers={"Authorization": f"Bearer {admin_token}", "Content-Type": "application/json",
                     "traceparent": TRACEPARENT},
            json={"name": "E2E Товар", "price": 1499.0, "description": "Товар для сквозного теста"},
            timeout=10,
        )
        assert r_create.status_code == 201, f"Создание товара: {r_create.status_code}: {r_create.text}"
        product = show("3a Создание товара (admin)", "POST", "/products", r_create.status_code, r_create.json())

    # 4. Создание заказа
    order_body = {
        "userId": USERNAME,
        "items": [{"productId": product["id"], "quantity": 1}],
        "totalAmount": product["price"],
    }
    r = requests.post(f"{BASE}/orders", headers=headers, json=order_body, timeout=10)
    assert r.status_code == 201, f"Создание заказа: ожидался 201, получен {r.status_code}: {r.text}"
    created = show("4/7 Создание заказа", "POST", "/orders", r.status_code, r.json())
    order_id = created["orderId"]

    # 5. Оплата через брокер RabbitMQ (OrderCreated -> PaymentCompleted -> OrderPaid)
    def order_confirmed():
        try:
            resp = requests.get(f"{BASE}/orders/{order_id}", headers=headers, timeout=3)
            if resp.status_code == 200 and resp.json().get("status") == "CONFIRMED":
                return resp.json()
        except Exception:
            pass
        return None

    confirmed = wait_for(order_confirmed, "статус заказа CONFIRMED")
    show("5/7 Оплата (PaymentCompleted)", "GET", f"/orders/{order_id}", 200, confirmed)
    assert confirmed["status"] == "CONFIRMED", f"Неверный статус: {confirmed}"

    # 6. Проверка уведомления
    def notification_received():
        try:
            resp = requests.get(f"{BASE}/notifications", headers=TRACE_HEADERS, timeout=3)
            if resp.status_code == 200:
                items = resp.json()
                found = [n for n in items if n.get("orderId") == order_id]
                if found:
                    return found[-1]
        except Exception:
            pass
        return None

    notification = wait_for(notification_received, "уведомление Notification Service", timeout=20)
    show("6/7 Уведомление", "GET", "/notifications", 200, notification)

    # 7. Проверка аналитики (Kafka orders-events)
    def analytics_updated():
        try:
            resp = requests.get(f"{BASE}/analytics/summary", headers=TRACE_HEADERS, timeout=3)
            if resp.status_code == 200:
                data = resp.json()
                if data.get("total_orders", 0) >= 1 and data.get("status_counts", {}).get("PAID", 0) >= 1:
                    return data
        except Exception:
            pass
        return None

    summary = wait_for(analytics_updated, "обновление статистики Analytics Service", timeout=20)
    show("7/7 Аналитика", "GET", "/analytics/summary", 200, summary)

    elapsed = round(time.time() - t0, 2)
    print("=" * 78)
    print(f"E2E СЦЕНАРИЙ УСПЕШНО ВЫПОЛНЕН за {elapsed} c")
    print(f"  Заказ: {order_id} | Статус: {confirmed['status']}")
    print(f"  Сумма оплаты: {confirmed['totalAmount']} | Уведомление: {notification['eventType']}")
    print(f"  Trace ID: {TRACE_ID}")
    print("=" * 78)

    result = {
        "username": USERNAME,
        "orderId": order_id,
        "status": confirmed["status"],
        "totalAmount": confirmed["totalAmount"],
        "notification": notification,
        "analytics": summary,
        "traceId": TRACE_ID,
        "elapsedSeconds": elapsed,
        "timestamp": datetime.utcnow().isoformat() + "Z",
    }
    with open("tests/e2e_result.json", "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    return result


if __name__ == "__main__":
    main()
