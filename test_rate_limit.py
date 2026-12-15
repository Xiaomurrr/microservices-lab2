import requests, json

BASE = "http://localhost:8080"

print("ТЕСТ A: строгий лимит /auth/login (5/15мин)")
for i in range(1, 8):
    r = requests.post(f"{BASE}/auth/login",
                      json={"username": "vasya", "password": "123"})
    print(f"  req#{i}: {r.status_code} | "
          f"Limit={r.headers.get('X-RateLimit-Limit')} "
          f"Remaining={r.headers.get('X-RateLimit-Remaining')}")

print("\nТЕСТ B: общий лимит (100/15мин) через GET /auth/me без токена")
for i in range(1, 103):
    r = requests.get(f"{BASE}/auth/me")
    if i in (1, 50, 99, 100, 101, 102):
        print(f"  req#{i}: {r.status_code} | "
              f"Limit={r.headers.get('X-RateLimit-Limit')} "
              f"Remaining={r.headers.get('X-RateLimit-Remaining')} "
              f"Reset={r.headers.get('X-RateLimit-Reset')}")