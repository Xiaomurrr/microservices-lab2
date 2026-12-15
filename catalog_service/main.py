from fastapi import FastAPI, HTTPException, Request, Depends
from pydantic import BaseModel
from typing import List, Optional
import os
import requests
import atexit

app = FastAPI(
    title="Catalog Service API",
    description="Микросервис каталога товаров. RBAC: создание/удаление только для admin.",
    version="1.1.0",
    root_path="/catalog",
    docs_url="/docs",
    redoc_url="/redoc"
)

INSTANCE_ID = os.environ.get("INSTANCE_NAME", "catalog-1")

products_db = {}
next_id = 1

# RBAC (ЛР7)

def get_user(request: Request):
    """Любой авторизованный пользователь (user или admin)"""
    user_id = request.headers.get("X-User-Id")
    role = request.headers.get("X-User-Role")
    if not user_id:
        raise HTTPException(status_code=401, detail="Unauthorized: нет данных пользователя от Gateway")
    return {"user_id": user_id, "role": role}

def require_admin(request: Request):
    """Только роль admin"""
    user = get_user(request)
    if user["role"] != "admin":
        raise HTTPException(status_code=403, detail="Forbidden: admin only")
    return user


class ProductCreate(BaseModel):
    name: str
    price: float
    description: Optional[str] = None

class ProductUpdate(BaseModel):
    name: Optional[str] = None
    price: Optional[float] = None
    description: Optional[str] = None

@app.get(
    "/products",
    summary="Получить список всех товаров",
    tags=["Catalog"]
)
def get_products(user: dict = Depends(get_user)):
    return {
        "instance_id": INSTANCE_ID,
        "products": list(products_db.values())
    }

@app.get(
    "/products/{product_id}",
    summary="Получить товар по ID",
    tags=["Catalog"],
    responses={404: {"description": "Товар не найден"}}
)
def get_product_by_id(product_id: int, user: dict = Depends(get_user)):
    if product_id not in products_db:
        raise HTTPException(status_code=404, detail="Товар не найден")
    return products_db[product_id]

@app.post(
    "/products",
    summary="Создать новый товар (только admin)",
    tags=["Catalog"],
    status_code=201,
    responses={
        401: {"description": "Нет авторизации"},
        403: {"description": "Forbidden: admin only"}
    }
)
def create_product(product: ProductCreate, user: dict = Depends(require_admin)):
    global next_id
    new_product = {
        "id": next_id,
        "name": product.name,
        "price": product.price,
        "description": product.description,
        "created_by": user["user_id"]
    }
    products_db[next_id] = new_product
    next_id += 1
    return new_product

@app.put(
    "/products/{product_id}",
    summary="Обновить товар (только admin)",
    tags=["Catalog"],
    responses={
        403: {"description": "Forbidden: admin only"},
        404: {"description": "Товар не найден"}
    }
)
def update_product(product_id: int, product: ProductUpdate, user: dict = Depends(require_admin)):
    if product_id not in products_db:
        raise HTTPException(status_code=404, detail="Товар не найден")
    existing_product = products_db[product_id]
    update_data = product.model_dump(exclude_unset=True)
    for key, value in update_data.items():
        existing_product[key] = value
    return existing_product

@app.delete(
    "/products/{product_id}",
    summary="Удалить товар (только admin)",
    tags=["Catalog"],
    responses={
        403: {"description": "Forbidden: admin only"},
        404: {"description": "Товар не найден"}
    }
)
def delete_product(product_id: int, user: dict = Depends(require_admin)):
    if product_id not in products_db:
        raise HTTPException(status_code=404, detail="Товар не найден")
    del products_db[product_id]
    return {"message": "Товар удален"}

# CONSUL
CONSUL_URL = "http://consul:8500"

def register_to_consul():
    payload = {
        "Name": "catalog-service",
        "ID": INSTANCE_ID,
        "Address": "catalog-service",
        "Port": 8000
    }
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/register", json=payload)
        print(f"Сервис {INSTANCE_ID} успешно зарегистрирован в Consul")
    except Exception as e:
        print(f"Ошибка регистрации в Consul: {e}")

def deregister_from_consul():
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/deregister/{INSTANCE_ID}")
    except Exception as e:
        print(f"Ошибка дерегистрации: {e}")

atexit.register(deregister_from_consul)
register_to_consul()