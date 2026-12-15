from fastapi import FastAPI, Request, HTTPException, Depends
from fastapi.responses import JSONResponse
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel
import httpx, jwt, os, time
from dotenv import load_dotenv

load_dotenv()

app = FastAPI(title="API Gateway", description="JWT + RBAC + Rate Limiting", version="1.0.0")
security = HTTPBearer()

# CONFIG
SECRET_KEY = os.getenv("JWT_SECRET", "fallback_secret_change_me")
ALGORITHM = "HS256"
AUTH_URL = "http://localhost:8001"
CATALOG_URL = "http://localhost:8002"
ORDER_URL = "http://localhost:8003"

# MODELS
class RegisterRequest(BaseModel):
    username: str; password: str; role: str = "user"
class LoginRequest(BaseModel):
    username: str; password: str
class ProductCreate(BaseModel):
    name: str; price: float; description: str = ""
class OrderCreate(BaseModel):
    userId: str; items: list; totalAmount: float

# RATE LIMIT MIDDLEWARE
# Хранилище: ip -> scope -> {count, reset}
_rl_store: dict = {}
WINDOW = 15 * 60          # 15 минут
LIMIT_GLOBAL = 100        # общий лимит
LIMIT_LOGIN = 5           # строгий для /auth/login

@app.middleware("http")
async def rate_limit_mw(request: Request, call_next):
    ip = request.client.host if request.client else "unknown"
    is_login = request.url.path.startswith("/auth/login")
    scope = "login" if is_login else "global"
    limit = LIMIT_LOGIN if is_login else LIMIT_GLOBAL

    now = time.time()
    rec = _rl_store.get((ip, scope))
    if rec is None or now > rec["reset"]:
        rec = {"count": 0, "reset": now + WINDOW}
        _rl_store[(ip, scope)] = rec
    rec["count"] += 1

    remaining = max(0, limit - rec["count"])
    headers = {
        "X-RateLimit-Limit": str(limit),
        "X-RateLimit-Remaining": str(remaining),
        "X-RateLimit-Reset": str(int(rec["reset"])),
    }

    if rec["count"] > limit:
        return JSONResponse(
            status_code=429,
            content={"detail": "Слишком много запросов, попробуйте позже"},
            headers={**headers, "Retry-After": str(int(rec["reset"] - now))},
        )

    response = await call_next(request)
    for k, v in headers.items():
        response.headers[k] = v
    return response

#  JWT VALIDATION
async def validate_jwt(credentials: HTTPAuthorizationCredentials = Depends(security)):
    try:
        return jwt.decode(credentials.credentials, SECRET_KEY, algorithms=[ALGORITHM])
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Токен истёк")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Невалидный токен")

# PROXY HELPERS
async def _proxy(method, url, headers=None, body=None):
    try:
        async with httpx.AsyncClient(timeout=10.0) as c:
            r = await c.request(method, url, headers=headers or {}, json=body)
        try: data = r.json()
        except Exception: data = {"raw": r.text}
        return JSONResponse(content=data, status_code=r.status_code)
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Сервис недоступен: {e}")

# AUTH
@app.post("/auth/register", status_code=201)
async def auth_register(user: RegisterRequest):
    return await _proxy("POST", f"{AUTH_URL}/auth/register", body=user.model_dump())

@app.post("/auth/login")
async def auth_login(user: LoginRequest):
    return await _proxy("POST", f"{AUTH_URL}/auth/login", body=user.model_dump())

@app.get("/auth/me")
async def auth_me(payload: dict = Depends(validate_jwt)):
    h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
    return await _proxy("GET", f"{AUTH_URL}/auth/me", headers=h)

# CATALOG (root_path="/catalog")
@app.get("/products")
async def get_products(payload: dict = Depends(validate_jwt)):
    h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
    return await _proxy("GET", f"{CATALOG_URL}/catalog/products", headers=h)

@app.post("/products", status_code=201)
async def create_product(p: ProductCreate, payload: dict = Depends(validate_jwt)):
    h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
    return await _proxy("POST", f"{CATALOG_URL}/catalog/products", headers=h, body=p.model_dump())

@app.delete("/products/{pid}")
async def delete_product(pid: int, payload: dict = Depends(validate_jwt)):
    h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
    return await _proxy("DELETE", f"{CATALOG_URL}/catalog/products/{pid}", headers=h)

# ORDER (root_path="/orders")
@app.post("/orders", status_code=201)
async def create_order(o: OrderCreate, payload: dict = Depends(validate_jwt)):
    h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
    return await _proxy("POST", f"{ORDER_URL}/orders/orders", headers=h, body=o.model_dump())

@app.get("/orders")
async def get_orders(payload: dict = Depends(validate_jwt)):
    h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
    return await _proxy("GET", f"{ORDER_URL}/orders/orders", headers=h)