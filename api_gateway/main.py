from fastapi import FastAPI, Request, HTTPException, Depends
from fastapi.responses import JSONResponse, Response
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel
import httpx, jwt, os, time, logging, itertools
from dotenv import load_dotenv

# OBSERVABILITY IMPORTS
from opentelemetry import trace, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import set_global_textmap, extract, inject
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import structlog

load_dotenv()

# LOGGING (JSON)
structlog.configure(
    processors=[
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer(),
    ],
    wrapper_class=structlog.stdlib.BoundLogger,
    context_class=dict,
    logger_factory=structlog.stdlib.LoggerFactory(),
)
logger = structlog.get_logger("api_gateway")

# OPENTELEMETRY INIT
JAEGER_ENDPOINT = os.getenv("JAEGER_ENDPOINT", "http://jaeger:4318/v1/traces")

resource = Resource.create({"service.name": "api_gateway"})
provider = TracerProvider(resource=resource)
exporter = OTLPSpanExporter(endpoint=JAEGER_ENDPOINT)
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)

# W3C Trace Context для propagation между сервисами
set_global_textmap(TraceContextTextMapPropagator())

tracer = trace.get_tracer("api_gateway")

# PROMETHEUS METRICS
HTTP_REQUESTS_TOTAL = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["method", "endpoint", "status"]
)

HTTP_REQUEST_DURATION = Histogram(
    "http_request_duration_seconds",
    "HTTP request duration in seconds",
    ["method", "endpoint"]
)

ERRORS_TOTAL = Counter(
    "errors_total",
    "Total errors",
    ["service", "error_type"]
)

# FASTAPI APP
app = FastAPI(title="API Gateway", description="JWT + RBAC + Rate Limiting + Observability", version="1.0.0")
security = HTTPBearer()

# CONFIG
SECRET_KEY = os.getenv("JWT_SECRET", "fallback_secret_change_me")
ALGORITHM = "HS256"

AUTH_SERVICE_URL = os.getenv("AUTH_SERVICE_URL", "http://auth-service:8001")

# ROUND-ROBIN для Catalog
CATALOG_URLS = os.getenv(
    "CATALOG_SERVICE_URLS",
    "http://catalog-1:8000,http://catalog-2:8000"
).split(",")
_catalog_cycle = itertools.cycle(CATALOG_URLS)

def get_catalog_url():
    return next(_catalog_cycle)

ORDER_SERVICE_URL = os.getenv("ORDER_SERVICE_URL", "http://order-service:8000")
PAYMENT_SERVICE_URL = os.getenv("PAYMENT_SERVICE_URL", "http://payment-service:8000")
NOTIFICATION_SERVICE_URL = os.getenv("NOTIFICATION_SERVICE_URL", "http://notification-service:8000")
ANALYTICS_SERVICE_URL = os.getenv("ANALYTICS_SERVICE_URL", "http://analytics-service:8000")

# MODELS
class RegisterRequest(BaseModel):
    username: str
    password: str
    role: str = "user"

class LoginRequest(BaseModel):
    username: str
    password: str

class ProductCreate(BaseModel):
    name: str
    price: float
    description: str = ""

class OrderCreate(BaseModel):
    userId: str
    items: list
    totalAmount: float

# RATE LIMIT MIDDLEWARE
_rl_store: dict = {}
WINDOW = int(os.getenv("RATE_LIMIT_WINDOW", "900"))
LIMIT_GLOBAL = int(os.getenv("RATE_LIMIT_GLOBAL", "1000"))
LIMIT_LOGIN = int(os.getenv("RATE_LIMIT_LOGIN", "100"))

# HEALTH CHECK
@app.get("/health")
async def health():
    return {"status": "healthy", "service": "api_gateway"}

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
        HTTP_REQUESTS_TOTAL.labels(method="POST", endpoint="/auth/login", status="429").inc()
        return JSONResponse(
            status_code=429,
            content={"detail": "Слишком много запросов, попробуйте позже"},
            headers={**headers, "Retry-After": str(int(rec["reset"] - now))},
        )

    response = await call_next(request)
    for k, v in headers.items():
        response.headers[k] = v
    return response

# METRICS MIDDLEWARE
@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start_time = time.time()
    
    carrier = dict(request.headers)
    ctx = extract(carrier)
    token = context.attach(ctx)
    
    try:
        response = await call_next(request)
        duration = time.time() - start_time
        status = str(response.status_code)
        
        HTTP_REQUESTS_TOTAL.labels(
            method=request.method,
            endpoint=request.url.path,
            status=status
        ).inc()
        
        HTTP_REQUEST_DURATION.labels(
            method=request.method,
            endpoint=request.url.path
        ).observe(duration)
        
        current_span = trace.get_current_span()
        trace_id = format(current_span.get_span_context().trace_id, '032x') if current_span.is_recording() else "none"
        
        logger.info(
            "request_processed",
            method=request.method,
            endpoint=request.url.path,
            status=status,
            duration=round(duration, 3),
            trace_id=trace_id,
            service_name="api_gateway"
        )
        
        return response
    except Exception as e:
        ERRORS_TOTAL.labels(service="api_gateway", error_type=type(e).__name__).inc()
        raise
    finally:
        context.detach(token)

# JWT VALIDATION
async def validate_jwt(credentials: HTTPAuthorizationCredentials = Depends(security)):
    try:
        payload = jwt.decode(credentials.credentials, SECRET_KEY, algorithms=[ALGORITHM])
        logger.info("jwt_validated", user=payload.get("sub"), role=payload.get("role"))
        return payload
    except jwt.ExpiredSignatureError:
        logger.warning("jwt_expired")
        raise HTTPException(status_code=401, detail="Токен истёк")
    except jwt.InvalidTokenError:
        logger.warning("jwt_invalid")
        raise HTTPException(status_code=401, detail="Невалидный токен")

# PROXY HELPER С PROPAGATION
async def _proxy(method, url, headers=None, body=None, operation_name="proxy_call"):
    with tracer.start_as_current_span(operation_name) as span:
        span.set_attribute("http.method", method)
        span.set_attribute("http.url", url)
        
        carrier = {}
        inject(carrier)
        
        merged_headers = headers or {}
        merged_headers.update(carrier)
        
        try:
            async with httpx.AsyncClient(timeout=10.0) as c:
                r = await c.request(method, url, headers=merged_headers, json=body)
            
            try:
                data = r.json()
            except Exception:
                data = {"raw": r.text}
            
            span.set_attribute("http.status_code", r.status_code)
            
            logger.info(
                "proxy_response",
                method=method,
                url=url,
                status=r.status_code,
                trace_id=format(span.get_span_context().trace_id, '032x')
            )
            
            return JSONResponse(content=data, status_code=r.status_code)
        except Exception as e:
            span.set_attribute("error", True)
            span.set_attribute("error.message", str(e))
            ERRORS_TOTAL.labels(service="api_gateway", error_type="proxy_error").inc()
            logger.error(
                "proxy_error",
                url=url,
                error=str(e),
                trace_id=format(span.get_span_context().trace_id, '032x')
            )
            raise HTTPException(status_code=502, detail=f"Сервис недоступен: {e}")

# METRICS ENDPOINT
@app.get("/metrics")
async def metrics():
    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST
    )

# AUTH ROUTES
@app.post("/auth/register", status_code=201)
async def auth_register(user: RegisterRequest):
    with tracer.start_as_current_span("auth_register"):
        logger.info("auth_register_attempt", username=user.username)
        return await _proxy(
            "POST", 
            f"{AUTH_SERVICE_URL}/register", 
            body=user.model_dump(),
            operation_name="auth_register_proxy"
        )

@app.post("/auth/login")
async def auth_login(user: LoginRequest):
    with tracer.start_as_current_span("auth_login"):
        logger.info("auth_login_attempt", username=user.username)
        return await _proxy(
            "POST", 
            f"{AUTH_SERVICE_URL}/login", 
            body=user.model_dump(),
            operation_name="auth_login_proxy"
        )

@app.get("/auth/me")
async def auth_me(payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("auth_me"):
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        return await _proxy(
            "GET", 
            f"{AUTH_SERVICE_URL}/me", 
            headers=h,
            operation_name="auth_me_proxy"
        )

# CATALOG ROUTES (ROUND-ROBIN)
@app.get("/products")
async def get_products(payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("get_products"):
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        for attempt in range(2):
            try:
                url = f"{get_catalog_url()}/products"
                return await _proxy(
                    "GET", url,
                    headers=h,
                    operation_name="get_products_proxy"
                )
            except HTTPException as exc:
                if exc.status_code == 502 and attempt == 0:
                    logger.warning("catalog_retry", attempt=attempt)
                    continue
                raise

@app.post("/products", status_code=201)
async def create_product(p: ProductCreate, payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("create_product"):
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        return await _proxy(
            "POST", 
            f"{get_catalog_url()}/products", 
            headers=h, 
            body=p.model_dump(),
            operation_name="create_product_proxy"
        )

@app.delete("/products/{pid}")
async def delete_product(pid: int, payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("delete_product"):
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        return await _proxy(
            "DELETE", 
            f"{get_catalog_url()}/products/{pid}", 
            headers=h,
            operation_name="delete_product_proxy"
        )

# ORDER ROUTES
@app.post("/orders", status_code=201)
async def create_order(o: OrderCreate, payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("create_order"):
        logger.info(
            "order_created",
            user_id=o.userId,
            total=o.totalAmount,
            items_count=len(o.items)
        )
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        return await _proxy(
            "POST", 
            f"{ORDER_SERVICE_URL}/orders", 
            headers=h, 
            body=o.model_dump(),
            operation_name="create_order_proxy"
        )

@app.get("/orders")
async def get_orders(payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("get_orders"):
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        return await _proxy(
            "GET", 
            f"{ORDER_SERVICE_URL}/orders", 
            headers=h,
            operation_name="get_orders_proxy"
        )

@app.post("/orders/{order_id}/pay")
async def pay_order(order_id: str, payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("pay_order"):
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        return await _proxy(
            "POST", 
            f"{ORDER_SERVICE_URL}/orders/{order_id}/pay", 
            headers=h,
            operation_name="pay_order_proxy"
        )

@app.post("/orders/{order_id}/cancel")
async def cancel_order(order_id: str, reason: str = "Cancelled by user", payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("cancel_order"):
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        return await _proxy(
            "POST", 
            f"{ORDER_SERVICE_URL}/orders/{order_id}/cancel?reason={reason}", 
            headers=h,
            operation_name="cancel_order_proxy"
        )

@app.get("/orders/{order_id}")
async def get_order_by_id(order_id: str, payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("get_order_by_id"):
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        return await _proxy(
            "GET",
            f"{ORDER_SERVICE_URL}/orders/{order_id}",
            headers=h,
            operation_name="get_order_by_id_proxy"
        )

@app.get("/orders/{order_id}/events")
async def get_order_events(order_id: str, payload: dict = Depends(validate_jwt)):
    with tracer.start_as_current_span("get_order_events"):
        h = {"X-User-Id": payload.get("sub"), "X-User-Role": payload.get("role")}
        return await _proxy(
            "GET",
            f"{ORDER_SERVICE_URL}/orders/{order_id}/events",
            headers=h,
            operation_name="get_order_events_proxy"
        )

# OBSERVABILITY / INTEGRATION ROUTES
@app.get("/analytics/summary")
async def analytics_summary():
    with tracer.start_as_current_span("analytics_summary"):
        return await _proxy(
            "GET",
            f"{ANALYTICS_SERVICE_URL}/summary",
            operation_name="analytics_summary_proxy"
        )

@app.get("/notifications")
async def notifications_list():
    with tracer.start_as_current_span("notifications_list"):
        return await _proxy(
            "GET",
            f"{NOTIFICATION_SERVICE_URL}/notifications",
            operation_name="notifications_list_proxy"
        )

@app.get("/payments/health")
async def payments_health():
    return await _proxy("GET", f"{PAYMENT_SERVICE_URL}/health", operation_name="payments_health_proxy")