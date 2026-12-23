import os
import time
import requests
import atexit
from typing import List, Optional
from fastapi import FastAPI, HTTPException, Request, Depends, Response
from pydantic import BaseModel

# Observability imports
from opentelemetry import trace, context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.propagate import set_global_textmap, extract
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
import structlog

# JSON Logging configuration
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
logger = structlog.get_logger("catalog_service")

# OpenTelemetry initialization
JAEGER_ENDPOINT = os.getenv("JAEGER_ENDPOINT", "http://jaeger:4318/v1/traces")
resource = Resource.create({"service.name": "catalog_service"})
provider = TracerProvider(resource=resource)
exporter = OTLPSpanExporter(endpoint=JAEGER_ENDPOINT)
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)
set_global_textmap(TraceContextTextMapPropagator())
tracer = trace.get_tracer("catalog_service")

# Prometheus metrics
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

# Business metrics
PRODUCTS_CREATED_TOTAL = Counter(
    "products_created_total",
    "Total products created",
    ["created_by_role"]
)
PRODUCTS_DELETED_TOTAL = Counter(
    "products_deleted_total",
    "Total products deleted"
)
PRODUCTS_UPDATED_TOTAL = Counter(
    "products_updated_total",
    "Total products updated"
)
PRODUCTS_VIEWED_TOTAL = Counter(
    "products_viewed_total",
    "Total product views"
)

app = FastAPI(
    title="Catalog Service API",
    description="Микросервис каталога товаров. RBAC: создание/удаление только для admin. + Observability",
    version="1.1.0",
    root_path="/catalog",
    docs_url="/docs",
    redoc_url="/redoc"
)

INSTANCE_ID = os.environ.get("INSTANCE_NAME", "catalog-1")
products_db = {}
next_id = 1

# Metrics middleware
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
            service_name="catalog_service"
        )
        return response
    except Exception as e:
        ERRORS_TOTAL.labels(service="catalog_service", error_type=type(e).__name__).inc()
        raise
    finally:
        context.detach(token)

# Metrics endpoint
@app.get("/metrics")
async def metrics():
    return Response(
        content=generate_latest(),
        media_type=CONTENT_TYPE_LATEST
    )

# RBAC helpers
def get_user(request: Request):
    user_id = request.headers.get("X-User-Id")
    role = request.headers.get("X-User-Role")
    if not user_id:
        raise HTTPException(status_code=401, detail="Unauthorized: нет данных пользователя от Gateway")
    return {"user_id": user_id, "role": role}

def require_admin(request: Request):
    user = get_user(request)
    if user["role"] != "admin":
        logger.warning("forbidden_admin_required", user_id=user["user_id"], service_name="catalog_service")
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

@app.get("/products")
def get_products(user: dict = Depends(get_user)):
    with tracer.start_as_current_span("get_products") as span:
        span.set_attribute("catalog.instance_id", INSTANCE_ID)
        PRODUCTS_VIEWED_TOTAL.inc()
        logger.info(
            "products_listed",
            count=len(products_db),
            instance_id=INSTANCE_ID,
            service_name="catalog_service"
        )
        return {
            "instance_id": INSTANCE_ID,
            "products": list(products_db.values())
        }

@app.get("/products/{product_id}")
def get_product_by_id(product_id: int, user: dict = Depends(get_user)):
    with tracer.start_as_current_span("get_product_by_id") as span:
        span.set_attribute("product.id", product_id)
        PRODUCTS_VIEWED_TOTAL.inc()

        if product_id not in products_db:
            logger.warning("product_not_found", product_id=product_id, service_name="catalog_service")
            raise HTTPException(status_code=404, detail="Товар не найден")

        logger.info("product_retrieved", product_id=product_id, service_name="catalog_service")
        return products_db[product_id]

@app.post("/products", status_code=201)
def create_product(product: ProductCreate, user: dict = Depends(require_admin)):
    with tracer.start_as_current_span("create_product") as span:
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

        span.set_attribute("product.id", new_product["id"])
        span.set_attribute("product.name", product.name)
        span.set_attribute("product.price", product.price)
        span.set_attribute("user.role", user["role"])

        PRODUCTS_CREATED_TOTAL.labels(created_by_role=user["role"]).inc()

        logger.info(
            "product_created",
            product_id=new_product["id"],
            product_name=product.name,
            created_by=user["user_id"],
            service_name="catalog_service"
        )
        return new_product

@app.put("/products/{product_id}")
def update_product(product_id: int, product: ProductUpdate, user: dict = Depends(require_admin)):
    with tracer.start_as_current_span("update_product") as span:
        span.set_attribute("product.id", product_id)

        if product_id not in products_db:
            logger.warning("product_not_found_for_update", product_id=product_id, service_name="catalog_service")
            raise HTTPException(status_code=404, detail="Товар не найден")

        existing_product = products_db[product_id]
        update_data = product.model_dump(exclude_unset=True)
        for key, value in update_data.items():
            existing_product[key] = value

        PRODUCTS_UPDATED_TOTAL.inc()

        logger.info(
            "product_updated",
            product_id=product_id,
            updated_fields=list(update_data.keys()),
            service_name="catalog_service"
        )
        return existing_product

@app.delete("/products/{product_id}")
def delete_product(product_id: int, user: dict = Depends(require_admin)):
    with tracer.start_as_current_span("delete_product") as span:
        span.set_attribute("product.id", product_id)

        if product_id not in products_db:
            logger.warning("product_not_found_for_delete", product_id=product_id, service_name="catalog_service")
            raise HTTPException(status_code=404, detail="Товар не найден")

        del products_db[product_id]
        PRODUCTS_DELETED_TOTAL.inc()

        logger.info(
            "product_deleted",
            product_id=product_id,
            deleted_by=user["user_id"],
            service_name="catalog_service"
        )
        return {"message": "Товар удален"}

@app.get("/health")
def health_check():
    return {"status": "healthy", "instance": INSTANCE_ID, "products": len(products_db)}

# Consul registration
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_HOST = os.getenv("INSTANCE_HOST", INSTANCE_ID)

def register_to_consul():
    payload = {
        "Name": "catalog-service",
        "ID": INSTANCE_ID,
        "Address": CONSUL_HOST,
        "Port": 8000,
        "Check": {"HTTP": f"http://{CONSUL_HOST}:8000/health", "Interval": "10s", "Timeout": "5s"}
    }
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/register", json=payload)
        logger.info("consul_registered", instance_id=INSTANCE_ID, service_name="catalog_service")
    except Exception as e:
        logger.error("consul_registration_error", error=str(e), service_name="catalog_service")

def deregister_from_consul():
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/deregister/{INSTANCE_ID}")
        logger.info("consul_deregistered", instance_id=INSTANCE_ID, service_name="catalog_service")
    except Exception as e:
        logger.error("consul_deregistration_error", error=str(e), service_name="catalog_service")

atexit.register(deregister_from_consul)
register_to_consul()