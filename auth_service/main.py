import os
import time
import atexit
import requests
import jwt
from datetime import datetime, timedelta, timezone
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.security import HTTPBearer
from pydantic import BaseModel
from passlib.context import CryptContext
from dotenv import load_dotenv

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

load_dotenv()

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
logger = structlog.get_logger("auth_service")

# OpenTelemetry initialization
JAEGER_ENDPOINT = os.getenv("JAEGER_ENDPOINT", "http://jaeger:4318/v1/traces")
resource = Resource.create({"service.name": "auth_service"})
provider = TracerProvider(resource=resource)
exporter = OTLPSpanExporter(endpoint=JAEGER_ENDPOINT)
provider.add_span_processor(BatchSpanProcessor(exporter))
trace.set_tracer_provider(provider)
set_global_textmap(TraceContextTextMapPropagator())
tracer = trace.get_tracer("auth_service")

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
AUTH_LOGINS_TOTAL = Counter(
    "auth_logins_total",
    "Total login attempts",
    ["status"]
)
AUTH_REGISTRATIONS_TOTAL = Counter(
    "auth_registrations_total",
    "Total registrations",
    ["status"]
)

app = FastAPI(
    title="Auth Service API",
    description="Микросервис аутентификации. Предоставляет регистрацию, вход по JWT и защиту эндпоинтов. + Observability",
    version="1.0.0",
    root_path="/auth",
    docs_url="/docs",
    redoc_url="/redoc"
)

security = HTTPBearer()
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
users_db = {}
SECRET_KEY = os.getenv("JWT_SECRET", "fallback_secret_change_me")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60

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
            service_name="auth_service"
        )
        return response
    except Exception as e:
        ERRORS_TOTAL.labels(service="auth_service", error_type=type(e).__name__).inc()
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

def create_token(data: dict):
    to_encode = data.copy()
    expire = datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    to_encode.update({"exp": expire})
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt

class UserRegister(BaseModel):
    username: str
    password: str
    role: str = "user"

class UserLogin(BaseModel):
    username: str
    password: str

@app.post("/register", status_code=201)
def register(user: UserRegister):
    with tracer.start_as_current_span("register_user") as span:
        span.set_attribute("user.username", user.username)
        span.set_attribute("user.role", user.role)

        if user.username in users_db:
            AUTH_REGISTRATIONS_TOTAL.labels(status="failed_exists").inc()
            logger.warning("user_already_exists", username=user.username, service_name="auth_service")
            raise HTTPException(status_code=400, detail="Пользователь уже зарегистрирован")

        hashed_password = pwd_context.hash(user.password)
        users_db[user.username] = {
            "password": hashed_password,
            "role": user.role
        }
        AUTH_REGISTRATIONS_TOTAL.labels(status="success").inc()
        logger.info("user_registered", username=user.username, role=user.role, service_name="auth_service")
        return {"message": "Пользователь успешно зарегистрирован", "username": user.username, "role": user.role}

@app.post("/login")
def login(user: UserLogin):
    with tracer.start_as_current_span("login_user") as span:
        span.set_attribute("user.username", user.username)

        if user.username not in users_db:
            AUTH_LOGINS_TOTAL.labels(status="failed_not_found").inc()
            logger.warning("login_failed_not_found", username=user.username, service_name="auth_service")
            raise HTTPException(status_code=401, detail="Неверный логин или пароль")

        stored_user = users_db[user.username]
        if not pwd_context.verify(user.password, stored_user["password"]):
            AUTH_LOGINS_TOTAL.labels(status="failed_wrong_password").inc()
            logger.warning("login_failed_wrong_password", username=user.username, service_name="auth_service")
            raise HTTPException(status_code=401, detail="Неверный логин или пароль")

        access_token = create_token(data={
            "sub": user.username,
            "role": stored_user["role"]
        })
        AUTH_LOGINS_TOTAL.labels(status="success").inc()
        logger.info("login_success", username=user.username, role=stored_user["role"], service_name="auth_service")
        return {
            "access_token": access_token,
            "token_type": "bearer",
            "role": stored_user["role"]
        }

@app.get("/me")
def get_me(request: Request):
    with tracer.start_as_current_span("get_me") as span:
        user_id = request.headers.get("X-User-Id")
        user_role = request.headers.get("X-User-Role")

        if not user_id:
            logger.warning("missing_user_id_header", service_name="auth_service")
            raise HTTPException(status_code=401, detail="Заголовок X-User-Id отсутствует")

        if user_id not in users_db:
            logger.warning("user_not_found_in_db", username=user_id, service_name="auth_service")
            raise HTTPException(status_code=404, detail="Пользователь не найден")

        logger.info("user_profile_retrieved", username=user_id, service_name="auth_service")
        return {
            "username": user_id,
            "role": user_role,
            "message": "Успешная авторизация"
        }

@app.get("/health")
def health_check():
    return {"status": "healthy", "service": "auth-service", "users": len(users_db)}

# CONSUL REGISTRATION
CONSUL_URL = os.getenv("CONSUL_URL", "http://consul:8500")
CONSUL_HOST = os.getenv("INSTANCE_HOST", "auth-service")

def register_to_consul():
    payload = {
        "Name": "auth-service",
        "ID": "auth-service-1",
        "Address": CONSUL_HOST,
        "Port": 8001,
        "Check": {"HTTP": f"http://{CONSUL_HOST}:8001/health", "Interval": "10s", "Timeout": "5s"}
    }
    try:
        r = requests.put(f"{CONSUL_URL}/v1/agent/service/register", json=payload, timeout=2)
        logger.info("consul_registered", status=r.status_code, service_name="auth_service")
    except Exception as e:
        logger.error("consul_registration_error", error=str(e), service_name="auth_service")

def deregister_from_consul():
    try:
        requests.put(f"{CONSUL_URL}/v1/agent/service/deregister/auth-service-1", timeout=2)
    except Exception:
        pass

atexit.register(deregister_from_consul)
register_to_consul()