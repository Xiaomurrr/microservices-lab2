from fastapi import FastAPI, HTTPException, Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel
from passlib.context import CryptContext
import jwt
from datetime import datetime, timedelta, timezone
import os
from dotenv import load_dotenv
from fastapi import Request

load_dotenv()

app = FastAPI(
    title="Auth Service API",
    description="Микросервис аутентификации. Предоставляет регистрацию, вход по JWT и защиту эндпоинтов.",
    version="1.0.0",
    root_path="/auth",
    docs_url="/docs",
    redoc_url="/redoc"
)

security = HTTPBearer()
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

# In-memory хранилище пользователей
users_db = {}

# Секретный ключ из переменных окружения
SECRET_KEY = os.getenv("JWT_SECRET", "fallback_secret_change_me")
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 60  # 1 час

def create_token(data: dict):
    """Генерация JWT с claims: sub, role, exp"""
    to_encode = data.copy()
    expire = datetime.now(timezone.utc) + timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    to_encode.update({"exp": expire})
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt

class UserRegister(BaseModel):
    username: str
    password: str
    role: str = "user"  # По умолчанию роль "user"

class UserLogin(BaseModel):
    username: str
    password: str

@app.post(
    "/register",
    summary="Регистрация нового пользователя",
    description="Принимает username, password, role (по умолчанию 'user'). Хеширует пароль bcrypt и сохраняет в in-memory хранилище.",
    tags=["Auth"],
    status_code=201,
    responses={
        400: {"description": "Пользователь с таким именем уже существует"}
    }
)
def register(user: UserRegister):
    if user.username in users_db:
        raise HTTPException(status_code=400, detail="Пользователь уже зарегистрирован")

    # Хешируем пароль (НЕ храним в открытом виде!)
    hashed_password = pwd_context.hash(user.password)
    users_db[user.username] = {
        "password": hashed_password,
        "role": user.role  # Сохраняем роль
    }

    return {"message": "Пользователь успешно зарегистрирован", "username": user.username, "role": user.role}

@app.post(
    "/login",
    summary="Аутентификация (Вход)",
    description="Проверяет учетные данные и возвращает JWT-токен с claims: sub (userId), role, exp.",
    tags=["Auth"],
    responses={
        401: {"description": "Неверный логин или пароль"}
    }
)
def login(user: UserLogin):
    if user.username not in users_db:
        raise HTTPException(status_code=401, detail="Неверный логин или пароль")

    stored_user = users_db[user.username]

    # Проверяем пароль через bcrypt
    if not pwd_context.verify(user.password, stored_user["password"]):
        raise HTTPException(status_code=401, detail="Неверный логин или пароль")

    # Генерируем JWT с claims: sub, role, exp
    access_token = create_token(data={
        "sub": user.username,
        "role": stored_user["role"]  # Добавляем роль в токен
    })
    
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "role": stored_user["role"]
    }

@app.get(
    "/me",
    summary="Получить данные текущего пользователя",
    description="Принимает заголовок X-User-Id от Gateway и возвращает данные пользователя.",
    tags=["Auth"],
    responses={
        401: {"description": "Заголовок X-User-Id отсутствует"}
    }
)
def get_me(request: Request):
    # Получаем userId из заголовка, переданного Gateway
    user_id = request.headers.get("X-User-Id")
    user_role = request.headers.get("X-User-Role")
    
    if not user_id:
        raise HTTPException(status_code=401, detail="Заголовок X-User-Id отсутствует")
    
    if user_id not in users_db:
        raise HTTPException(status_code=404, detail="Пользователь не найден")
    
    return {
        "username": user_id,
        "role": user_role,
        "message": "Успешная авторизация"
    }

@app.get("/debug/secret")
def debug_secret():
    return {"service": "auth", "secret": SECRET_KEY}