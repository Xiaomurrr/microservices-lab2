import http from 'k6/http';
import { check, group, sleep } from 'k6';
import { Rate, Trend, Counter } from 'k6/metrics';

// ЛР №9: нагрузочный тест реального бизнес-сценария
// Логин -> Просмотр товаров -> Создание заказа
// Запуск: k6 run tests/load_test.js
// Переменные: BASE_URL (по умолчанию http://localhost:8080), USERNAME, PASSWORD

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const USERNAME = __ENV.USERNAME || 'k6_user';
const PASSWORD = __ENV.PASSWORD || 'password123';

const loginErrors = new Rate('login_errors');
const catalogErrors = new Rate('catalog_errors');
const orderErrors = new Rate('order_errors');
const orderLatency = new Trend('order_latency_ms', true);
const totalRequests = new Counter('business_requests');

export const options = {
  scenarios: {
    load: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '20s', target: 20 },  // разогрев до 20 VUs
        { duration: '40s', target: 50 },  // нарастание до 50 VUs
        { duration: '30s', target: 100 }, // пик 100 VUs
        { duration: '15s', target: 0 },   // остывание
      ],
      gracefulRampDown: '5s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.10'],
    http_req_duration: ['p(95)<3000'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
};

export function setup() {
  const reg = http.post(`${BASE}/auth/register`, JSON.stringify({
    username: USERNAME,
    password: PASSWORD,
    role: 'user',
  }), { headers: { 'Content-Type': 'application/json' } });

  // 400 = пользователь уже существует — это нормально для повторного запуска
  if (reg.status !== 201 && reg.status !== 400) {
    throw new Error(`Не удалось подготовить пользователя: ${reg.status} ${reg.body}`);
  }
  return { username: USERNAME, password: PASSWORD };
}

export default function (data) {
  let token = '';
  let product = { id: 1, price: 1499.0 };

  group('01_login', () => {
    const res = http.post(`${BASE}/auth/login`, JSON.stringify({
      username: data.username,
      password: data.password,
    }), { headers: { 'Content-Type': 'application/json' }, tags: { step: 'login' } });
    const ok = check(res, {
      'login 200': (r) => r.status === 200,
      'token present': (r) => !!r.json('access_token'),
    });
    loginErrors.add(!ok);
    totalRequests.add(1);
    if (ok) {
      token = res.json('access_token');
    }
  });

  if (!token) {
    sleep(0.5);
    return;
  }

  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${token}`,
  };

  group('02_catalog', () => {
    const res = http.get(`${BASE}/products`, { headers, tags: { step: 'catalog' } });
    const ok = check(res, {
      'catalog 200': (r) => r.status === 200,
      'products array': (r) => Array.isArray(r.json('products')),
    });
    catalogErrors.add(!ok);
    totalRequests.add(1);
    if (ok) {
      const products = res.json('products');
      if (products && products.length > 0) {
        product = products[0];
      }
    }
  });

  group('03_create_order', () => {
    const res = http.post(`${BASE}/orders`, JSON.stringify({
      userId: data.username,
      items: [{ productId: product.id, quantity: 1 }],
      totalAmount: product.price,
    }), { headers, tags: { step: 'order' } });
    const ok = check(res, { 'order 201': (r) => r.status === 201 });
    orderErrors.add(!ok);
    orderLatency.add(res.timings.duration);
    totalRequests.add(1);
  });

  sleep(0.5);
}
