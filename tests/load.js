import http from 'k6/http';
import { check } from 'k6';

// Прокси, а не апстрим напрямую — грузим то, что чиним.
const BASE = __ENV.TARGET || 'http://127.0.0.1:8080';

export const options = {
  // Разгон → плато → спад. Крутится вокруг стадий из config.yaml (нагрузка на пул).
  stages: [
    { duration: '10s', target: 20 },
    { duration: '30s', target: 20 },
    { duration: '5s', target: 0 },
  ],
  thresholds: {
    http_req_failed: ['rate<0.01'],      // <1% ошибок
    http_req_duration: ['p(95)<500'],    // 95-й перцентиль < 500ms
  },
};

export default function () {
  const get = http.get(`${BASE}/`);
  check(get, {
    'GET 200': (r) => r.status === 200,
    'GET body': (r) => r.body.includes('Hello'),
  });

  const post = http.post(`${BASE}/echo`, JSON.stringify({ a: 1 }), {
    headers: { 'Content-Type': 'application/json' },
  });
  check(post, { 'POST 201': (r) => r.status === 201 });
}
