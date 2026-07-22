# asyncio-server

Учебный обратный HTTP-прокси (мини-nginx) на чистом `asyncio`. Принимает
HTTP/1.1 от клиентов и балансирует их по нескольким апстримам, переиспользуя
соединения.

## Что умеет

- **Round-robin** по списку апстримов; мёртвый апстрим пропускается, запрос
  уходит следующему (`proxy/upstream_pool.py`, `proxy/client_handler.py`).
- **Пул keep-alive соединений** на каждый апстрим с ограничением через
  `Semaphore` — не открываем сокет на каждый запрос (иначе TIME_WAIT выжигает
  эфемерные порты).
- **Честный HTTP/1.1-фрейминг** запросов и ответов по `Content-Length` и
  `Transfer-Encoding: chunked` — границу сообщения определяет протокол, а не
  размер буфера (`proxy/http.py`).
- **Таймауты** на connect / read / write и общий бюджет цикла
  запрос→ответ (заодно idle-таймаут против slow-loris).
- **Конфиг в YAML**, валидируется через pydantic (`proxy/config.py`).

## Установка

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Запуск

```bash
# 1. Поднять апстримы (echo-приложение на FastAPI) на 9001 и 9002
python tests/echo_app.py                    # слушает :9001
uvicorn tests.echo_app:app --port 9002      # второй апстрим

# 2. Запустить прокси (читает config.yaml из корня)
python -m proxy.main

# 3. Проверить
curl http://127.0.0.1:8080/
curl -X POST http://127.0.0.1:8080/echo -H 'Content-Type: application/json' -d '{"a":1}'
```

## Конфигурация (`config.yaml`)

```yaml
listen: "127.0.0.1:8080"
upstreams:
  - { host: "127.0.0.1", port: 9001 }
  - { host: "127.0.0.1", port: 9002 }
timeouts:            # всё в миллисекундах
  connect_ms: 1000
  read_ms: 15000
  write_ms: 15000
  total_ms: 30000    # бюджет на один цикл запрос→ответ
limits:
  max_client_conns: 1000
  max_conns_per_upstream: 100
logging:
  level: "info"
```

## Нагрузочный тест (k6)

```bash
k6 run tests/load.js                     # цель по умолчанию — прокси на :8080
k6 run -e TARGET=http://127.0.0.1:9001 tests/load.js   # или напрямую в апстрим
```

Пороги: <1% ошибок, p95 < 500ms.

## Структура

```
proxy/
  main.py            точка входа, asyncio.start_server
  client_handler.py  цикл обслуживания клиента, forward + ретраи
  upstream_pool.py   пул соединений и round-robin по апстримам
  http.py            парсинг/фрейминг HTTP/1.1
  config.py          загрузка и валидация config.yaml
tests/
  echo_app.py        апстрим-заглушка (FastAPI)
  load.js            k6-сценарий
```
