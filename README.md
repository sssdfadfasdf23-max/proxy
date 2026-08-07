# asyncio-server

Учебный обратный HTTP-прокси (мини-nginx) на чистом `asyncio`. Принимает
HTTP/1.1 от клиентов и балансирует их по нескольким апстримам, переиспользуя
соединения.

## Что умеет

- **Round-robin** по списку апстримов; мёртвый апстрим пропускается, запрос
  уходит следующему (`proxy/upstream_pool.py`, `proxy/client_handler.py`).
- **Стриминг в обе стороны без буферизации тел**: тело запроса читается у
  клиента кусками по 64 KiB и сразу пишется апстриму, тело ответа — наоборот
  (`proxy/http.py`). Backpressure — `await writer.drain()` на каждом куске:
  медленный получатель тормозит чтение из источника через TCP receive window.
- **Пул keep-alive соединений** на каждый апстрим с ограничением через
  `Semaphore` — не открываем сокет на каждый запрос (иначе TIME_WAIT выжигает
  эфемерные порты).
- **Честный HTTP/1.1-фрейминг** запросов и ответов по `Content-Length` и
  `Transfer-Encoding: chunked` — границу сообщения определяет протокол, а не
  размер буфера (`proxy/http.py`).
- **`Expect: 100-continue`**: прокси сам отвечает клиенту `100 Continue`, иначе
  при стриминге получается взаимная блокировка (клиент ждёт разрешения слать
  тело, прокси ждёт тело).
- **Таймауты** на connect / read / write и общий бюджет цикла
  запрос→ответ (заодно idle-таймаут против slow-loris).
- **Лимиты**: одновременно обрабатываемых клиентов (`max_client_conns`) и
  соединений к каждому апстриму (`max_conns_per_upstream`).
- **Graceful shutdown** по SIGINT/SIGTERM: перестаём принимать новых, даём
  in-flight запросам доиграть, не уложившихся рубим (`proxy/main.py`).
- **Конфиг в YAML**, валидируется через pydantic (`proxy/config.py`).

### Про ретраи

Запрос перекидывается на следующий апстрим только до того, как из клиента
прочитан первый байт тела: тело стримится и в памяти не остаётся, повторить его
нечем. На практике это значит, что `GET`/`HEAD`/`DELETE` (тела нет) ретраятся
как обычно, а `POST`/`PUT` — только если апстрим отвалился на connect. Если
сбой случился позже, соединение с клиентом рвётся честно, вместо того чтобы
досылать ему второй ответ поверх первого.

Это осознанный размен: буферизация запроса целиком (как `proxy_request_buffering
on` в nginx) вернула бы ретраи, но убила бы стриминг запроса.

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
  test_streaming.py  стриминг обеих сторон, ретраи, chunked, 100-continue
  test_shutdown.py   поведение keep-alive при graceful shutdown
  load.js            k6-сценарий
```

Тесты — обычные скрипты на `assert`, без фреймворков:

```bash
PYTHONPATH=. python tests/test_streaming.py
PYTHONPATH=. python tests/test_shutdown.py
```
