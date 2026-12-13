# Payments

Асинхронный сервис обработки платежей. Документация — в `docs/`.

## Для проверяющего

[Что это](#что-это) · [Требования](#требования) · [Запуск и остановка](#запуск-и-остановка) ·
[API-ключ](#api-ключ) · [POST и GET](#запросы-post-и-get) ·
[Свой приёмник](#свой-приёмник-webhook-и-проверка-подписи) ·
[GATEWAY_FAILURE_MODE](#режим-gateway_failure_mode-и-dlq) ·
[Повторы и DLQ](#отложенные-повторы-dlq-и-диагностика) · [Проверки](#проверки-и-отчёты) ·
[Ограничения](#допущения-и-ограничения) · [Тир](#тир-приёмки) ·
[Глоссарий](#глоссарий-replay-republish-retry) · [Чек-лист](#что-можно-повторить-по-этому-readme)

Все выводы ниже получены настоящими командами на текущем стенде; ключи нигде не показаны,
данные синтетические. Блоки, помеченные `<!-- clean-clone -->`, `tools/clean_clone_check.sh`
выполняет буквально на свежем клоне (см. [Проверки](#проверки-и-отчёты)).

### Что это

Микросервис приёма платежей: `POST /api/v1/payments` → 202, один consumer RabbitMQ эмулирует
шлюз (2–5 с, 90% успех), пишет результат в PostgreSQL и шлёт подписанный webhook с тремя
попытками и DLQ. Деньги не списываются. Спецификация — `docs/payments-spec-v1.2.md`, тест-план —
`docs/payments-test-plan-v1.2.md`, план реализации — `docs/payments-implementation-plan-v1.2.md`,
контракт — `contracts/openapi.yaml` и `contracts/messages/`.

Три инварианта, вокруг которых всё построено:

1. Платёж и первое задание Outbox фиксируются одной транзакцией или не фиксируются вовсе.
2. Исход платежа записывается один раз; повтор любого шага после падения не меняет его.
3. Любое решение (результат, новое задание, DLQ) попадает в БД до ACK сообщения.

```mermaid
flowchart LR
    C[Клиент] -->|POST, X-API-Key, Idempotency-Key| API
    API -->|T1: payments + outbox| PG[(PostgreSQL)]
    API -->|202| C
    PUB[Publisher<br/>тот же процесс consumer] -->|LISTEN/NOTIFY + poll| PG
    PUB -->|mandatory + confirm| Q[payments.new]
    Q --> H[Handler<br/>один, manual ACK]
    H -->|эмуляция 2–5 с| H
    H -->|T2: исход + webhook.send| PG
    H -->|POST + HMAC| WH[Webhook клиента]
    H -->|T3: delivered / retry / dead| PG
    PUB -->|*.dead, invalid.message| DLQ[payments.dlq]
```

Состояния платежа и доставки (`status / webhook.status` в ответе GET):

```mermaid
stateDiagram-v2
    direction LR
    state "pending / not_ready" as p
    state "succeeded / scheduled" as s
    state "failed / scheduled" as f
    state "… / retry" as r
    state "… / delivered" as d
    state "… / dead_letter" as dl
    [*] --> p: POST
    p --> s: эмулятор OK
    p --> f: declined | 3 техн. ошибки
    p --> p: техн. ошибка #1, #2 (+ задание с задержкой)
    s --> d: 2xx
    f --> d: 2xx
    s --> r: ошибка #1
    f --> r: ошибка #1
    r --> r: ошибка #2
    r --> d: 2xx
    r --> dl: ошибка #3
```

Что стоит знать заранее. Повтор POST с тем же ключом возвращает 202 с *текущим* статусом и
`Idempotency-Replayed: true`. Из коробки демо доставляет webhook на встроенный `webhook-mock`;
на любой публичный HTTP(S)-адрес — после открытия сети `egress` (`EGRESS_INTERNAL=false`, см.
[Свой приёмник](#свой-приёмник-webhook-и-проверка-подписи)); приватные сети блокируются всегда.
«10% ошибок» по умолчанию — окончательный отказ `declined`; альтернативная трактовка
(временная ошибка → 3 попытки → DLQ) включается одной константой, см.
[ниже](#режим-gateway_failure_mode-и-dlq).

### Требования

- Docker Engine ≥ 25 и Docker Compose ≥ 2.24 (или Docker Desktop). Проверено на Engine 29.1.3,
  Compose 5.8.1, Linux x86_64. Python, PostgreSQL и RabbitMQ на хосте не нужны.
- `bash` и `curl` — для примеров ниже. `python3` (только стандартная библиотека) нужен лишь для
  `tools/verify_webhook.py`, проверки подписи на стороне приёмника.
- Свободный порт `127.0.0.1:8000`; другой задаётся `API_PORT` в `.env` (образец — `.env.example`).
- Интернет нужен для сборки образов (базовые образы по digest, колёса PyPI по `uv.lock`). Сам
  стенд в интернет не ходит: сеть `egress` закрыта, пока её не открыть для доставки на внешний
  приёмник (`EGRESS_INTERNAL=false`).

Устройство сетей, образов и файлов секретов — раздел [Требования к хосту](#требования-к-хосту).

### Запуск и остановка

Из корня репозитория:

<!-- clean-clone -->
```bash
if test ! -L .secrets; then
    docker compose -f compose.bootstrap.yaml run --build --rm bootstrap   # секреты в .secrets/, один раз
else
    echo '.secrets is a symbolic link: bootstrap not run' >&2; false
fi
docker compose --profile demo up --build -d --wait                    # postgres, rabbitmq, migrate, api, api-proxy, consumer, webhook-mock
docker compose --profile demo run --rm --no-deps smoke                # POST → повтор → конфликт → итог → webhook
```

```text
bootstrap: /secrets (profile local)
  created  api_key
  created  webhook_key
  created  db_admin_password
  created  db_migrator_password
  created  db_api_password
  created  db_worker_password
  created  amqp_password
  created  db_diag_password
bootstrap: 8 created, 0 kept, all distinct
...
smoke: ok   api-key        0 ms  /run/secrets/api_key
smoke: ok   live          94 ms
smoke: ok   ready         15 ms
smoke: ok   create        27 ms  payment 01a26fe5-5d03-70eb-a7ab-f70d44717926
smoke: ok   replay        11 ms  same payment_id
smoke: ok   conflict      12 ms  idempotency_conflict
smoke: ok   final       4662 ms  succeeded
smoke: ok   webhook       25 ms  delivered, attempts 1
smoke: ok   mock          23 ms  event recorded once, calls 1
smoke: all steps passed in 5.0 s
```

Повторный bootstrap существующие секреты не трогает (`0 created, 8 kept`). Каталог `.secrets`
не должен быть символической ссылкой: Docker смонтировал бы её цель, и bootstrap отдал бы
uid 10001 чужой каталог; внутри контейнера ссылку уже не видно, поэтому проверка идёт на хосте.
Bootstrap и сам отказывается работать, если источник монтирования называется не `.secrets`.
`up` с профилем
`demo` один раз запускает и `smoke` (он в том же профиле), поэтому в `ps` он виден как
завершившийся с кодом 0. Состояние и логи:

```bash
docker compose ps -a --format 'table {{.Service}}\t{{.Status}}'
docker compose logs --tail 100 consumer
```

```text
SERVICE        STATUS
api            Up About a minute (unhealthy)
api-proxy      Up 55 seconds (healthy)
consumer       Up 54 seconds (healthy)
migrate        Exited (0) About a minute ago
postgres       Up About a minute (healthy)
rabbitmq       Up About a minute (healthy)
smoke          Exited (0) 36 seconds ago
webhook-mock   Up About a minute (healthy)
```

`unhealthy` у `api` в этом выводе — проверка здоровья (`payments.tools.health api`, таймаут 5 с)
не укладывалась в срок: прогон шёл на сильно загруженной машине. Запросы при этом
обслуживались (все примеры ниже сняты с того же стенда), а `up --wait` перед этим дождался `healthy`.

Остановка и повторный старт:

```bash
docker compose --profile demo down           # контейнеры и сети; тома, платежи и задания сохраняются
docker compose --profile demo up -d --wait   # тот же стенд с теми же данными
docker compose --profile demo down -v        # всё вместе с томами (БД, брокер, mock)
```

Без профиля `demo` (`docker compose up --build -d --wait`) поднимаются только основные сервисы:
адрес mock без приёмника даёт предсказуемую недоставку, внешние адреса — недоставку из-за
закрытого `egress`.

### API-ключ

Ключ лежит в `.secrets/api_key`; файл принадлежит uid 10001 и имеет режим 0600, пользователь
хоста его не читает, и это намеренно. Копировать ключ в команду, `.env` или историю shell не
нужно: его прочитает контейнер `api`, которому он смонтирован, прямо в переменную текущей
оболочки, а curl получит заголовок через файловый дескриптор, а не через аргументы (их видно
в `ps`):

<!-- clean-clone -->
```bash
API="http://127.0.0.1:${API_PORT:-8000}"
API_KEY="$(docker compose exec -T api cat /run/secrets/api_key)"
api() { curl -sS -H @<(printf 'X-API-Key: %s\n' "$API_KEY") "$@"; }
```

Переменная не экспортируется, `printf` — встроенная команда bash, значение нигде не выводится;
после работы — `unset API_KEY`. Нужен именно bash (подстановка процесса `<(...)`). Без ключа,
с неверным или повторённым ключом любой путь, включая проверки здоровья, отвечает одинаково:

```bash
curl -sS -i "$API/health/live"
```

```text
HTTP/1.1 401 Unauthorized
date: Sun, 13 Dec 2026 15:22:40 GMT
content-type: application/problem+json
www-authenticate: ApiKey
content-length: 181
x-request-id: 01a26fff-bff6-7410-88f9-a69d9b280add
cache-control: no-store

{"type":"urn:payments:error:unauthorized","title":"Нужен корректный X-API-Key","status":401,"code":"unauthorized","request_id":"01a26fff-bff6-7410-88f9-a69d9b280add"}
```

### Запросы POST и GET

Тело — пример из §3.2 спецификации. `Idempotency-Key` — новый на каждую бизнес-операцию; при
потере ответа повторяется тот же ключ с тем же телом.

<!-- clean-clone -->
```bash
IDEMPOTENCY_KEY="order-1042-$(date +%s)"
PAYMENT='{"amount": "1500.00", "currency": "RUB", "description": "Заказ 1042",
          "metadata": {"order_id": "1042"}, "webhook_url": "http://webhook-mock:8080/hooks/payments"}'
api -i -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $IDEMPOTENCY_KEY" -d "$PAYMENT"
```

```text
HTTP/1.1 202 Accepted
date: Sun, 13 Dec 2026 15:22:40 GMT
location: /api/v1/payments/01a26fff-c030-7633-ade8-a2f70d09a1cb
idempotency-replayed: false
content-length: 115
content-type: application/json
x-request-id: 01a26fff-c029-7610-8081-73878e37ce61
cache-control: no-store

{"payment_id":"01a26fff-c030-7633-ade8-a2f70d09a1cb","status":"pending","created_at":"2026-12-13T15:22:41.590766Z"}
```

Повтор (replay) с тем же ключом и телом безопасен и возвращает тот же `payment_id`, поэтому ID
удобно взять повтором. GET сразу после создания:

<!-- clean-clone -->
```bash
PAYMENT_ID="$(api -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $IDEMPOTENCY_KEY" -d "$PAYMENT" | sed -n 's/.*"payment_id":"\([^"]*\)".*/\1/p')"
api -i "$API/api/v1/payments/$PAYMENT_ID"
```

```text
HTTP/1.1 200 OK
date: Sun, 13 Dec 2026 15:22:40 GMT
content-length: 415
content-type: application/json
x-request-id: 01a26fff-c0e9-76dc-801c-4defce54316c
cache-control: no-store

{"payment_id":"01a26fff-c030-7633-ade8-a2f70d09a1cb","amount":"1500.00","currency":"RUB","description":"Заказ 1042","metadata":{"order_id":"1042"},"webhook_url":"http://webhook-mock:8080/hooks/payments","status":"pending","failure_code":null,"created_at":"2026-12-13T15:22:41.590766Z","processed_at":null,"webhook":{"event_id":null,"status":"not_ready","attempts":0,"next_attempt_at":null,"delivered_at":null}}
```

Через несколько секунд платёж завершён и событие доставлено в `webhook-mock`; повтор POST
теперь отдаёт текущий статус:

<!-- clean-clone -->
```bash
sleep 10
api -i "$API/api/v1/payments/$PAYMENT_ID"
api -i -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $IDEMPOTENCY_KEY" -d "$PAYMENT"
```

```text
HTTP/1.1 200 OK
date: Sun, 13 Dec 2026 15:22:50 GMT
content-length: 501
content-type: application/json
x-request-id: 01a26fff-e853-7428-b6e0-33455f261135
cache-control: no-store

{"payment_id":"01a26fff-c030-7633-ade8-a2f70d09a1cb","amount":"1500.00","currency":"RUB","description":"Заказ 1042","metadata":{"order_id":"1042"},"webhook_url":"http://webhook-mock:8080/hooks/payments","status":"succeeded","failure_code":null,"created_at":"2026-12-13T15:22:41.590766Z","processed_at":"2026-12-13T15:22:43.863795Z","webhook":{"event_id":"01a26fff-c920-7747-84ee-21539f17abe7","status":"delivered","attempts":1,"next_attempt_at":null,"delivered_at":"2026-12-13T15:22:44.077345Z"}}
HTTP/1.1 202 Accepted
date: Sun, 13 Dec 2026 15:22:50 GMT
location: /api/v1/payments/01a26fff-c030-7633-ade8-a2f70d09a1cb
idempotency-replayed: true
content-length: 117
content-type: application/json
x-request-id: 01a26fff-e87b-71d3-933c-11ce67ba228d
cache-control: no-store

{"payment_id":"01a26fff-c030-7633-ade8-a2f70d09a1cb","status":"succeeded","created_at":"2026-12-13T15:22:41.590766Z"}
```

Ошибки — `application/problem+json`, `request_id` совпадает с `X-Request-ID`. Тот же ключ с
другим телом — 409, неверные поля — 422 со списком полей и причин (без входных значений),
запрещённый адрес webhook — 422 `webhook_not_allowed`:

<!-- clean-clone -->
```bash
api -i -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $IDEMPOTENCY_KEY" -d "${PAYMENT/1500.00/1500.01}"
api -i -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: bad-$(date +%s)" \
  -d '{"amount": "0.001", "currency": "rub", "webhook_url": "http://webhook-mock:8080/hooks/payments"}'
api -i -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: private-$(date +%s)" \
  -d '{"amount": "1.00", "currency": "RUB", "webhook_url": "http://192.168.1.10:8080/hook"}'
```

```text
HTTP/1.1 409 Conflict
date: Sun, 13 Dec 2026 15:22:50 GMT
content-length: 231
content-type: application/problem+json
x-request-id: 01a26fff-e8a6-7034-8917-23f6b709876a
cache-control: no-store

{"type":"urn:payments:error:idempotency_conflict","title":"Ключ уже использован для другого запроса","status":409,"code":"idempotency_conflict","request_id":"01a26fff-e8a6-7034-8917-23f6b709876a"}
HTTP/1.1 422 Unprocessable Content
date: Sun, 13 Dec 2026 15:22:51 GMT
content-length: 315
content-type: application/problem+json
x-request-id: 01a26fff-e8fc-7670-b5f0-3fd3af61c0be
cache-control: no-store

{"type":"urn:payments:error:validation_error","title":"Поля запроса не прошли проверку","status":422,"code":"validation_error","request_id":"01a26fff-e8fc-7670-b5f0-3fd3af61c0be","errors":[{"field":"amount","reason":"invalid_format"},{"field":"currency","reason":"unsupported_currency"}]}
HTTP/1.1 422 Unprocessable Content
date: Sun, 13 Dec 2026 15:22:51 GMT
content-length: 272
content-type: application/problem+json
x-request-id: 01a26fff-e9a9-775b-b09e-5b7f26fc1c8b
cache-control: no-store

{"type":"urn:payments:error:webhook_not_allowed","title":"Адрес webhook запрещён политикой","status":422,"code":"webhook_not_allowed","request_id":"01a26fff-e9a9-775b-b09e-5b7f26fc1c8b","errors":[{"field":"webhook_url","reason":"address_forbidden"}]}
```

Невалидный запрос ключ не занимает. Полный контракт с остальными кодами (400, 404, 405, 413,
415, 503) — `contracts/openapi.yaml`.

### Свой приёмник webhook и проверка подписи

В демо-режиме (`APP_ENV=local`, политика `any_public`) годится любой абсолютный `http://` или
`https://` адрес с публичным IP: свой сервер или сервис вроде webhook.site. Loopback, частные,
link-local, multicast и служебные адреса запрещены: литеральный IP отклоняется сразу (422 выше),
имя, которое разрешается в такой адрес, — перед каждой попыткой доставки
(`destination_forbidden`, пакет не отправляется). Редиректы не выполняются, успех — любой 2xx.

1. Открыть consumer выход в интернет: сеть `egress` по умолчанию закрыта. Сеть пересоздаётся,
   поэтому сначала `down`:

   ```bash
   grep -q '^EGRESS_INTERNAL=false$' .env 2>/dev/null || printf '\nEGRESS_INTERNAL=false\n' >> .env
   docker compose --profile demo config --quiet
   docker compose --profile demo down
   docker compose --profile demo up -d --wait
   ```

2. Создать платёж со своим адресом вместо `https://example.com/payments-webhook`. Здесь
   `example.com` POST не принимает (4xx), поэтому видны все три попытки и `dead_letter`; с
   работающим приёмником будет `delivered` с первой попытки:

   ```bash
   EXTERNAL_ID="$(api -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
     -H "Idempotency-Key: external-$(date +%s)" \
     -d '{"amount": "1.00", "currency": "RUB", "webhook_url": "https://example.com/payments-webhook"}' \
     | sed -n 's/.*"payment_id":"\([^"]*\)".*/\1/p')"
   sleep 30
   api "$API/api/v1/payments/$EXTERNAL_ID"
   docker compose exec consumer python -m payments.tools.diag --payment "$EXTERNAL_ID"
   ```

   ```text
   {"payment_id":"01a27013-54fd-72c8-b3a2-886e9c54b5d2","amount":"1.00","currency":"RUB","description":"","metadata":{},"webhook_url":"https://example.com/payments-webhook","status":"failed","failure_code":"declined","created_at":"2026-12-13T15:44:04.867926Z","processed_at":"2026-12-13T15:44:09.647224Z","webhook":{"event_id":"01a27013-67b2-7380-82d9-951a45a043b4","status":"dead_letter","attempts":3,"next_attempt_at":null,"delivered_at":null}}
   payment 01a27013-54fd-72c8-b3a2-886e9c54b5d2 at 2026-12-13T15:44:39.362767Z
     status            failed (declined) · process attempts 1
     created           2026-12-13T15:44:04.867926Z · updated 2026-12-13T15:44:19.005862Z
     processed         2026-12-13T15:44:09.647224Z · event 01a27013-67b2-7380-82d9-951a45a043b4
     webhook           dead_letter · attempts 3 · next - · delivered - · last error http_4xx

   outbox chain (5 rows)
     01a27013-54fd-72c8-b3a2-886ff7bc232f  payment.process #1  handled
         request 01a27013-54f6-7586-a243-364674a940a1 · available 2026-12-13T15:44:04.867926Z · publish attempts 1 · published 2026-12-13T15:44:04.925381Z · handled 2026-12-13T15:44:09.647224Z
     01a27013-67b2-7380-82d9-951bbe59696f  webhook.send #1  handled
         request 01a27013-54f6-7586-a243-364674a940a1 · available 2026-12-13T15:44:09.647224Z · publish attempts 1 · published 2026-12-13T15:44:09.713845Z · handled 2026-12-13T15:44:10.757549Z
     01a27013-6c08-75a8-a1df-2c54b2d9c850  webhook.send #2  handled
         request 01a27013-54f6-7586-a243-364674a940a1 · available 2026-12-13T15:44:12.757549Z · publish attempts 1 · published 2026-12-13T15:44:12.874190Z · handled 2026-12-13T15:44:13.794854Z
     01a27013-77e8-74d1-9c61-7184fa3d6a2b  webhook.send #3  handled
         request 01a27013-54f6-7586-a243-364674a940a1 · available 2026-12-13T15:44:17.794854Z · publish attempts 1 · published 2026-12-13T15:44:18.041864Z · handled 2026-12-13T15:44:19.005862Z
     01a27013-8c44-745a-b621-0255fd8673f3  webhook.dead #3  dead_lettered
         request 01a27013-54f6-7586-a243-364674a940a1 · available 2026-12-13T15:44:19.005862Z · publish attempts 1 · published 2026-12-13T15:44:19.056171Z · reason http_4xx · source 01a27013-77e8-74d1-9c61-7184fa3d6a2b
   ```

3. Проверить подпись принятого запроса. Приёмник получает `POST` с заголовками
   `Content-Type: application/json`, `X-Webhook-Id`, `X-Webhook-Timestamp`, `X-Webhook-Attempt`,
   `X-Webhook-Signature`; API-ключа и ключа идемпотентности в нём нет. Настоящий запрос,
   доставленный в `webhook-mock` (снят с сети `delivery`):

   ```text
   POST /hooks/payments HTTP/1.1
   Host: webhook-mock:8080
   User-Agent: payments-webhook/1
   Accept: */*
   Accept-Encoding: identity
   Connection: close
   Content-Type: application/json
   X-Webhook-Id: 01a26fe9-8bc8-778a-9c1e-6630c7a47630
   X-Webhook-Timestamp: 1797173906
   X-Webhook-Attempt: 1
   X-Webhook-Signature: v1=60837f7c75911a07aa733517ebef56dde327004fbdcd2a9561659cfcb5939f89
   Content-Length: 327

   {"api_version":"v1","created_at":"2026-12-13T14:58:26.375114Z","data":{"amount":"42.00","currency":"USD","failure_code":null,"payment_id":"01a26fe9-7e9e-7481-bb8f-c1668f8ca23d","processed_at":"2026-12-13T14:58:26.375114Z","status":"succeeded"},"event_id":"01a26fe9-8bc8-778a-9c1e-6630c7a47630","event_type":"payment.succeeded"}
   ```

   Подпись — `"v1=" + hex(HMAC-SHA256(secret, timestamp + "." + raw_body))`, где `secret` —
   32 байта из 64 hex-символов файла `webhook_key`, а `raw_body` — байты тела ровно как пришли
   (канонический JSON, без перевода строки в конце). Получатель проверяет окно ±300 с, подпись за
   постоянное время и совпадение `X-Webhook-Id` с `event_id`, затем дедуплицирует по `event_id`.
   Минимальная проверка на стандартной библиотеке Python:

   ```python
   import hashlib
   import hmac
   import json
   import time


   def verify(secret_hex: str, body: bytes, timestamp: str, signature: str, webhook_id: str) -> bool:
       if not (timestamp.isascii() and timestamp.isdigit()) or abs(time.time() - int(timestamp)) > 300:
           return False
       signed = timestamp.encode() + b"." + body
       expected = "v1=" + hmac.new(bytes.fromhex(secret_hex), signed, hashlib.sha256).hexdigest()
       if not hmac.compare_digest(expected.encode(), signature.encode("utf-8", "replace")):
           return False
       return json.loads(body)["event_id"] == webhook_id
   ```

   То же с разбором ошибок — `tools/verify_webhook.py`. Секрет читается из контейнера через
   подстановку процесса и в файлы не попадает, тело сохраняется байт в байт (у webhook.site —
   «Raw content»), значения заголовков передаются как есть; `--now` нужен, только если проверка идёт позже 300 с после
   отправки:

   ```bash
   python3 tools/verify_webhook.py \
     --secret-file <(docker compose exec -T consumer cat /run/secrets/webhook_key) --body-file body.json \
     --timestamp 1797173906 --id 01a26fe9-8bc8-778a-9c1e-6630c7a47630 \
     --signature v1=60837f7c75911a07aa733517ebef56dde327004fbdcd2a9561659cfcb5939f89 --now 1797173906
   ```

   ```text
   verify_webhook: OK: event 01a26fe9-8bc8-778a-9c1e-6630c7a47630, 327 bytes, body sha256 ef1bb9862697795f93b5673b6b84e8f333d570d2b51bea65c6feb9a50edeef9c
   ```

   Контрольный вектор Приложения B (учебный секрет, только для тестов):

   ```bash
   python3 tools/verify_webhook.py --appendix-b
   ```

   ```text
   verify_webhook: OK: event 9ed0379a-c6e1-484d-b54d-44c5bf79c210, 329 bytes, body sha256 bf82ebc2753ebe78bfce58e641dc416c7e8ba347641dbad9cea3f5c4d88237c9
   ```

Обратно: убрать строку из `.env`, затем `down` и `up -d --wait`.

### Режим GATEWAY_FAILURE_MODE и DLQ

Жеребьёвка делается один раз при создании платежа (`secrets.randbelow(10)`, отрицательный исход
с вероятностью 1/10) и хранится в БД, поэтому повтор после сбоя исход не меняет. Клиент на него
повлиять не может: управляющих заголовков, «особых» сумм и полей нет. Что значит отрицательный
исход, задаёт константа домена `GATEWAY_FAILURE_MODE` в `src/payments/domain/constants.py`
(не настройка окружения, §8.2):

| Режим | Отрицательный исход | Платёж | Webhook | DLQ |
|---|---|---|---|---|
| `declined` (по умолчанию) | Окончательный отказ шлюза | `failed / declined` после 1 попытки | `payment.failed` | Ничего |
| `transient` | Временная недоступность на каждой попытке | `failed / processing_exhausted` после 3 попыток (+2 с, +4 с) | `payment.failed` | `payment.dead` |

Отказ в режиме по умолчанию: создать пачку платежей и через пару минут посмотреть сводку
(в неё входят и платежи предыдущих примеров; ниже — только вывод `diag`, 20 ответов 202
опущены):

```bash
for i in $(seq 1 20); do
  api -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: batch-$(date +%s)-$i" \
    -d '{"amount": "10.00", "currency": "RUB", "webhook_url": "http://webhook-mock:8080/hooks/payments"}'
  echo
done
sleep 120
docker compose exec consumer python -m payments.tools.diag
```

```text
diag summary at 2026-12-13T15:27:55.830209Z

payments            total 25
  status            pending 0 · succeeded 23 · failed 2
  failure_code      declined 2 · processing_exhausted 0
  webhook           not_ready 0 · scheduled 0 · retry 0 · delivered 24 · dead_letter 1
outbox              rows 53
  by kind           payment.process 25 · webhook.send 27 · payment.dead 0 · webhook.dead 1
  retries           payment.process 0 · webhook.send 2
  backlog           unpublished 0 · due 0 · backing off 0 · leased 0 · lag 0 s
  stuck > 10 min    0
  unpublishable     0
  older than 30 d   0
orphaned payments   0 · no open task of payment.process 0 · webhook.send 0
delivery (60 min)  count 24 · p50 74656 ms · p95 75667 ms
connections         visible 4 · listening 1
broker              payments.new 0 msg / 1 consumers · payments.dlq 2 msg / 0 consumers

checks
  ok    stuck_rows                    0  <= 0
  ok    unpublishable_rows            0  <= 0
  ok    publish_lag_seconds           0  <= 60
  ok    orphaned_payments             0  <= 0
  FAIL  dlq_depth                     2  <= 0
  ok    consumers                     1  >= 1
```

Отрицательный исход выпал двум платежам из пачки: `failed / declined` после одной попытки,
`payment.dead` нет. Примеры выполнялись подряд на одном стенде, поэтому `dead_letter 1` и
`dlq_depth 2` — от примеров недоставки и карантина из следующего раздела, они шли раньше.
Задержка доставки (p50 около 73 с) — следствие той же загрузки машины и общей очереди.

Переключение на `transient` — одна строка и пересборка образа; затем такая же пачка:

```bash
sed -i 's/= GatewayFailureMode.DECLINED$/= GatewayFailureMode.TRANSIENT/' src/payments/domain/constants.py
docker compose --profile demo up --build -d --wait
for i in $(seq 1 20); do
  api -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
    -H "Idempotency-Key: transient-$(date +%s)-$i" \
    -d '{"amount": "10.00", "currency": "RUB", "webhook_url": "http://webhook-mock:8080/hooks/payments"}'
  echo
done
sleep 180
docker compose exec consumer python -m payments.tools.diag
```

```text
diag summary at 2026-12-13T15:39:45.965180Z

payments            total 46
  status            pending 0 · succeeded 43 · failed 3
  failure_code      declined 2 · processing_exhausted 1
  webhook           not_ready 0 · scheduled 0 · retry 0 · delivered 45 · dead_letter 1
outbox              rows 98
  by kind           payment.process 48 · webhook.send 48 · payment.dead 1 · webhook.dead 1
  retries           payment.process 2 · webhook.send 2
  backlog           unpublished 0 · due 0 · backing off 0 · leased 0 · lag 0 s
  stuck > 10 min    0
  unpublishable     0
  older than 30 d   0
orphaned payments   0 · no open task of payment.process 0 · webhook.send 0
delivery (60 min)  count 45 · p50 72787 ms · p95 75667 ms
connections         visible 5 · listening 1
broker              payments.new 0 msg / 1 consumers · payments.dlq 3 msg / 0 consumers

checks
  ok    stuck_rows                    0  <= 0
  ok    unpublishable_rows            0  <= 0
  ok    publish_lag_seconds           0  <= 60
  ok    orphaned_payments             0  <= 0
  FAIL  dlq_depth                     3  <= 0
  ok    consumers                     1  >= 1
```

В этой пачке отрицательный исход выпал одному платежу: он прошёл три попытки (`retries
payment.process 2`), получил `failed / processing_exhausted`, клиент получил `payment.failed`, а
в DLQ лёг `payment.dead` (`declined 2` — отказы из пачки в режиме по умолчанию; содержимое DLQ —
в [просмотре DLQ](#отложенные-повторы-dlq-и-диагностика) ниже). Его цепочка по ID сообщения из
DLQ:

```bash
docker compose exec consumer \
  python -m payments.tools.diag --payment 01a2700d-cb83-7284-ae85-67d4b1f1d2ae
```

```text
payment 01a2700c-9301-703d-ae9c-47be354d3215 at 2026-12-13T15:39:58.270279Z
  status            failed (processing_exhausted) · process attempts 3
  created           2026-12-13T15:36:41.988313Z · updated 2026-12-13T15:38:02.085866Z
  processed         2026-12-13T15:38:01.985636Z · event 01a2700d-cb83-7284-ae85-67d3ac3e2324
  webhook           delivered · attempts 1 · next - · delivered 2026-12-13T15:38:02.085866Z

outbox chain (5 rows)
  01a2700c-9301-703d-ae9c-47bf873d2ff8  payment.process #1  handled
      request 01a2700c-92fa-7532-ae53-80a9a929aa0d · available 2026-12-13T15:36:41.988313Z · publish attempts 1 · published 2026-12-13T15:36:42.013758Z · handled 2026-12-13T15:37:33.681188Z
  01a2700d-5cf5-7325-ab4c-99fba7006262  payment.process #2  handled
      request 01a2700c-92fa-7532-ae53-80a9a929aa0d · available 2026-12-13T15:37:35.681188Z · publish attempts 1 · published 2026-12-13T15:37:35.950445Z · handled 2026-12-13T15:37:54.870243Z
  01a2700d-afba-74c4-8cec-16b85262aff0  payment.process #3  handled
      request 01a2700c-92fa-7532-ae53-80a9a929aa0d · available 2026-12-13T15:37:58.870243Z · publish attempts 1 · published 2026-12-13T15:37:59.082260Z · handled 2026-12-13T15:38:01.985636Z
  01a2700d-cb83-7284-ae85-67d4b1f1d2ae  payment.dead #3  dead_lettered
      request 01a2700c-92fa-7532-ae53-80a9a929aa0d · available 2026-12-13T15:38:01.985636Z · publish attempts 1 · published 2026-12-13T15:38:02.022942Z · reason processing_exhausted · source 01a2700d-afba-74c4-8cec-16b85262aff0
  01a2700d-cb83-7284-ae85-67d5f87f13ca  webhook.send #1  handled
      request 01a2700c-92fa-7532-ae53-80a9a929aa0d · available 2026-12-13T15:38:01.985636Z · publish attempts 1 · published 2026-12-13T15:38:02.045657Z · handled 2026-12-13T15:38:02.085866Z
```

Возврат к режиму по умолчанию; платежи, уже записанные в БД, не меняются:

```bash
git checkout src/payments/domain/constants.py
docker compose --profile demo up --build -d --wait
```

### Отложенные повторы, DLQ и диагностика

**Delayed retry.** Неудачная попытка стадии (временная ошибка шлюза или недоставка webhook)
фиксируется в БД вместе с новым заданием Outbox: попытка №2 — не раньше чем через 2 с, №3 — через
4 с (`available_at`). Обработчик не спит и сразу берёт следующее сообщение; Publisher публикует
задание, когда срок наступил (LISTEN/NOTIFY и опрос раз в 250 мс). Расписание в БД, поэтому
переживает перезапуск. Это нижняя граница: обработчик один и последовательный, и повтор ждёт в
общей очереди за новыми платежами. После третьей неудачи в той же транзакции создаётся
dead-задание, и Publisher публикует его в `payments.dlq`. Брокерного DLX и автоматического
возврата из DLQ нет.

**Недоставка webhook.** CLI mock (`docker compose exec webhook-mock python -m webhook_mock.cli
--help`) задаёт следующие ответы приёмника; здесь три раза 500. Статус платежа при этом не
меняется, меняется только доставка: `scheduled` → `retry` (`next_attempt_at` через 2 с, затем
4 с) → `dead_letter`:

```bash
docker compose exec webhook-mock python -m webhook_mock.cli next --status 500 --times 3
UNDELIVERED_ID="$(api -X POST "$API/api/v1/payments" -H 'Content-Type: application/json' \
  -H "Idempotency-Key: undelivered-$(date +%s)" \
  -d '{"amount": "250.00", "currency": "EUR", "webhook_url": "http://webhook-mock:8080/hooks/payments"}' \
  | sed -n 's/.*"payment_id":"\([^"]*\)".*/\1/p')"
for i in $(seq 1 8); do
  sleep 2
  api "$API/api/v1/payments/$UNDELIVERED_ID" | grep -o '"status":"[a-z]*","failure_code[^,]*\|"webhook":{[^}]*}'
done
```

```text
{"delay_seconds": 0.0, "mode": "respond", "queued": 3, "status": 500}
"status":"pending","failure_code":null
"webhook":{"event_id":null,"status":"not_ready","attempts":0,"next_attempt_at":null,"delivered_at":null}
"status":"succeeded","failure_code":null
"webhook":{"event_id":"01a27000-0d53-7510-8179-c915a85b7b95","status":"retry","attempts":1,"next_attempt_at":"2026-12-13T15:23:03.544804Z","delivered_at":null}
"status":"succeeded","failure_code":null
"webhook":{"event_id":"01a27000-0d53-7510-8179-c915a85b7b95","status":"retry","attempts":2,"next_attempt_at":"2026-12-13T15:23:07.786978Z","delivered_at":null}
"status":"succeeded","failure_code":null
"webhook":{"event_id":"01a27000-0d53-7510-8179-c915a85b7b95","status":"retry","attempts":2,"next_attempt_at":"2026-12-13T15:23:07.786978Z","delivered_at":null}
"status":"succeeded","failure_code":null
"webhook":{"event_id":"01a27000-0d53-7510-8179-c915a85b7b95","status":"dead_letter","attempts":3,"next_attempt_at":null,"delivered_at":null}
"status":"succeeded","failure_code":null
"webhook":{"event_id":"01a27000-0d53-7510-8179-c915a85b7b95","status":"dead_letter","attempts":3,"next_attempt_at":null,"delivered_at":null}
"status":"succeeded","failure_code":null
"webhook":{"event_id":"01a27000-0d53-7510-8179-c915a85b7b95","status":"dead_letter","attempts":3,"next_attempt_at":null,"delivered_at":null}
"status":"succeeded","failure_code":null
"webhook":{"event_id":"01a27000-0d53-7510-8179-c915a85b7b95","status":"dead_letter","attempts":3,"next_attempt_at":null,"delivered_at":null}
```

**Карантин.** Сообщение, которое не является корректным заданием (не JSON, чужая версия, нет
такой строки Outbox, несогласованное состояние), не обрабатывается и не теряется: в DLQ
публикуется `invalid.message` с SHA-256 исходных байтов (сами байты не копируются), и только
после confirm исходное сообщение получает ACK. Подложить мусор в рабочую очередь от имени учётки
worker:

```bash
docker compose exec -T consumer python - <<'PY'
import asyncio
import aio_pika
from payments.adapters.rabbit import EXCHANGE_COMMANDS, ROUTING_KEY_WORK, connect
from payments.settings import WorkerSettings

async def publish_garbage() -> None:
    settings = WorkerSettings()
    async with await connect(settings, settings.load_amqp_password(), name="quarantine-demo") as conn:
        channel = await conn.channel(publisher_confirms=True, on_return_raises=True)
        exchange = await channel.get_exchange(EXCHANGE_COMMANDS, ensure=False)
        await exchange.publish(aio_pika.Message(b"not a json envelope"), ROUTING_KEY_WORK, mandatory=True)

asyncio.run(publish_garbage())
PY
sleep 2
docker compose logs --since 1m consumer | grep quarantin
printf 'not a json envelope' | sha256sum
```

```text
consumer-1  | {"ts":"2026-12-13T15:23:24.650312Z","level":"ERROR","service":"worker","logger":"payments.application.process_task","action":"task.quarantined","reason":"invalid_envelope"}
consumer-1  | {"ts":"2026-12-13T15:23:24.657213Z","level":"INFO","service":"worker","logger":"payments.worker.subscriber","action":"subscriber.quarantine_published","message_id":"sha256:4c05168132a0f811fa4bc195976e5629fc920b6f5da8aaf032b1a0aedd6a2a11","reason":"invalid_envelope"}
4c05168132a0f811fa4bc195976e5629fc920b6f5da8aaf032b1a0aedd6a2a11  -
```

Ядовитое сообщение, на котором код падает пять раз подряд, уходит в карантин с причиной
`handler_error`, а его строка Outbox видна в `diag` как застрявшая.

**Просмотр DLQ.** Сообщения читаются без ACK от имени учётки worker и возвращаются в очередь при
закрытии канала. В DLQ нет URL, тел запросов и ответов, только ID и коды причин:

```bash
docker compose exec -T consumer python - <<'PY'
import asyncio
from payments.adapters.rabbit import QUEUE_DLQ, connect
from payments.settings import WorkerSettings

async def peek() -> None:
    settings = WorkerSettings()
    async with await connect(settings, settings.load_amqp_password(), name="dlq-peek") as conn:
        queue = await (await conn.channel()).declare_queue(QUEUE_DLQ, passive=True)
        # Без ACK: при закрытии канала сообщения возвращаются в очередь.
        while (msg := await queue.get(no_ack=False, fail=False)) is not None:
            print(msg.type, msg.message_id, msg.correlation_id, msg.body.decode())

asyncio.run(peek())
PY
```

```text
webhook.dead 01a27000-2780-74c3-9abc-fe2eca0801bf 01a26fff-fe3c-772c-91cf-7464d0b478e1 {"attempt":3,"event_id":"01a27000-0d53-7510-8179-c915a85b7b95","kind":"webhook.dead","message_id":"01a27000-2780-74c3-9abc-fe2eca0801bf","payment_id":"01a26fff-fe3c-772c-91cf-7464d0b478e1","reason":"http_5xx","source_message_id":"01a27000-16ee-72dc-b40a-abab3044b3fc","version":1}
invalid.message sha256:4c05168132a0f811fa4bc195976e5629fc920b6f5da8aaf032b1a0aedd6a2a11 None {"body_sha256":"4c05168132a0f811fa4bc195976e5629fc920b6f5da8aaf032b1a0aedd6a2a11","reason":"invalid_envelope","version":1}
payment.dead 01a2700d-cb83-7284-ae85-67d4b1f1d2ae 01a2700c-9301-703d-ae9c-47be354d3215 {"attempt":3,"kind":"payment.dead","message_id":"01a2700d-cb83-7284-ae85-67d4b1f1d2ae","payment_id":"01a2700c-9301-703d-ae9c-47be354d3215","reason":"processing_exhausted","source_message_id":"01a2700d-afba-74c4-8cec-16b85262aff0","version":1}
```

Колонки: тип, `message_id`, `payment_id` (у карантина его нет), тело. `payment.dead` и
`webhook.dead` — исчерпанные три попытки (`source_message_id` — последнее задание, `reason` — код
последней ошибки); `invalid.message` — карантин.

**Диагностика** — `payments.tools.diag` внутри контейнера consumer под read-only ролью
`payments_diag` (раздел [Диагностика](#диагностика)), только чтение: сводка по
статусам, повторам, отставанию публикации, застрявшим строкам, глубине очередей и проверки с
кодом выхода (0 — всё в норме, 1 — проверка не прошла, 3 — источник недоступен; здесь не
проходит `dlq_depth`). `--json` и `--log` — та же сводка машиночитаемо. `--payment` принимает
`payment_id`, `message_id` (он же ID сообщения в DLQ), `event_id` или `request_id` и показывает
цепочку заданий:

```bash
docker compose exec consumer python -m payments.tools.diag
docker compose exec consumer python -m payments.tools.diag --payment "$UNDELIVERED_ID"
```

```text
diag summary at 2026-12-13T15:23:52.101275Z

payments            total 4
  status            pending 0 · succeeded 4 · failed 0
  failure_code      declined 0 · processing_exhausted 0
  webhook           not_ready 0 · scheduled 0 · retry 0 · delivered 3 · dead_letter 1
outbox              rows 11
  by kind           payment.process 4 · webhook.send 6 · payment.dead 0 · webhook.dead 1
  retries           payment.process 0 · webhook.send 2
  backlog           unpublished 0 · due 0 · backing off 0 · leased 0 · lag 0 s
  stuck > 10 min    0
  unpublishable     0
  older than 30 d   0
orphaned payments   0 · no open task of payment.process 0 · webhook.send 0
delivery (60 min)  count 3 · p50 5200 ms · p95 12361 ms
connections         visible 4 · listening 1
broker              payments.new 0 msg / 1 consumers · payments.dlq 2 msg / 0 consumers

checks
  ok    stuck_rows                    0  <= 0
  ok    unpublishable_rows            0  <= 0
  ok    publish_lag_seconds           0  <= 60
  ok    orphaned_payments             0  <= 0
  FAIL  dlq_depth                     2  <= 0
  ok    consumers                     1  >= 1

payment 01a26fff-fe3c-772c-91cf-7464d0b478e1 at 2026-12-13T15:24:06.770755Z
  status            succeeded · process attempts 1
  created           2026-12-13T15:22:57.478064Z · updated 2026-12-13T15:23:08.027004Z
  processed         2026-12-13T15:23:01.317977Z · event 01a27000-0d53-7510-8179-c915a85b7b95
  webhook           dead_letter · attempts 3 · next - · delivered - · last error http_5xx

outbox chain (5 rows)
  01a26fff-fe3c-772c-91cf-746589a6ce86  payment.process #1  handled
      request 01a26fff-fe32-7468-9bc4-5edf750afdd8 · available 2026-12-13T15:22:57.478064Z · publish attempts 1 · published 2026-12-13T15:22:57.548554Z · handled 2026-12-13T15:23:01.317977Z
  01a27000-0d53-7510-8179-c9167f36d9b1  webhook.send #1  handled
      request 01a26fff-fe32-7468-9bc4-5edf750afdd8 · available 2026-12-13T15:23:01.317977Z · publish attempts 1 · published 2026-12-13T15:23:01.450016Z · handled 2026-12-13T15:23:01.544804Z
  01a27000-0e32-708f-91b5-575ca7f005df  webhook.send #2  handled
      request 01a26fff-fe32-7468-9bc4-5edf750afdd8 · available 2026-12-13T15:23:03.544804Z · publish attempts 1 · published 2026-12-13T15:23:03.738533Z · handled 2026-12-13T15:23:03.786978Z
  01a27000-16ee-72dc-b40a-abab3044b3fc  webhook.send #3  handled
      request 01a26fff-fe32-7468-9bc4-5edf750afdd8 · available 2026-12-13T15:23:07.786978Z · publish attempts 1 · published 2026-12-13T15:23:07.977221Z · handled 2026-12-13T15:23:08.027004Z
  01a27000-2780-74c3-9abc-fe2eca0801bf  webhook.dead #3  dead_lettered
      request 01a26fff-fe32-7468-9bc4-5edf750afdd8 · available 2026-12-13T15:23:08.027004Z · publish attempts 1 · published 2026-12-13T15:23:08.111975Z · reason http_5xx · source 01a27000-16ee-72dc-b40a-abab3044b3fc
```

**Перезапуск.** Платежи, задания и DLQ живут в томах: после `down` и `up` тот же платёж читается
без изменений, а незавершённые задания доделываются (Publisher заново публикует строки без
`published_at`, истёкшие аренды освобождаются сами):

```bash
docker compose --profile demo down
docker compose --profile demo up -d --wait
api "$API/api/v1/payments/$PAYMENT_ID"
```

```text
{"payment_id":"01a26fff-c030-7633-ade8-a2f70d09a1cb","amount":"1500.00","currency":"RUB","description":"Заказ 1042","metadata":{"order_id":"1042"},"webhook_url":"http://webhook-mock:8080/hooks/payments","status":"succeeded","failure_code":null,"created_at":"2026-12-13T15:22:41.590766Z","processed_at":"2026-12-13T15:22:43.863795Z","webhook":{"event_id":"01a26fff-c920-7747-84ee-21539f17abe7","status":"delivered","attempts":1,"next_attempt_at":null,"delivered_at":"2026-12-13T15:22:44.077345Z"}}
```

### Проверки и отчёты

Полный набор из §8.3 спецификации выполняется в отдельном проекте Compose (`QA_PROJECT`), не
трогая демо-стенд. Каталог прогона `artifacts/` монтируется в контейнер `qa`, который работает
от uid 10001, и должен быть пуст перед `qa check`. Его готовит `bootstrap-test` вместе с
`.secrets-test/`: каталог, который создал Docker или пустой каталог хоста, переходит uid 10001
с режимом 0755 (хост читает отчёты); каталог uid 10001 остаётся как есть; непустой чужой
каталог отклоняется. Внутри контейнера видна уже цель символической ссылки, поэтому то, что
`artifacts` и `.secrets-test` — не ссылки, проверяется на хосте, до запуска (bootstrap-test
вдобавок сверяет имя источника каждого монтирования по `/proc/self/mountinfo`). Проверка —
отдельный `if`, а не начало цепочки `&&`: упавший `test` в середине `&&` не останавливает
`bash -e` и не вызывает ERR trap, и в режиме keep-going bootstrap-test пропускался бы молча.

<!-- clean-clone: keep-going -->
```bash
export QA_PROJECT="${QA_PROJECT:-payments-qa}"
if test ! -L artifacts && test ! -L .secrets-test; then
    docker compose -f compose.bootstrap.yaml run --build --rm bootstrap-test
else
    echo 'artifacts or .secrets-test is a symbolic link: bootstrap-test not run' >&2; false
fi
docker compose -p "$QA_PROJECT" -f compose.test.yaml config --quiet
docker compose -p "$QA_PROJECT" -f compose.test.yaml build
docker compose -p "$QA_PROJECT" -f compose.test.yaml run --rm --no-deps qa check
docker compose -p "$QA_PROJECT" -f compose.test.yaml run --rm --no-deps qa unit
docker compose -p "$QA_PROJECT" -f compose.test.yaml up -d --wait postgres rabbitmq webhook-mock
docker compose -p "$QA_PROJECT" -f compose.test.yaml run --rm --no-deps migrate
docker compose -p "$QA_PROJECT" -f compose.test.yaml run --rm --no-deps qa test
docker compose -p "$QA_PROJECT" -f compose.test.yaml up -d --wait api consumer
docker compose -p "$QA_PROJECT" -f compose.test.yaml run --rm --no-deps qa e2e
docker compose -p "$QA_PROJECT" -f compose.test.yaml run --rm --no-deps qa mutation
docker compose -p "$QA_PROJECT" -f compose.test.yaml run --rm --no-deps qa coverage-gate
docker compose -p "$QA_PROJECT" -f compose.test.yaml down -v --remove-orphans
```

Что делает каждая команда `qa` — §8.3 спецификации и `src/payments/tools/qa.py`. Ненулевой код
одной команды не мешает следующим: отчёты собираются по всему прогону.

<!-- qa-result: обновить по итогам финального прогона на main -->
Последний прогон этой последовательности (13.12.2026, main `caa6076` с файлами этой ветки):
коды выхода — из лога команд, итоги — из `artifacts/logs/` и `artifacts/coverage-gate.json`.

| Команда | Код | Итог |
|---|---|---|
| `qa check` | 0 | ruff, format, mypy, `uv lock --check`, контракты, маркеры — passed |
| `qa unit` | 1 | 3462 passed, 14 failed, 8 errors: тесты, запускающие дочерний Python, не находят пакет внутри контейнера `qa` |
| `qa test` | 1 | 248 errors: интеграционные фикстуры вызывают `docker`, которого в контейнере `qa` нет |
| `qa e2e` | 0 | 0 тестов: набора E2E в main пока нет |
| `qa mutation` | 1 | mutmut ещё не настроен (`[tool.mutmut]`) |
| `qa coverage-gate` | 1 | Покрытие критического набора: `coverage gate P0: PASSED`; `cases.json` P0 — 23 pass, 31 fail, 4 missing (fail и missing — следствие двух строк выше) |

Отчёты текущего прогона (каталог в `.gitignore`; ссылки работают после прогона):

| Файл | Что внутри |
|---|---|
| [`artifacts/qa-summary.json`](artifacts/qa-summary.json), [`artifacts/qa-run.json`](artifacts/qa-run.json) | Каждая команда и шаг со статусом; ID прогона, коммит, хеш входных данных |
| [`artifacts/logs/`](artifacts/logs/) | Полный вывод каждого шага (`<команда>.<шаг>.log`): ruff, mypy, pytest |
| [`artifacts/junit/`](artifacts/junit/) | JUnit XML по наборам: `unit.xml`, `test.xml`, `e2e.xml` |
| [`artifacts/cases.json`](artifacts/cases.json) | ID матрицы → тир, тесты, результат |
| [`artifacts/coverage-gate.json`](artifacts/coverage-gate.json) | Пороги покрытия и вердикт |
| [`artifacts/coverage.json`](artifacts/coverage.json), [`artifacts/coverage.xml`](artifacts/coverage.xml), [`artifacts/coverage-html/index.html`](artifacts/coverage-html/index.html) | Покрытие строк и ветвей |

Очистить каталог перед новым прогоном (файлы принадлежат uid 10001, поэтому через контейнер):

```bash
docker compose -p "$QA_PROJECT" -f compose.test.yaml run --rm --no-deps --entrypoint find qa /app/artifacts -mindepth 1 -delete
```

`qa test` работает только с сервисами стенда (`PAYMENTS_IT_SERVICES=external`) и Docker не
вызывает; тесты с маркером `docker_host` (остановка брокера, memory alarm, лог сервера
PostgreSQL, кластеры из init-скриптов) он исключает из выборки. Они — отдельный шаг на хосте
(§8.4), см. [Разработка](#разработка).

Локальный `pytest` без Docker (раздел [Разработка](#разработка)) тоже пишет в `artifacts/`
(`cases/`, `hypothesis/`); после `bootstrap-test` каталог принадлежит uid 10001, поэтому
локальному `pytest` задайте свой `ARTIFACTS_DIR`.

Ещё две проверки на живых контейнерах, обе в собственных проектах с удалением томов и образов:

- `tools/stack_check.sh` — роли и права PostgreSQL, учётки RabbitMQ, порты, сети, hardening;
- `tools/clean_clone_check.sh [ИСТОЧНИК [REF]]` — клонирует репозиторий во временный каталог,
  выполняет блоки этого README, помеченные `<!-- clean-clone -->` и
  `<!-- clean-clone: keep-going -->`, в одном bash по порядку (с уникальными `COMPOSE_PROJECT_NAME`,
  `QA_PROJECT`, `IMAGE_TAG` и `API_PORT`), затем проверяет, что платёж из примера завершён и его
  событие с валидной подписью записано mock, что отчёты появились и что ни одно значение из
  `.secrets*/` не попало в `artifacts/` и лог (QA-06, «без секретов»), и всегда убирает за собой
  проекты, тома, образы, секреты и клон. Секреты и отчёты принадлежат uid 10001, поэтому поиск
  идёт в контейнере от этого uid без сети, на клоне, смонтированном только для чтения; значение
  попадает в `grep` через stdin, а не в аргументы (их видно в `/proc/*/cmdline` хоста), и в
  выводе остаются только имена файлов. Значение секрета — весь файл без хвостовых пробельных
  символов, как его читает сервис: пробелы и пустые строки в конце файла не мешают. Файл только
  из пробельных символов считается пустым; непустая строка после первой, в том числе после
  пустой первой строки, делает файл многострочным. Ищутся все файлы под `.secrets*/`, включая
  скрытые и вложенные, символические ссылки не разыменовываются ни там, ни в `artifacts/`.
  Проверка проваливается, а не считается чистой, если: она не запустилась (в КОРНЕ есть `:`,
  и `docker run -v` его не смонтирует; в `Dockerfile` нет `ARG PYTHON_IMAGE`, из которого
  берётся образ для поиска; `docker run` завершился ошибкой); нет `artifacts/` или лога; не
  удалось прочитать каталог секретов, файл секрета, отчёт или лог; файл секрета пуст,
  многострочный или не является обычным файлом; не прочитано ни одного значения.
  `--scan-secrets --container КОРЕНЬ ЛОГ` запускает ту же проверку отдельно; без `--container`
  она идёт с правами пользователя хоста и после bootstrap (каталоги `.secrets*/` — 0755, файлы
  в них — 0600 uid 10001) падает, потому что не может прочитать ни одного файла. `--print-blocks` показывает, что будет
  выполнено. С `--results artifacts` вердикт ещё и записывается как результат сценария QA-06 в
  `artifacts/cases/` текущего прогона; ID прогона берётся из `qa-run.json` этого каталога, а
  если манифеста нет — из `QA_RUN_ID` (иначе `local`). `QA_RUN_ID`, отличный от `run_id`
  манифеста, отклоняется: результат попал бы в чужой прогон. Следующий `qa coverage-gate`
  включает его в `cases.json`.

### Допущения и ограничения

- Учебная эмуляция для одного клиента и одного узла; сервис не сертифицирован для реальных
  денег, шлюз — эмулятор. Данные только синтетические.
- Один последовательный обработчик (`prefetch=1`): при паузе шлюза 2–5 с и доставке до 5 с —
  порядка 0,1–0,5 платежа в секунду. Повторы webhook ждут в общей очереди за новыми платежами:
  в пачке из 20 платежей выше доставка заняла p50 ≈ 70 с. Целевой sanity — 50 платежей burst
  доставлены за ≤ 5 минут на 2 CPU (OPS-12).
- «Три попытки» — три зафиксированных логических результата стадии. Если приёмник принял запрос,
  а consumer упал до записи, физический вызов повторится с тем же `event_id` и номером попытки:
  приёмник обязан дедуплицировать по `event_id`. Exactly-once не обещается.
- Аренда Publisher 30 с: после его падения повторная публикация ждёт до 30 с.
- Повтор POST отдаёт текущий статус, а не исходный `pending` (§3.3).
- 4xx от приёмника тоже повторяется: правило трёх попыток одно для всех ошибок.
- Данные не архивируются (§4.4); `diag` показывает строки Outbox старше 30 дней.
- Корни томов RabbitMQ и PostgreSQL (`/var/lib/rabbitmq`, `/var/lib/postgresql/data`)
  наследуют от образов режим 1777. Принято: в контейнерах работает только uid 10001, sticky-бит
  не даёт удалить или переименовать чужие файлы, а сами данные лежат ниже, в `mnesia` и
  `pgdata`, которыми владеет uid 10001. Производные образы ради режима корня не собираются.
- Отступление от §7.2, §8.1 и этапа 6 из §10 (C30): в демо сеть `egress` по умолчанию закрыта
  (`EGRESS_INTERNAL=true`), и webhook из коробки доставляется только в `webhook-mock`. Compose
  не умеет подключать сеть только в одном профиле, а открытая по умолчанию сеть дала бы выход
  в интернет и стенду без профиля `demo`. Внешний приёмник работает после
  `EGRESS_INTERNAL=false` — см. [Свой приёмник](#свой-приёмник-webhook-и-проверка-подписи).
- Медленный DNS в контейнерах — особенность хоста, а не сервиса: если первый nameserver, который
  Docker передал контейнерам, не отвечает, каждый запрос ждёт 5 с, и доставка на внешний
  приёмник не укладывается в дедлайн вебхука (5 с, вместе с DNS). Для E2E обход — `E2E_DNS`
  (раздел [Разработка](#разработка)); для демо — рабочие серверы в настройке `dns` демона
  Docker.
- API опубликован через `api-proxy` (TCP-форвардер без секретов), а не портом самого API, как в
  тексте §8.1 — см. [Требования к хосту](#требования-к-хосту).
- Кластеризация, ротация ключей без простоя, сверка с реальным провайдером и многоклиентская
  авторизация требуют отдельных решений.

### Тир приёмки

<!-- tier: обновить по итогам финального прогона на main -->
**Достигнутый тир: не подтверждён — строка обновляется по итогам финального прогона `qa` на
main.** На прогоне 13.12.2026 gate P0 по `cases.json` не пройден (23 из 58 pass, причины — в
таблице [Проверки](#проверки-и-отчёты)), пороги покрытия критического набора пройдены. Вручную
проверено: демо, smoke и все примеры этого README. Тиры вложены: P0 — 58 сценариев, P1 — 66, P2 — 17
(`docs/payments-test-plan-v1.2.md`); невыполненные ID следующего тира перечисляются здесь же
вместе с итогом `artifacts/cases.json`.

### Глоссарий: replay, republish, retry

Три разных «повтора», которые легко спутать:

| Термин | Кто повторяет | Что происходит | Где видно |
|---|---|---|---|
| **Replay** | Клиент: тот же POST с тем же `Idempotency-Key` и телом | Новая запись не создаётся; 202 с тем же `payment_id`, `created_at`, текущим `status` и `Idempotency-Replayed: true`. Другое тело с тем же ключом — 409 | Заголовок ответа |
| **Republish** | Publisher: повторная публикация того же задания Outbox с тем же `message_id` | Нет confirm, `basic.return`, тайм-аут, брокер недоступен — задание публикуется снова с паузой до 60 с, без лимита. Попытки стадии не расходуются; дубль сообщения consumer подтверждает без эффекта | `publish_attempts` в `diag --payment` |
| **Retry** | Обработчик: новая попытка стадии после зафиксированной ошибки | Новая строка Outbox с номером попытки +1 и задержкой 2 с, затем 4 с; после третьей — dead-задание в DLQ | `webhook.attempts`, `next_attempt_at` в GET; `retries` в `diag` |

Остальные термины:

| Термин | Значение | Не путать с |
|---|---|---|
| Платёж | Строка `payments`, внешний `payment_id` | Событие |
| Задание | Строка `outbox`: одно логическое действие одной стадии, `message_id = outbox.id` | Сообщение AMQP (физическая доставка задания, может повторяться) |
| Стадия | `payment.process` (эмуляция) или `webhook.send` (доставка) | Попытка |
| Попытка стадии (`attempt`, 1…3) | Зафиксированный логический результат стадии | Попытка публикации (`publish_attempts`) и физический HTTP-вызов |
| Событие (`event_id`) | Один конечный исход платежа, уведомляемый клиенту; одинаков для всех попыток доставки | `message_id` |
| Карантин | `invalid.message` в DLQ для сообщения без корректной бизнес-стадии | Dead-задание (`payment.dead`, `webhook.dead`) после трёх попыток |

### Что можно повторить по этому README

Пункт готовности из §10 спецификации:

| Сценарий | Где |
|---|---|
| Успешный платёж | [Запуск](#запуск-и-остановка) (smoke), [POST и GET](#запросы-post-и-get) |
| Отказ (`declined`, `processing_exhausted`) | [GATEWAY_FAILURE_MODE](#режим-gateway_failure_mode-и-dlq) |
| Недоставка webhook | [Повторы и DLQ](#отложенные-повторы-dlq-и-диагностика), mock `next --status 500 --times 3` |
| Просмотр DLQ | [Просмотр DLQ](#отложенные-повторы-dlq-и-диагностика), `diag` |
| Карантин | [Карантин](#отложенные-повторы-dlq-и-диагностика) |
| Перезапуск с сохранением данных | [Перезапуск](#отложенные-повторы-dlq-и-диагностика), [Остановка](#запуск-и-остановка) |
| Доставка на внешний приёмник и проверка подписи | [Свой приёмник](#свой-приёмник-webhook-и-проверка-подписи) |

## Разработка

- `uv run pytest tests` — быстрый набор без Docker (unit, property, contract).
- `uv run pytest tests -m integration` — интеграционные тесты. Где взять PostgreSQL и
  RabbitMQ, задаёт `PAYMENTS_IT_SERVICES`, без запасного варианта при ошибке:
  - `docker` (по умолчанию, хост) — временные контейнеры тех же образов, что в
    `compose.test.yaml` (случайные имена, порты на 127.0.0.1 и пароли), удаляются в конце;
  - `external` (контейнер `qa`, переменные задаёт `compose.test.yaml`) — сервисы `postgres` и
    `rabbitmq` тестового стенда по именам `PAYMENTS_IT_PG_HOST` и `PAYMENTS_IT_AMQP_HOST`,
    пароли из `/run/secrets/db_test_password` и `/run/secrets/amqp_test_password`.

  В обоих режимах тесты работают только от тестовых учёток `payments_test`, без суперпользователя:
  каждый прогон создаёт свою БД и свои роли (члены группы `payments_it`), применяет миграции от
  своей роли-владельца и всё удаляет; каждому тесту — свой vhost RabbitMQ через management API.
- `uv run pytest tests -m docker_host` — отдельный шаг на хосте (§8.4), только в режиме
  `docker`: тесты, которые управляют контейнером или смотрят в него, — остановка приложения
  брокера и memory alarm (OB-02, тайм-аут публикации, готовность подписки; их варианты через
  TCP-релей идут и в `qa test`), лог сервера PostgreSQL, роль `payments_diag` и `pg_hba.conf`
  на кластерах, поднятых из `tools/init-db.sh`. `qa test` их исключает из выборки.
- `uv run pytest -m e2e tests/e2e` — E2E-набор (OPS-01, 03, 04, 05, 06, 08, 10, 12 и SEC-10).
  Запускается с хоста, где есть Docker, — «со стороны CI» (§8.4): набор сам поднимает проект
  `e2e-<random>` из `compose.test.yaml` с образами под тегом `IMAGE_TAG=<проект>` (имя
  печатается первым, задать своё — `E2E_PROJECT`), останавливает и убивает сервисы и в конце
  удаляет всё через `down -v`, в том числе по Ctrl-C и SIGTERM. Производные проекты
  `<проект>-demo`, `-tmp`, `-egress` и `-broken` (локальный стек с одноразовыми секретами,
  временный стенд, локальный стек с `EGRESS_INTERNAL=false`, стенд со сломанной миграцией из
  временного каталога) удаляются так же. Нужен Docker Engine на Linux: порты тестового стенда
  не публикуются, и набор обращается к адресам контейнеров во внутренних сетях проекта, а
  Docker Desktop их с хоста не маршрутизирует. SEC-10 по умолчанию работает без интернета:
  имена из hosts-файла consumer, ведущие на loopback и частный адрес, отклоняются. Часть с
  интернетом (маркер `e2e_internet`) включается явно: `E2E_INTERNET=1`; без этой переменной
  она исключается из выборки, а не пропускается. Тогда consumer резолвит `example.com` и
  `localtest.me` настоящим DNS и отправляет вебхук фиктивного платежа на `example.com`; без
  сети тест падает с объяснением. Дедлайн вебхука (5 с) включает DNS-запрос: если первый
  nameserver в `/etc/resolv.conf` контейнеров не отвечает и каждый запрос ждёт 5 с, тест
  сообщает об этом, а рабочие серверы для consumer этого стенда можно задать в `E2E_DNS`
  (IP через запятую). Сводка (длительность холодного старта, p50/p95
  нагрузочного sanity) — `$ARTIFACTS_DIR/e2e-summary.json`, по умолчанию
  `artifacts/e2e-summary.json`. В контейнере `qa` (`qa e2e`, переменная
  `E2E_API_URL` из `compose.test.yaml`) выполняются только проверка готовности стенда и
  нагрузочный sanity (OPS-12) против уже запущенного стенда; сценарии, которые управляют
  Docker, там исключаются из выборки.
- `payments-api` (или `python -m payments.api`) — запуск API: uvicorn с `log_config=None`,
  поэтому в stdout только JSON-логи. Адрес задают `API_HOST`/`API_PORT` (по умолчанию
  `127.0.0.1:8000`; в контейнере нужен `API_HOST=0.0.0.0`), остальное — переменные `DB_*`,
  `APP_ENV` и секреты в `SECRETS_DIR`. Ошибка конфигурации — одна JSON-строка
  `api.config_error` и код выхода 1.

## Технические решения (этап 0)

Проверено на RabbitMQ 4.2.9, FastStream 0.7.9, aio-pika 10.2.4, aiormq 7.2.6; подтверждено интеграционными тестами `tests/integration/test_rabbit_*.py`.

| # | Вопрос | Решение |
|---|---|---|
| 0.1 | FastStream + ручной ACK | Одна подписка FastStream: `AckPolicy.MANUAL`, сырое `RabbitMessage`, `prefetch=1`, `no_reply=True`, очередь проверяется пассивно (`payments.adapters.rabbit.subscribe_work_queue`). Невалидное тело доходит до обработчика без авто-ACK/nack. Исключение в обработчике не подтверждает и не возвращает сообщение: оно остаётся unacked и держит prefetch до закрытия канала, после чего возвращается в очередь с `redelivered=true`. `nack(requeue=False)` удаляет сообщение без DLX. Повторный `ack()` игнорируется aio-pika. После разрыва соединения подписка восстанавливается сама |
| 0.2 | aio-pika `basic.return` | Публикация через aio-pika напрямую, отдельное соединение, канал с `publisher_confirms=True` и `on_return_raises=True`, `mandatory=True` (`ConfirmedPublisher`). Немаршрутизируемая публикация поднимает `PublishError` (подкласс `DeliveryError`), хотя брокер присылает `basic.ack`; канал остаётся открытым. Без `on_return_raises` — и через FastStream с каналом по умолчанию — return приходит значением, а не ошибкой, поэтому FastStream для публикации не используется. Nack брокера — `DeliveryError`. Тайм-аут confirm — неизвестный исход: сообщение может попасть в очередь позже. aiormq сопоставляет return с публикацией по `message_id`, поэтому публикации в одном канале идут последовательно. Публикация в отсутствующий exchange закрывает канал (404), robust-канал открывается заново сам |
| 0.5 | Compose `up --wait` + one-shot | `migrate` с `restart: "no"`, `api` и `consumer` зависят от него через `service_completed_successfully`. `up -d --wait` ждёт кода 0 миграции и здоровья остальных; при ненулевом коде команда падает, зависимые сервисы не стартуют. `up --wait migrate` (сам one-shot без healthcheck) не ждёт выхода и возвращает 0 даже при упавшей миграции, поэтому отдельно миграции запускаются только через `run --rm --no-deps migrate`. Повторный `up` перезапускает завершившийся `migrate` (`upgrade head` идемпотентен). Минимум: Docker Engine ≥ 25, Compose ≥ 2.24; проверено на Engine 29.1.3, Compose 5.8.1 |

Интеграционные тесты по умолчанию не выбираются. На хосте они берут одноразовый брокер в Docker (случайный порт на 127.0.0.1, контейнер удаляется после прогона); в контейнере `qa` — брокер тестового стенда (`PAYMENTS_IT_SERVICES=external`, см. [Разработка](#разработка)). Тесты, которые останавливают брокер или включают memory alarm, помечены `docker_host` и запускаются отдельным шагом на хосте:

```bash
.venv/bin/pytest -m integration tests/integration
.venv/bin/pytest -m docker_host tests/integration
```

## Требования к хосту

Docker Engine ≥ 25 и Docker Compose ≥ 2.24 (проверено на Engine 29.1 и Compose 5.8). Python,
PostgreSQL и RabbitMQ на хосте не нужны.

```bash
if test ! -L .secrets; then
    docker compose -f compose.bootstrap.yaml run --build --rm bootstrap   # секреты в .secrets/
else
    echo '.secrets is a symbolic link: bootstrap not run' >&2; false
fi
docker compose --profile demo up --build -d --wait
docker compose --profile demo run --rm --no-deps smoke
docker compose --profile demo down                                    # тома сохраняются
```

`up --wait` дожидается одноразового `migrate` (код 0) и здоровья остальных сервисов; если
миграция упала, команда завершается с ошибкой, а `api` и `consumer` не стартуют. Саму миграцию
отдельно запускать через `run --rm --no-deps migrate`, а не `up --wait migrate`: у сервиса без
healthcheck `--wait` считает работающий контейнер готовым и не ждёт его кода выхода.

Сети. `data`, `delivery` и `ingress` — internal, маршрута наружу у них нет: API, миграции,
PostgreSQL, RabbitMQ, мок и smoke в интернет не ходят. Опубликовать порт из internal-сети Docker
не умеет, поэтому API на хост выводит `api-proxy` — TCP-форвардер на nginx без секретов,
единственный контейнер в сети `edge`; порт `${API_PORT:-8000}` слушается только на 127.0.0.1.
Это отступление от текста §8.1, где сам API стоит в `ingress` с опубликованным портом: так у
контейнера API с ключами и паролем БД был бы маршрут наружу, а internal-сеть порт не публикует.
Маршрут наружу остаётся только у форвардера, в котором нет секретов и который не подключён к
`data`.
Выход наружу есть только у `consumer` через сеть `egress`, и по умолчанию она тоже закрыта
(`EGRESS_INTERNAL=true`): доставка вебхуков работает лишь на мок в сети `delivery`. Чтобы демо
доставляло на внешний адрес, в `.env` ставится `EGRESS_INTERNAL=false`; сеть при этом
пересоздаётся, так что сначала `docker compose down`, потом `up`. В `compose.test.yaml` сети
`egress` нет вовсе.

Имя узла RabbitMQ — `rabbit@localhost` (раньше `rabbit@rabbitmq`): epmd и дистрибуция Erlang
слушают только loopback. Каталог узла в томе зависит от имени, поэтому том `rabbitmq-data`,
созданный прежней версией стенда, надо пересоздать: `docker compose down -v` (данные брокера
теряются вместе с томами PostgreSQL; для демо-стенда это допустимо).

Образы собираются с тегом `${IMAGE_TAG:-local}` (`payments-runtime`, `payments-mock`,
`payments-qa`); параллельные стеки на одном демоне задают свой `IMAGE_TAG`, иначе пересобранный
образ одного проекта подменит образ другого.

Файлы секретов принадлежат uid 10001 (от него работают все контейнеры) и имеют режим 0600, так
что пользователь хоста их не читает; удалить каталог — `sudo rm -r .secrets`. Bootstrap
существующие файлы не перезаписывает, повторный запуск безопасен. Каталог, который создал
Docker (root, пустой, 0755), bootstrap отдаёт uid 10001; непустой каталог root, каталог root
с режимом шире 0755 (sticky, доступный на запись группе или всем, setuid/setgid) и каталог
любого другого владельца он не трогает и завершается с ошибкой. Так же он отказывается, если
каталог смонтирован не из `.secrets`, `.secrets-test` или `artifacts` (по последнему компоненту
пути в `/proc/self/mountinfo`; префикс у Docker Desktop и в VM другой): это символическая
ссылка на хосте. Сами эти имена в `.gitignore` и в git не попадают, `tools/stack_check.sh`
проверяет `git ls-files`. Каталог, смонтированный отдельно (например, `.secrets` как tmpfs),
тоже отклоняется: источник такого монтирования в mountinfo — `/`.

Остаточный риск принят (для него нужен доступ на запись к клону): ссылку с тем же именем
(`.secrets -> чужой/.secrets`, так же для `.secrets-test` и `artifacts`) на пустой каталог root
с режимом не шире 0755 проверка источника не отличает от настоящего каталога, и bootstrap его
забирает. Пустой `artifacts` любого владельца, кроме root, забирается без проверки режима — так
задуман `mkdir artifacts`. Поэтому главная защита — проверка `test -L` на хосте перед каждым
bootstrap, как в командах этого README.

Проверка изоляции на живых контейнерах (роли и права PostgreSQL, учётки RabbitMQ, порты,
сети, hardening): `tools/stack_check.sh`. Работает в отдельных проектах и удаляет их тома.

Dev-оверлей `compose.dev.yaml` нарушает правила `compose.yaml` намеренно: публикует PostgreSQL
и management UI RabbitMQ на 127.0.0.1 через неinternal-сеть `dev-host` (у этих двух
контейнеров появляется маршрут наружу), монтирует код read-only поверх образа и снимает
read-only с корневой ФС у api, consumer и qa (migrate остаётся read-only). Для него в
`tools/compose_policy.py` есть отдельный набор правил `dev`: разрешены ровно эти отступления,
всё остальное — как у `local`.
`stack_check.sh` проверяет им собранную модель `compose.yaml` + `compose.dev.yaml`.

## Диагностика

`python -m payments.tools.diag` запускается в контейнере consumer и только читает: сводка по
платежам и outbox, застрявшие строки, глубина DLQ (`--json`, `--log`), либо один платёж с
цепочкой outbox (`--payment <id>`). Застрявшими считаются две группы. `stuck_rows` — строки,
опубликованные больше 10 минут назад и не обработанные (§7.3). `unpublishable_rows` — строки,
которые Publisher отверг как сохранённые (`last_publish_error` = `invalid_task` или
`unroutable_kind`): такую строку он забирает снова примерно раз в минуту, и она каждый раз
падает так же, пока её не исправит оператор или код. По умолчанию CLI ходит в БД под ролью `payments_diag`.
Писать ей не дают права: только `SELECT` на `payments` и `outbox`, ни large objects, ни
CREATE/TEMP; соединений не больше 3 (лимит меняет только администратор). Временных файлов
(сортировки, не уместившиеся в память) — не больше 256 МБ на сессию: `temp_file_limit` —
параметр суперпользователя, и роль не может его ни поменять, ни снять с себя. Read-only
транзакции и таймауты 5 с — лишь значения по умолчанию: сессия может их поменять, а PostgreSQL
позволяет роли переопределить их и для себя (`ALTER ROLE ... SET`). Поэтому
`tools/stack_check.sh` сверяет настройки ролей (`pg_db_role_setting`) с `tools/init-db.sh` и
сообщает о любом расхождении.

Роль задают свои переменные `DIAG_DB_USER` и `DIAG_DB_PASSWORD_SECRET`, а не `DB_USER` воркера;
в `compose.yaml` они выставлены у consumer:

```bash
docker compose exec consumer python -m payments.tools.diag
```

Роль создаёт `tools/init-db.sh` при первом старте PostgreSQL (`DB_DIAG_ROLE=true`), пароль —
секрет `db_diag_password` из bootstrap. Скрипт работает только на пустом томе, поэтому стенд,
поднятый раньше, нужно догнать.

Если роль уже есть, но стенд старше лимита соединений, лимита временных файлов и запрета
large objects (`stack_check.sh` тогда падает на `rolconnlimit`, настройках ролей и проверках
large objects), хватит команд администратора, данные остаются:

```bash
docker compose exec -T postgres sh -c '
  export PGPASSWORD="$(cat /run/secrets/db_admin_password)"
  for db in postgres template1 payments; do
    psql -X -q -v ON_ERROR_STOP=1 -h 127.0.0.1 -U payments_admin -d "$db" -c "
      REVOKE EXECUTE ON FUNCTION lo_creat(integer), lo_create(oid), lo_from_bytea(oid, bytea),
        lo_import(text), lo_import(text, oid), lo_open(oid, integer), lo_put(oid, bigint, bytea),
        lowrite(integer, bytea), lo_truncate(integer, integer), lo_truncate64(integer, bigint),
        lo_unlink(oid) FROM PUBLIC"
  done
  psql -X -q -v ON_ERROR_STOP=1 -h 127.0.0.1 -U payments_admin -d payments \
    -c "ALTER ROLE payments_diag CONNECTION LIMIT 3" \
    -c "ALTER ROLE payments_diag SET temp_file_limit = '"'"'256MB'"'"'"'
```

**Роль сменила себе пароль.** Любая роль PostgreSQL может сменить пароль себе
(`ALTER ROLE payments_diag PASSWORD ...`), и запретить это нельзя. Тогда diag и
`stack_check.sh` падают на аутентификации (`password authentication failed for user
"payments_diag"`). Пароль заново задаёт администратор из секрета `/run/secrets/db_diag_password`:
значение попадает в psql через окружение и `\getenv`, а не через аргументы (их видно в
`/proc/*/cmdline`), и сессия не пишет запрос в лог даже при ошибке, как в `tools/init-db.sh`:

```bash
docker compose exec -T postgres sh -c '
  export PGPASSWORD="$(cat /run/secrets/db_admin_password)"
  export PW_DIAG="$(cat /run/secrets/db_diag_password)"
  exec psql -X -q -v ON_ERROR_STOP=1 -h 127.0.0.1 -U payments_admin -d postgres' <<'SQL'
SET log_statement = 'none';
SET log_min_error_statement = 'panic';
SET log_min_duration_statement = -1;
SET log_min_duration_sample = -1;
SET log_transaction_sample_rate = 0;
\getenv pw_diag PW_DIAG
ALTER ROLE payments_diag PASSWORD :'pw_diag';
SQL
```

Если роли нет совсем, повторный bootstrap создаст недостающий секрет, а сама роль появится
только на новом томе (`docker compose down -v`). **Внимание:** `down -v` удаляет тома, то есть
все платежи, outbox и очереди брокера. До этого diag можно запускать под ролью воркера:

```bash
docker compose exec -e DIAG_DB_USER=payments_worker \
  -e DIAG_DB_PASSWORD_SECRET=db_worker_password consumer python -m payments.tools.diag
```

В тестовом стенде роли нет, там diag запускается так же, под ролью воркера.

`--payment` ищет по `payment_id`, `message_id` и `event_id` по индексам; `request_id` индекса не
имеет, поэтому outbox сканируется только если по остальным ID ничего не нашлось. Показывается
не больше 10 платежей; если совпало больше, вывод об этом сообщает (`truncated` в JSON).

## Мутационное тестирование (`qa mutation`)

`python -m payments.tools.qa mutation` — тест-план §9.4–9.5, кейс QA-05. Шаги:

1. `prepare` — проверяет конфигурацию и копирует проект (код, тесты, конфиги, без кешей) в `artifacts/<прогон>/mutation/project`. mutmut работает только в этой копии, поэтому мутанты и его кеш (`mutants/`) остаются в артефактах прогона и в следующий прогон не переносятся.
2. `named` — `pytest -m mutation` (`tests/mutation/test_named_mutants.py`): пять именованных мутантов на настоящих копиях проекта. `mutation` — отдельный уровень тестов (ровно один уровень у каждого теста, §9.2), по умолчанию не выбирается: прогон занимает десятки секунд.
3. `mutmut-run` — `mutmut run` в копии; Hypothesis с профилем `ci` (детерминированные примеры).
4. `gate` — ещё раз пять именованных мутантов, разбор результатов mutmut и отчёт `artifacts/<прогон>/mutation.json`. Шаг падает, если выжил хотя бы один именованный мутант или score ниже 85%. Итог шага — единственный источник QA-05 (`cases/mutation-gate.json`): ни один тест этот кейс не отмечает. Если gate не дошёл до вердикта (`prepare` или `mutmut-run` упали, `mutation` пропущен через `--skip`), QA-05 в `cases.json` остаётся `missing` и блокирует тир P2, а с тира P1 прогон не считается пройденным (`passed: false` в `qa-summary.json` и `summary.json`), даже если все команды вышли с кодом 0: вердикт требует пройденного mutation gate до последнего `qa coverage-gate`. Если gate упал с ошибкой, даже непредвиденной, он всё равно пишет `mutation.json` с полем `error` и QA-05 как `failed`.

Копии именованных мутантов удаляются после прохода, логи pytest остаются в `mutation/named/<id>.out/`; копия выжившего мутанта сохраняется для разбора. Временные каталоги тестов шага `named` лежат в `mutation/named-tests/`.

**Конфигурация.** mutmut 3 читает настройки только из `[tool.mutmut]` в `pyproject.toml` (или `setup.cfg`), поэтому `mutmut.toml` из плана реализации не заведён. `only_mutate` — список `critical` из `coverage-gate.toml`. Тесты — набор `qa unit` (маркеры `unit or property or contract`) без пяти модулей:

- `tests/unit/test_coverage_processes.py` и `tests/unit/test_mutation_gate.py` проверяют сами инструменты и в копии mutmut пройти не могут: первый ждёт пакет из `src/` проекта, второй — что фрагменты именованных мутантов встречаются в исходниках ровно один раз, а mutmut исходники переписывает;
- `tests/meta/test_hygiene.py` и `tests/meta/test_log_fields.py` читают исходники `src/` как текст и синтаксическое дерево. В копии mutmut критический модуль содержит все свои мутанты сразу, каждый отдельной функцией за трамплином, а выполняется только проверяемый. Такая проверка видит все мутанты одновременно, какой бы ни был активен: ни одного не убивает, а первый же мутант, нарушающий её правило (`log.info(None, ...)` для SEC-08), роняет сбор статистики mutmut (`failed to collect stats`). Проверки журналирования во время выполнения, которые гоняют код сервиса, вынесены в `tests/meta/test_log_guard.py` и в наборе остаются. Unit-тест `test_selected_meta_checks_pass_on_mutmuts_view_of_the_sources` переписывает критические модули генератором mutmut и прогоняет на этой копии часть набора из `tests/meta` (там живут все проверки кодовой базы): проверка, которая там падает, должна попасть в этот список до полного прогона;
- `tests/contract/test_schemathesis.py` генерирует тесты во время прогона, и их нельзя выбрать по node ID, а mutmut запускает тесты мутанта именно так: все мутанты, до которых он доходит, стали бы `suspicious`. Код API, который он задевает, покрыт unit- и contract-тестами.

Проверка гигиены (`tests/meta/test_hygiene.py`) по-прежнему запрещает `--ignore` в любом прогоне. Исключение одно: прогон набора mutmut, помеченный `MUTATION_GATE_SELECTION=1`, может исключить ровно эти модули из `[tool.mutmut]`. Метку ставит `qa mutation` на шаге `mutmut-run` и `mutation_gate` для своих прогонов этого набора (`named --full`); `qa` убирает её из окружения всех остальных шагов. Сам `test_hygiene.py` в набор mutmut не входит (см. выше), так что в прогонах `qa` эта проверка видит только обычные прогоны; исключение оставлено на случай, если модуль вернётся в набор.

`also_copy` перечисляет всё, что читают тесты в корне проекта: compose-файлы, `Dockerfile`, `.dockerignore`, `.gitignore`, `.env.example`, `README.md`, каталоги `docs/`, `contracts/` и другие. Unit-тест проверяет, что каждый файл корня, который упоминают тесты, попадает и в копию gate, и в копию mutmut.

`payments.tools.mutation_gate` не запускается, если:

- в `[tool.mutmut]` есть ключ вне разрешённого списка;
- `only_mutate` расходится с критическим набором;
- выбор тестов отличается от `-m <маркеры qa unit> tests` плюс `--ignore=tests/…py`;
- в `also_copy` не хватает файла из копии;
- в критическом модуле стоит `# pragma: no mutate`.

Функции, которые mutmut 3 не мутирует сам (с декораторами вроде `@property`, методы `Protocol`), перечислены в `not_mutated` отчёта, чтобы код без мутантов был виден.

**Score** — убитые / все мутанты критического набора; `timeout` и `suspicious` в числитель не входят. Выжившие перечислены в `survivors` отчёта `mutation.json`: путь, строка, статус и имя мутанта (`mutmut show <имя>` в `artifacts/<прогон>/mutation/project` покажет diff). CI публикует этот файл.

**Пять именованных мутантов** заданы в `mutation-gate.toml` данными: файл, исходный фрагмент и замена. Фрагмент должен встречаться в файле ровно один раз, иначе gate падает с ошибкой, поэтому рефакторинг не превратит мутанта в пустышку. Мутант убит, если все тесты из его `detected_by` падают на копии с мутантом и проходят на той же копии без него.

Какие тесты обнаруживают каждый мутант, установлено реальным прогоном `python -m payments.tools.mutation_gate named --full`: на каждой копии с мутантом выполняется весь набор тестов mutmut, и в отчёт попадают все упавшие тесты. В `detected_by` вынесены тесты, которые проверяют именно это правило. Прогон сделан до тестов на логи, добавленных вместе с gate; они проверяют логи и в таблицу не входят.

| Мутант | Изменение | Обнаруживают тесты |
|---|---|---|
| `no-request-hash-check` | `application/create_payment.py:83`: удалена проверка `hmac.compare_digest(match.request_hash, digest)`, повтор с другим телом получает существующий платёж | `test_create_payment.py::test_lost_race_with_other_request_is_a_conflict`; `contract/test_api.py::TestIdempotency::test_conflict[change0…change4]` (все пять); ещё 27 тестов `test_smoke.py` |
| `final-status-transition` | `domain/transitions.py:96`: удалён запрет менять конечный статус | `test_transitions.py::test_final_outcome_is_immutable[succeeded/declined/transient_error]`; `property/test_transitions_props.py::test_terminal_outcome_never_changes` и `::test_every_reachable_state_satisfies_invariants` |
| `http-500-is-success` | `adapters/http_transport.py:133`: HTTP 500 считается доставкой | `test_http_transport.py::test_status_classification[500-http_5xx]`; `test_http_transport_local.py::test_error_statuses_are_classified[500-http_5xx]`; `test_send_webhook.py::test_non_2xx_schedules_a_delayed_retry[500-http_5xx]` и ещё 5 тестов `test_send_webhook.py` |
| `fourth-attempt` | `domain/retry.py:21`: `attempt >= MAX_ATTEMPTS` → `attempt > MAX_ATTEMPTS`, у этапа появляется четвёртая попытка | `test_retry.py::test_stage_schedule_is_2_then_4_then_dlq`; `test_transitions.py::test_transient_errors_schedule_2_and_4_seconds_then_dead`, `::test_delivery_retries_then_dead_letter`; `test_process_payment.py::test_three_technical_errors_exhaust_the_stage`; `test_send_webhook.py::test_three_failures_end_in_one_dead_letter`; `property/test_worker_props.py::test_attempts_never_exceed_the_budget`; ещё 8 unit- и property-тестов |
| `basic-return-ignored` | `adapters/rabbit.py:505`: `PublishError` от `basic.return` проглатывается, публикация считается успешной | только `test_rabbit.py::test_every_other_outcome_is_a_failure[outcome0-amqp_returned]` |

`http_transport.py` и `rabbit.py` не входят в критический набор, но эти мутанты по §9.4 обязательны и проверяются так же.

**Последний полный прогон** (`qa mutation`, 2572 мутанта): score 93,58% (2407 убито), 131 выжил, 34 по тайм-ауту (бесконечный цикл или ожидание, которое тест не дождался; по §9.5 в числитель не входят), все пять именованных мутантов убиты. Больше всего выживших в `adapters/urlpolicy.py` (46) и `domain/jsonparse.py` (26). На загруженной машине прогон занял около 50 минут, `mutmut-run` из них около 48.
