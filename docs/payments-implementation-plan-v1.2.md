# План реализации — асинхронный сервис обработки платежей

**Версия 1.2** · 11 декабря 2026 г. · К документам `payments-spec-v1.2.md` (далее «спека», ссылки вида §6.1) и `payments-test-plan-v1.2.md` (ID сценариев вида IDE-06).

## 1. Принципы

1. **Риски вперёд.** Четыре технических неизвестных (§2.1) закрываются spike'ами до написания бизнес-кода: если FastStream не отдаёт `basic.return` или HTTPX не закрепляет IP, это меняет архитектуру адаптеров, а не одну функцию.
2. **Вертикальные срезы.** Каждый этап заканчивается состоянием, которое можно запустить через Compose и показать. Нет этапа «написать все модели», есть «POST создаёт платёж и строку outbox, видно в psql».
3. **P0 — линия отсечения.** Этапы 0–7 дают P0 целиком. P1 и P2 идут после и не блокируют сдачу. Внутри этапа задачи P1 помечены и делаются только если P0 этапа закрыт.
4. **Тест пишется вместе с кодом, а не после.** У каждой задачи указаны ID сценариев, которые она закрывает; задача не закрыта, пока эти тесты не зелёные и не помечены `case("ID")`.
5. **Контракт раньше кода.** `contracts/openapi.yaml` и JSON Schema сообщений пишутся руками на этапе 1 и замораживаются; код подгоняется под контракт, а не наоборот.
6. **Один коммит — одна проверяемая вещь.** CI зелёный на каждом коммите главной ветки, начиная с этапа 1.

## 2. Структура репозитория (целевая)

```text
.
├── compose.yaml  compose.bootstrap.yaml  compose.test.yaml  compose.dev.yaml
├── Dockerfile  .dockerignore  .gitignore  .env.example
├── pyproject.toml  uv.lock  ruff.toml  mypy.ini  coverage.toml  mutmut.toml
├── README.md  docs/  (spec, test-plan, this plan)
├── contracts/
│   ├── openapi.yaml
│   └── messages/  payment.process.json  webhook.send.json  payment.dead.json
│                  webhook.dead.json  invalid.message.json
├── migrations/  alembic.ini  env.py  versions/0001_initial.py
├── src/payments/
│   ├── api/        app.py  auth.py  routes.py  schemas.py  errors.py  jsonparse.py
│   ├── domain/     money.py  canonical.py  transitions.py  retry.py  constants.py  errors.py
│   ├── application/  create_payment.py  get_payment.py  process_task.py  uow.py
│   ├── db/         models.py  session.py  repo.py  outbox.py  listen.py
│   ├── worker/     main.py  subscriber.py  publisher.py  heartbeat.py  shutdown.py
│   ├── adapters/   gateway.py  http_transport.py  signing.py  rabbit.py  urlpolicy.py
│   ├── settings.py  observability.py
│   └── tools/      health.py  diag.py  coverage_gate.py  cases_report.py
├── mock/           webhook_mock/  (FastAPI + SQLite, own Dockerfile target)
├── tools/          bootstrap.py  smoke.py  init-db.sh  rabbitmq-definitions.json
└── tests/
    ├── unit/  property/  contract/  integration/  concurrency/  fault/  e2e/
    ├── conftest.py  barriers.py  fakes.py
    └── vectors/  appendix_b.json
```

## 3. Этап 0 — spike'и и фиксация решений

Цель: снять технические неизвестные. Результат — короткие throwaway-скрипты в `spikes/` (удаляются после) и заполненная таблица решений в README.

| # | Spike | Что проверить | Решение, которое фиксируется |
|---|---|---|---|
| 0.1 | FastStream + manual ACK | `AckPolicy.MANUAL`, сырое `RabbitMessage`, что валидатор не делает авто-nack, что закрытие канала возвращает unacked в очередь | Версия FastStream, способ подписки |
| 0.2 | aio-pika `basic.return` | Публикация с `mandatory=True`, `on_return_raises=True` в exchange без binding → `DeliveryError` при положительном confirm | Публикация через aio-pika напрямую или через FastStream |
| 0.3 | HTTPX IP pinning | Кастомный транспорт: resolve → проверка → connect к IP с SNI/Host исходного hostname; проверка сертификата проходит | HTTPX с кастомным `httpcore` pool или aiohttp для исходящих |
| 0.4 | Python 3.14 + wheels | `uv lock` с asyncpg, pydantic-core, SQLAlchemy, aio-pika, httpx на 3.14 в slim-образе | 3.14 + `uuid.uuid7()` или 3.13 + `uuid-utils` |
| 0.5 | Compose `up --wait` + one-shot | `migrate` с `restart: no` и `service_completed_successfully`, `--wait` не зависает | Минимальная версия Compose в README |
| 0.6 | coverage в дочерних процессах | `COVERAGE_PROCESS_START` + `.pth`, параллельные файлы, `combine` после SIGTERM и после SIGKILL | Какие fault-тесты дублируются «управляемыми» (§9.1) |

Условие перехода: все шесть строк заполнены, `pyproject.toml` с зафиксированными версиями, digest базовых образов записаны.

## 4. Этап 1 — каркас

Цель: пустой сервис поднимается из чистого клона, CI зелёный, контракт зафиксирован.

| Задача | Содержание | Закрывает |
|---|---|---|
| 1.1 Dockerfile | Цели `base` → `runtime`, `qa`, `mock`, `bootstrap`; uv `--frozen`; байткод при сборке; непривилегированный пользователь | OPS-01 (часть) |
| 1.2 Compose | Четыре файла; сети `data`/`delivery`/`ingress`/`egress`; secrets; профили; `read_only`, `tmpfs`, `cap_drop`; healthcheck'и как заглушки | OPS-03 |
| 1.3 bootstrap | `tools/bootstrap.py`: генерация 7 файлов без `\n`, не перезаписывает, сверяет различие ключей; `bootstrap-test` для `.secrets-test/` | SEC-09, OPS-01 |
| 1.4 PostgreSQL init | `init-db.sh`: роли admin/migrator/api/worker/test, `ALTER ROLE ... SET` тайм-ауты, `ALTER DEFAULT PRIVILEGES`, без DELETE | DB-07 |
| 1.5 RabbitMQ init | vhost, пользователь, definitions без очередей (топологию объявляет приложение) | — |
| 1.6 settings + observability | pydantic-settings, чтение `/run/secrets`, валидация соотношений (§5.3, §7.3), JSON-логи с redaction-списком, `request_id` | SEC-08 (часть) |
| 1.7 Alembic | `env.py` async, `0001_initial` с обеими таблицами, всеми CHECK из Приложения D и индексами; `migrate` сервис | DB-01, DB-02, DB-03, DB-04, DB-05, DB-06 |
| 1.8 contracts | `openapi.yaml` руками по §3 с callback; 5 JSON Schema сообщений; валидаторы в `qa check` | QA-01 (статическая часть), QA-02 |
| 1.9 qa-контур | `qa check/unit/test/e2e/mutation/coverage-gate` как entrypoint; `coverage_gate.py` и `cases_report.py` с синтетическими тестами; маркер `case` | QA-03, QA-04 |
| 1.10 health-заглушки | `/health/live`, `/health/ready` с проверкой `alembic_version`; `tools/health.py` для обоих контейнеров | API-12 (часть) |
| 1.11 CI | Pipeline по §8.3: build → check → unit → infra up → migrate → test → api/consumer up → e2e → mutation → coverage-gate → artifacts → down; `QA_PROJECT` с run id | QA-06 (часть) |

Условие перехода: `docker compose up --build -d --wait` из чистого клона — все четыре сервиса healthy с пустыми обработчиками; `qa check` и `qa unit` зелёные на пустых тестах; `upgrade → downgrade → upgrade` проходит.

## 5. Этап 2 — домен

Цель: вся бизнес-логика без I/O, покрыта unit/property на 100%.

| Задача | Содержание | Закрывает |
|---|---|---|
| 2.1 `money.py` | Разбор `amount` из строки и JSON-числа в Decimal с лимитом мантиссы/экспоненты, нормализация в строку с двумя знаками | VAL-01…05, VAL-14 |
| 2.2 `jsonparse.py` | Парсер JSON: дубли ключей, NaN/Infinity, UTF-8, NUL, суррогаты, глубина, `parse_float`/`parse_int` без float | VAL-11, VAL-12 |
| 2.3 `canonical.py` | RFC 8785 для `metadata` и для пяти полей; хеш; проверка 4096 байт и глубины 5 | IDE-03, IDE-04, VAL-09, VAL-10, Приложение B.1 |
| 2.4 `constants.py` | `MAX_ATTEMPTS=3`, `RETRY_BASE=2`, `PREFETCH=1`, `GATEWAY_FAILURE_MODE`, `WEBHOOK_URL_POLICY` по `APP_ENV`, порог карантина 5 | — |
| 2.5 `transitions.py` | Конечный автомат платежа и доставки как чистые функции `(state, event) → (new_state, side_records)`; все строки §4.3 | ST-01, ST-02, ST-03, RET-01 |
| 2.6 `retry.py` | Задержки стадий (2, 4, DLQ) и транспортного backoff Publisher | RET-01, OB-10 |
| 2.7 `signing.py` | HMAC по §7.1, канонический сериализатор события, проверка подписи за постоянное время | WH-01, WH-02, WH-03, WH-04, Приложение B.2 |
| 2.8 `urlpolicy.py` | Оба режима; синтаксический разбор URL; классификация IP-диапазонов; исключение для mock | SEC-01, SEC-02, SEC-03, SEC-07 (unit-часть), SEC-10 (unit-часть) |
| 2.9 Схемы сообщений | Pydantic-модели конвертов, согласованные с JSON Schema; валидация размера и версии | QA-02, MQ-04 (unit-часть) |

Условие перехода: `qa unit` зелёный, критические модули 100%/100%, векторы Приложения B воспроизводятся побайтно, Hypothesis ≥ 100 примеров на свойство.

## 6. Этап 3 — API

Цель: POST/GET работают против настоящей БД, идемпотентность под конкуренцией.

| Задача | Содержание | Закрывает |
|---|---|---|
| 3.1 `auth.py` | Middleware до роутинга: ровно один `X-API-Key`, `compare_digest`, 401 без чтения тела, на любом пути | API-06 |
| 3.2 `errors.py` | `problem+json`, карта кодов §3.5, 404/405 с `Allow`, 500 без traceback, 503 с `Retry-After` | API-10, API-11 |
| 3.3 Чтение тела | Content-Type с charset, `Content-Length` и потоковый лимит 16 КиБ, передача байтов в `jsonparse` | API-09, VAL-13 |
| 3.4 `create_payment.py` + `repo.py` | Порядок §3.1; SELECT по ключу → политика → `INSERT ... ON CONFLICT DO NOTHING RETURNING` → outbox в T1 → COMMIT → `NOTIFY outbox_ready`; replay с текущим статусом; 409; 503 по тайм-аутам и пулу | API-01, API-02, API-07, API-08, IDE-01, IDE-02, IDE-05, IDE-09, OB-01, I1, I2 |
| 3.5 `get_payment.py` | 422/404 по UUID, формат времени с шестью знаками, вложенный `webhook` | API-03, API-04, API-05, API-13 |
| 3.6 Конкурентность | Тесты с барьером на 100 запросов; откат победителя; разные тела | IDE-06, IDE-07, IDE-08 |
| 3.7 Контракт | Диф `app.openapi()` с `contracts/openapi.yaml`; Schemathesis через ASGI с фейковым репозиторием | QA-01, QA-07 |
| 3.8 Health | Реальная проверка БД с тайм-аутом 1 с | API-12, OPS-06 (API-часть) |

Условие перехода: `qa test -k "API or VAL or IDE"` зелёный три прогона подряд; smoke-клиент (пока без worker) получает 202, replay, 409.

## 7. Этап 4 — транспорт

Цель: Publisher надёжно переносит строки outbox в RabbitMQ; DLQ-маршрут проверен.

| Задача | Содержание | Закрывает |
|---|---|---|
| 4.1 `rabbit.py` | Объявление топологии §5.1 идемпотентно, проверка аргументов (`PRECONDITION_FAILED` → ошибка старта), каналы с confirms и `on_return_raises`, карта `kind → exchange/key` | MQ-01, MQ-02 |
| 4.2 `outbox.py` | Захват `FOR UPDATE SKIP LOCKED` + аренда, финальные UPDATE по `id` и `lease_token`, backoff транспорта | OB-03, OB-04, OB-05, OB-06, OB-10 |
| 4.3 `listen.py` | Выделенное соединение LISTEN, переподключение, слияние с таймером опроса | OB-13 |
| 4.4 `publisher.py` | Цикл §5.3 целиком; предупреждение при задержке > 1 мин; heartbeat | OB-02, OB-07, OB-08, OB-09, OB-12, FLT-02 |
| 4.5 Тест удалённого binding | Интеграционный: binding снят → `basic.return` → нет `published_at` | OB-08 (обязательный, §5.3) |
| 4.6 `http_transport.py` | Результат spike 0.3: закреплённый IP, SNI/Host, без редиректов и cookies, deadline 5/2 с, потоковый ответ | SEC-04, SEC-05, WH-10, WH-11 |

Условие перехода: платёж, созданный через API, появляется в `payments.new` с корректными свойствами; при остановленном брокере копится в outbox и публикуется после reconnect.

## 8. Этап 5 — consumer

Цель: один обработчик делает обе стадии, восстанавливается из любой точки.

| Задача | Содержание | Закрывает |
|---|---|---|
| 5.1 `gateway.py` | `secrets.randbelow(10)` в T1 (перенос в 3.4), пауза 2–5 с с подменяемыми часами, оба режима `GATEWAY_FAILURE_MODE` | PAY-01, PAY-02, PAY-08 |
| 5.2 `subscriber.py` | Одна подписка, `RabbitMessage`, manual ACK, остановка получения при недоступной БД, backoff подписки 1…30 с | MQ-03, MQ-08 |
| 5.3 `process_task.py` — шаги 1–2 | Валидация конверта, чтение задания, `handled_at`/устаревший/`inconsistent_state`/преждевременный | MQ-04, MQ-05, PAY-07, RET-08 |
| 5.4 `process_task.py` — стадия `payment.process` | Эмулятор вне транзакции → T2: lock payment → lock outbox → перечитать → переход → `webhook.send` №1 или следующий `payment.process` или `payment.dead` → COMMIT → NOTIFY → ACK | PAY-03, PAY-04, PAY-05, PAY-06, PAY-09, ST-04, ST-05, RET-02, I3, I4, I5, I6 |
| 5.5 Карантин | `invalid.message` через отдельный канал, `message_id` из хеша, ACK только после confirm; счётчик падений → `handler_error` | MQ-04, MQ-06, MQ-10, FLT-10 |
| 5.6 `shutdown.py` + `heartbeat.py` | SIGTERM: стоп получения, до 20 с, закрытие каналов без ACK; heartbeat-файл в `/tmp`; `tools/health.py worker` | OPS-07, OPS-09 |
| 5.7 Fault-фикстуры | `tests/barriers.py`: worker дочерним процессом, барьеры до/после COMMIT, confirm, ACK; SIGKILL | FLT-03, FLT-04, FLT-05, FLT-08, FLT-09, RET-07, MQ-07 |

Условие перехода: smoke проходит до стадии «терминальный статус» (webhook ещё stub, возвращающий 2xx); каждая точка §6.4 воспроизведена хотя бы одним fault-тестом.

## 9. Этап 6 — webhook и mock

Цель: доставка на mock и на внешний приёмник, 3 попытки, DLQ доставки.

| Задача | Содержание | Закрывает |
|---|---|---|
| 6.1 Стадия `webhook.send` | Проверка политики перед каждой попыткой, POST через транспорт 4.6, классификация ошибок §7.2, T3: delivered / retry / dead_letter | WH-06, WH-07, WH-08, WH-09, RET-03, RET-04, RET-05, RET-06, SEC-06, FLT-06, FLT-07 |
| 6.2 `mock/` | FastAPI + SQLite на томе: проверка подписи, ±300 с, дедупликация по `event_id`, счётчики, `GET /internal/events/{id}`, CLI для задания следующего ответа | WH-05, WH-07 |
| 6.3 Egress в demo | Сеть `egress` только у worker в профиле `demo`; SSRF-проверка на реальном DNS в тесте с публичным адресом | SEC-10, OPS-03 |
| 6.4 `tools/smoke.py` | Полный сценарий §8.3 с подтверждением через mock | OPS-02 |
| 6.5 Диагностика | `tools/diag.py`: платёж по ID с цепочкой outbox, застрявшие строки, глубина DLQ, сводка в лог | §7.3 |

Условие перехода: `docker compose --profile demo run smoke` из чистого клона проходит; на webhook.site виден POST с валидной подписью по Приложению B.

## 10. Этап 7 — сдача P0

| Задача | Содержание | Закрывает |
|---|---|---|
| 7.1 README | По списку §10 спеки: резюме с диаграммой, запуск, примеры 202/409/422, свой приёмник, проверка HMAC, переключение режимов, DLQ, replay/republish/retry, достигнутый тир | QA-06 |
| 7.2 E2E-набор | Холодный старт, перезапуск с томами, остановка брокера и БД, `down -v` тестового проекта | OPS-01, OPS-04, OPS-05, OPS-06, OPS-10 |
| 7.3 Нагрузочный sanity | 50 платежей burst, p50/p95 в сводку | OPS-12 |
| 7.4 Отчёты | JUnit, coverage, `cases.json`, mutmut, SHA коммита, версии образов в `artifacts/` | §9.4 |
| 7.5 Проверка из чистого клона | На другой машине или в чистом CI-runner по README буквально | OPS-01, QA-06 |

Условие сдачи P0: все 58 ID P0 в `cases.json` со статусом pass, критические модули 100%/100%, smoke из чистого клона, README проверен третьим лицом.

## 11. После P0

**P1 (в порядке ценности для проверяющего):** полные пороги покрытия → mutation-gate с пятью обязательными мутантами → оставшиеся fault/concurrency (OB-11, FLT-02…08) → SEC-04/05 с реальным транспортом → OPS-05…07 → OPS-12.

**P2:** IDE-10/11, VAL-12/14, MQ-06/07/09/10, FLT-09/10, OPS-08/09/11, QA-05/06, DB-08.

## 12. Зависимости между этапами

```mermaid
flowchart LR
    S0[0 spike'и] --> S1[1 каркас]
    S1 --> S2[2 домен]
    S1 --> S4t[4.1–4.3 топология, outbox, LISTEN]
    S2 --> S3[3 API]
    S2 --> S4[4 Publisher, транспорт]
    S3 --> S5[5 consumer]
    S4 --> S5
    S5 --> S6[6 webhook, mock]
    S6 --> S7[7 сдача P0]
    S7 --> P1 --> P2
```

Этап 2 и задачи 4.1–4.3 независимы и могут идти параллельно. Этап 3 и остаток этапа 4 — тоже. Всё остальное последовательно.

## 13. Риски и что делать

| Риск | Признак | План |
|---|---|---|
| FastStream не даёт нужного контроля ACK/return | Spike 0.1/0.2 не проходит | Подписка через FastStream, публикация через aio-pika напрямую (§5.3 это допускает); в крайнем случае — aio-pika для обоих с оговоркой в README |
| HTTPX без IP-pinning | Spike 0.3 требует патчей `httpcore` | aiohttp с `AbstractResolver` только для исходящих webhook; остальной HTTP-клиент не затрагивается |
| 100%/100% на critical-модулях затягивает | Долго добиваются последние ветки | Сначала P0-тесты, затем точечно по отчёту coverage; не трогать критический набор ради удобства покрытия |
| Fault-тесты нестабильны | Flaky в CI | Барьеры вместо `sleep`, deadline с диагностикой, три прогона до merge, запрет авто-retry тестов |
| Проверяющий запускает без профиля `demo` | Webhook не доставляется | README первой командой даёт `--profile demo`; без профиля README объясняет, что увидит |
| Трактовка «10% ошибок» не совпала | Вопрос от проверяющего | `GATEWAY_FAILURE_MODE` и описание обеих веток в README |
| Python 3.14 без wheel у какой-то зависимости | Spike 0.4 | Откат на 3.13 + `uuid-utils`, одно место в `pyproject.toml` |

## 14. Определение «сделано» для задачи

- Код в целевом модуле по §2.3, без I/O в `domain`.
- Тесты с `case("ID")` для всех ID из строки задачи зелёные локально и в CI.
- Нет новых `pragma: no cover`, `skip`, `xfail`.
- Логи задачи не содержат ничего из запрещённого списка §7.3 (проверено SEC-08-фикстурой).
- Контракт (`openapi.yaml`, JSON Schema) не изменён; если изменён — это отдельный коммит с обновлением спеки.
