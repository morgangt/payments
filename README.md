# Payments

Асинхронный сервис обработки платежей. Документация — в `docs/`.

## Разработка

- `uv run pytest tests` — быстрый набор без Docker (unit, property, contract).
- `uv run pytest tests -m integration` — интеграционные тесты: каждый прогон поднимает
  временный PostgreSQL 17 в Docker (случайные имя, порт и пароли), применяет миграции от роли
  `migrator` и удаляет контейнер в конце.
- `uv run pytest -m e2e tests/e2e` — E2E-набор (OPS-01, 04, 05, 06, 10, 12). Запускается с
  хоста, где есть Docker, — «со стороны CI» (§8.4): набор сам поднимает проект
  `e2e-<random>` из `compose.test.yaml` (имя печатается первым, задать своё — `E2E_PROJECT`),
  останавливает и убивает сервисы и в конце удаляет всё через `down -v`, в том числе по Ctrl-C
  и SIGTERM. Нужен Docker Engine на Linux: порты тестового стенда не публикуются, и набор
  обращается к адресам контейнеров во внутренних сетях проекта, а Docker Desktop их с хоста
  не маршрутизирует. Сводка (длительность холодного старта, p50/p95 нагрузочного sanity) —
  `$ARTIFACTS_DIR/e2e-summary.json`, по умолчанию `artifacts/e2e-summary.json`. В контейнере
  `qa` (`qa e2e`, переменная `E2E_API_URL` из `compose.test.yaml`) выполняется только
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

Интеграционные тесты по умолчанию не выбираются. Запуск с одноразовым брокером в Docker (случайный порт на 127.0.0.1, контейнер удаляется после прогона):

```bash
.venv/bin/pytest -m integration tests/integration
```

## Требования к хосту

Docker Engine ≥ 25 и Docker Compose ≥ 2.24 (проверено на Engine 29.1 и Compose 5.8). Python,
PostgreSQL и RabbitMQ на хосте не нужны.

```bash
docker compose -f compose.bootstrap.yaml run --build --rm bootstrap   # секреты в .secrets/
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
существующие файлы не перезаписывает, повторный запуск безопасен.

Проверка изоляции на живых контейнерах (роли и права PostgreSQL, учётки RabbitMQ, порты,
сети, hardening): `tools/stack_check.sh`. Работает в отдельных проектах и удаляет их тома.
