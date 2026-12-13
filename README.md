# Payments

Асинхронный сервис обработки платежей. Документация — в `docs/`.

## Разработка

- `uv run pytest tests` — быстрый набор без Docker (unit, property, contract).
- `uv run pytest tests -m integration` — интеграционные тесты: каждый прогон поднимает
  временный PostgreSQL 17 в Docker (случайные имя, порт и пароли), применяет миграции от роли
  `migrator` и удаляет контейнер в конце.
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

Интеграционные тесты по умолчанию не выбираются. Запуск с одноразовым брокером в Docker (случайный порт на 127.0.0.1, контейнер удаляется после прогона):

```bash
.venv/bin/pytest -m integration tests/integration
```

## Мутационное тестирование (`qa mutation`)

`python -m payments.tools.qa mutation` — тест-план §9.4–9.5, кейс QA-05. Шаги:

1. `prepare` — проверяет конфигурацию и копирует проект (код, тесты, конфиги, без кешей) в `artifacts/<прогон>/mutation/project`. mutmut работает только в этой копии, поэтому мутанты и его кеш (`mutants/`) остаются в артефактах прогона и в следующий прогон не переносятся.
2. `named` — `pytest -m mutation` (`tests/mutation/test_named_mutants.py`): пять именованных мутантов на настоящих копиях проекта. Уровень `mutation` по умолчанию не выбирается: прогон занимает десятки секунд.
3. `mutmut-run` — `mutmut run` в копии.
4. `gate` — ещё раз пять именованных мутантов, разбор результатов mutmut и отчёт `artifacts/<прогон>/mutation-gate.json`. Шаг падает, если выжил хотя бы один именованный мутант или score ниже 85%.

**Конфигурация.** mutmut 3 читает настройки только из `[tool.mutmut]` в `pyproject.toml` (или `setup.cfg`), поэтому `mutmut.toml` из плана реализации не заведён. `only_mutate` — список `critical` из `coverage-gate.toml`. Тесты — набор `qa unit` (маркеры `unit or property or contract`) без трёх модулей:

- `tests/unit/test_coverage_processes.py` и `tests/unit/test_mutation_gate.py` проверяют сами инструменты и в копии mutmut пройти не могут: первый ждёт пакет из `src/` проекта, второй — что фрагменты именованных мутантов встречаются в исходниках ровно один раз, а mutmut исходники переписывает;
- `tests/contract/test_schemathesis.py` генерирует тесты во время прогона, и их нельзя выбрать по node ID, а mutmut запускает тесты мутанта именно так: все мутанты, до которых он доходит, стали бы `suspicious`. Код API, который он задевает, покрыт unit- и contract-тестами.

`payments.tools.mutation_gate` не запускается, если `only_mutate` расходится с критическим набором, выбор тестов — с маркерами `qa unit` (разрешено только исключать модули тестов целиком), если что-то исключено из мутаций (`do_not_mutate`, `# pragma: no mutate`) или кеш вынесен из копии.

**Score** — убитые / все мутанты критического набора; `timeout` и `suspicious` в числитель не входят. Выжившие перечислены в `survivors` отчёта `mutation-gate.json`: путь, строка, статус и имя мутанта (`mutmut show <имя>` в `artifacts/<прогон>/mutation/project` покажет diff). CI публикует этот файл.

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
