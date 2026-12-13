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
