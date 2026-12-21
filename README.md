# ACE Friends Analytics

Сервис продуктовой аналитики Telegram Mini App. Принимает события, сохраняет их через Kafka в ClickHouse и возвращает отчёт о регистрации за выбранный период.

Воронка учитывает три события: `app_opened` → `onboarding_started` → `profile_completed`. Первые два отправляет Mini App. Завершение анкеты должен подтвердить backend через внутренний API.

## Локальный запуск

Нужен Docker с Compose. В корне проекта создайте `.env` по образцу [.env.example](.env.example). Для внутреннего API задайте разные значения `ANALYTICS_INGESTION_TOKEN` и `ANALYTICS_REPORT_TOKEN`.

```sh
docker compose up -d --build --wait
docker compose ps
```

[Swagger UI](http://127.0.0.1:15700/docs) · [OpenAPI](http://127.0.0.1:15700/openapi.json) · [Проверка процесса](http://127.0.0.1:15700/ping)

Compose запускает API, consumer, Kafka и ClickHouse. Контейнеры `kafka-init` и `clickhouse-init` завершаются после инициализации. Остановить сервисы с сохранением данных можно командой `docker compose stop`.

## API

| Метод и путь | Назначение | Доступ |
| --- | --- | --- |
| `POST /api/v1/telegram/analytics/session` | Получить сессию Mini App | `X-Telegram-Init-Data` |
| `POST /api/v1/events` | Передать открытие или начало регистрации | `X-Analytics-Session` |
| `GET /api/v1/reports/activation` | Получить отчёт для админки | `X-Access-Token` и `X-Token-Version: ADMIN_V1` |
| `POST /internal/v1/events` | Передать любое из трёх событий | Bearer, `ANALYTICS_INGESTION_TOKEN` |
| `GET /internal/v1/reports/activation` | Получить отчёт для сервиса | Bearer, `ANALYTICS_REPORT_TOKEN` |

Оба отчёта принимают `from` и `to` в формате `YYYY-MM-DD` за 1–366 дней включительно. Когорту определяет первое зафиксированное открытие по московскому времени. На прохождение этапов отводится семь суток с момента открытия.

## Конфигурация

Для браузерных маршрутов укажите `ANALYTICS_AUTH_API_URL`. Для сессий Mini App нужен `ANALYTICS_SESSION_SECRET` длиной от 32 символов, для проверки JWT администратора — `ANALYTICS_AUTH_SERVICE_TOKEN`. Разрешённые источники для CORS задаются JSON-массивом в `ANALYTICS_CORS_ORIGINS`.

[Настройки приложения](server/core/config.py) · [Локальный Compose](compose.yaml) · [Переопределения для продакшена](compose.production.yaml) · [Конфигурация Nginx для Mini App](deploy/nginx-mini-app-analytics.conf)

## Выпуск на Dev2 и prod

На сервере Analytics слушает `127.0.0.1:15900`. Nginx передаёт запросы Mini App
на этот порт. Локальный Compose публикует API на `127.0.0.1:15700` для Vite.

[Серверный Compose](docker/server/docker-compose.yml) запускается через ace_deploy
из Infra. Отдельный проект данных предоставляет kafka:9092 и clickhouse.
[Makefile](Makefile) собирает неактивный цвет, затем Ansible проверяет
`GET /ready`, переключает HAProxy и обновляет consumer из того же образа.
Одна реплика на цвет. `/ping` проверяет процесс, `/ready` проверяет лидеров
партиций и доступ к представлению product_events. Consumer обновляет отметку
здоровья после опроса Kafka с назначенными партициями. Дополнительно проверяйте lag.

[Серверная точка входа](server/core/runtime.py) читает KV v2 по HTTPS с разными
AppRole для API и consumer до загрузки Settings. После смены секретов пересоздайте
контейнеры через выпуск в Infra. Локальный Compose продолжает использовать .env.

## Структура

- [domain](server/domain) — события, период наблюдения и расчёт конверсий.
- [application](server/application) — сценарии обработки и интерфейсы внешних зависимостей.
- [api](server/api) — маршруты FastAPI и проверка доступа.
- [infrastructure](server/infrastructure) — Auth, подпись сессий, Kafka и ClickHouse. [SQL отчёта](server/infrastructure/sql/activation.sql).
- [main.py](server/main.py) и [consumer.py](server/consumer.py) — запуск API и обработчика очереди.

## Разработка

Python 3.12 и Poetry 2.3.4.

```sh
poetry install
poetry run pytest -q
poetry run ruff check server tests
poetry run ruff format --check server tests
poetry run mypy server
```

Для интеграционных тестов задайте `ANALYTICS_TEST_CLICKHOUSE_HOST`, для полного цикла также `ANALYTICS_TEST_KAFKA_BOOTSTRAP_SERVERS`. Используйте тестовое окружение с правами на создание и удаление временных баз и топиков.

Для изолированной проверки десяти интеграционных сценариев запустите
`bash scripts/test-integration.sh` из корня проекта (локальный Docker Compose v2,
Bash и OpenSSL). Скрипт создаёт отдельную сеть, временные тома и случайный
пароль. Он не публикует порты и удаляет свой проект при выходе.
