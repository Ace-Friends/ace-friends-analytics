# ACE Friends Analytics

Сервис продуктовой аналитики Telegram Mini App. Принимает события, сохраняет их через Kafka в ClickHouse и возвращает отчёт о регистрации за выбранный период.

Отчёт активности считает три независимых показателя за период. Mini App отправляет `app_opened` и `onboarding_started` с идентификатором `tg_<telegram_id>`. Dating отправляет `profile_completed` с идентификатором `user_<users.id>` и каналом `backend` после подтверждения сохранения игровой анкеты от Database.

## Локальный запуск

Нужен Docker с Compose. В корне проекта создайте `.env` по образцу [.env.example](.env.example). Для внутреннего API задайте разные значения `ANALYTICS_INGESTION_TOKEN` и `ANALYTICS_REPORT_TOKEN`.

```sh
docker compose up -d --build --wait
docker compose ps
```

[Swagger UI](http://127.0.0.1:15910/docs) · [OpenAPI](http://127.0.0.1:15910/openapi.json) · [Проверка процесса](http://127.0.0.1:15910/ping)

Compose запускает API, consumer, Kafka и ClickHouse. Контейнеры `kafka-init` и `clickhouse-init` завершаются после инициализации. Остановить сервисы с сохранением данных можно командой `docker compose stop`.

## API

| Метод и путь | Назначение | Доступ |
| --- | --- | --- |
| `POST /api/v1/telegram/analytics/session` | Получить сессию запуска или аккаунта Mini App | `X-Telegram-Init-Data` либо `X-Access-Token` и `X-Token-Version` с телом `{ user_id }` |
| `POST /api/v1/events` | Передать открытие, начало регистрации или открытие с готовым профилем | `X-Analytics-Session` |
| `GET /api/v1/reports/activation` | Получить отчёт для админки | `X-Access-Token` и `X-Token-Version: ADMIN_V1` |
| `POST /internal/v1/events` | Передать любое из трёх событий | Bearer, `ANALYTICS_INGESTION_TOKEN` |
| `GET /internal/v1/reports/activation` | Получить отчёт воронки для существующих клиентов | Bearer, `ANALYTICS_REPORT_TOKEN` |
| `GET /internal/v1/reports/registration-activity` | Получить независимые счётчики за период | Bearer, `ANALYTICS_REPORT_TOKEN` |

При загрузке готового профиля Mini App отправляет `registered_app_opened` с сессией аккаунта. Analytics сверяет переданный ID с ответом Auth и привязывает сессию к `user_<user_id>`. Событие хранится отдельно от открытий на Telegram ID.

Отчёты принимают `from` и `to` в формате `YYYY-MM-DD` за 1–366 дней включительно по Москве. Отчёт активности считает уникальные идентификаторы отдельно для каждого события по его дате. Для прежнего отчёта воронки сохраняется семидневное окно с первого зафиксированного открытия.

## Конфигурация

Для браузерных маршрутов укажите `ANALYTICS_AUTH_API_URL`. Для сессий Mini App нужен `ANALYTICS_SESSION_SECRET` длиной от 32 символов, для проверки JWT аккаунта и администратора — `ANALYTICS_AUTH_SERVICE_TOKEN`. Разрешённые источники для CORS задаются JSON-массивом в `ANALYTICS_CORS_ORIGINS`.

[Настройки приложения](server/core/config.py) · [Локальный Compose](compose.yaml) · [Переопределения для продакшена](compose.production.yaml) · [Конфигурация Nginx для Mini App](deploy/nginx-mini-app-analytics.conf)

## Ручной запуск на сервере

Для запуска используйте обычный Compose с переменными из защищённого `.env`.
Analytics слушает порт `15910`. Nginx передаёт запросы Mini App на
`127.0.0.1:15910`.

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
