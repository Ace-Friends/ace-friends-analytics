# ACE Friends Analytics

Сервис продуктовой аналитики ACE Friends. Принимает `app_opened`, `onboarding_started` и `profile_completed`, публикует
их в Apache Kafka и сохраняет в ClickHouse через отдельный consumer. Считает
трёхэтапную воронку Mini App и возвращает агрегаты через API отчёта.

[Мини-курс по сервису с заданиями и лабораторной по Docker](docs/mini-course.md).

## Что уже работает

Для браузера: [API Mini App и администратора](docs/browser-api.md).
Публичные маршруты используют Telegram init data/индивидуальную сессию и JWT администратора; сервисные токены остаются на сервере.


- `GET /ping` — проверка доступности процесса.
- `GET /docs` — интерактивная документация Swagger.
- `GET /openapi.json` — описание HTTP API.
- `POST /api/v1/telegram/analytics/session` — индивидуальная сессия Mini App до регистрации.
- `POST /api/v1/events` — клиентские `app_opened` и `onboarding_started`.
- `GET /api/v1/reports/activation` — отчёт по проверенному JWT администратора.
- `POST /internal/v1/events` — внутренний приём событий с сервисным Bearer-токеном.
- `GET /internal/v1/reports/activation?from=YYYY-MM-DD&to=YYYY-MM-DD` — отчёт
  `app_opened` → `onboarding_started` → `profile_completed` с отдельным токеном чтения.

Контракты, методика, формат ответа и подключение интерфейса: [API воронки](docs/activation-api.md).

Пример ответа `/ping`:

```json
{"status": "ok", "service": "ace-friends-analytics"}
```

## Запуск в Docker

Нужен Docker Desktop или Docker Engine с Compose. Для локальной проверки в PowerShell
сгенерируйте отдельные токены приёма и чтения. Можно также записать их
в `ANALYTICS_INGESTION_TOKEN` и `ANALYTICS_REPORT_TOKEN` в `.env`.

Из корня репозитория:

```powershell
$env:ANALYTICS_INGESTION_TOKEN = [guid]::NewGuid().ToString('N')
$env:ANALYTICS_REPORT_TOKEN = [guid]::NewGuid().ToString('N')
docker compose up -d --build --wait
docker compose ps
```

Открыть [Swagger](http://127.0.0.1:15700/docs) или
[проверку доступности](http://127.0.0.1:15700/ping).

```powershell
docker compose logs --tail 50 analytics consumer
docker compose stop
```

Команда `stop` останавливает контейнеры, данные остаются в томах. Повторный запуск —
`docker compose up -d --wait`.

Образ собирается в два этапа. В итоговый образ попадают зависимости приложения
из lock-файла и папка `server/`. Процесс работает от отдельного пользователя.
Docker проверяет `/ping` и ограничивает размер файлов журналов.
HTTP-порт опубликован на `127.0.0.1`. Kafka и ClickHouse доступны только в сети Compose.

## Как доходит событие

```text
Mini App → REST доверенного backend → внутренний REST аналитики → Kafka
Kafka → consumer аналитики → ClickHouse → отчёт
```

Mini App сообщает о показе первого экрана онбординга. Доверенный backend получает
`actor_id` из проверенной сессии, формирует событие и передаёт его в аналитику.
Используем один стабильный идентификатор пользователя для бота и Mini App. Если
ACE ID появляется к моменту первого события, подходит он. Для более ранних событий
backend должен уметь сопоставить проверенную Telegram-идентичность с тем же `actor_id`.
Интеграция Mini App и авторизации в этот запуск не входит.

API возвращает `202` после подтверждения записи брокером. При `503` статус доставки
может быть неизвестен. Для повтора отправитель использует тот же `event_id` и то же
содержимое события. Consumer подтверждает offset каждой партиции после успешной записи
пачки в ClickHouse. Сообщения вне текущего контракта фиксируются в `rejected_events`
по координатам Kafka, без копии тела.

Ключ Kafka — `actor_id`, поэтому события с одинаковым ключом пишутся в одну партицию
при неизменном разбиении. Один consumer обслуживает все три локальные партиции.
Реплики в той же группе делят партиции, отдельная группа может прочитать тот же поток
со своей позиции. Kafka удерживает локальные записи семь дней. Отчёт читает ClickHouse,
где срок хранения задаётся отдельно. Один брокер и открытый внутри Compose Kafka listener
предназначены для локальной разработки.

### Проверка доставки

В той же PowerShell-сессии задайте тело запроса и отправьте его дважды.

```powershell
$event = @{
    schema_version = 1
    event_id = [guid]::NewGuid().ToString()
    event_name = 'onboarding_started'
    actor_id = 'demo-user'
    channel = 'mini_app'
    occurred_at = [DateTimeOffset]::UtcNow.ToString('o')
}
$request = @{
    Uri = 'http://127.0.0.1:15700/internal/v1/events'
    Method = 'Post'
    Headers = @{ Authorization = "Bearer $env:ANALYTICS_INGESTION_TOKEN" }
    ContentType = 'application/json'
    Body = ($event | ConvertTo-Json -Compress)
}
Invoke-RestMethod @request
Invoke-RestMethod @request
docker compose exec -T clickhouse clickhouse-client --user analytics --password analytics-local --database analytics --query "SELECT event_id, event_name, actor_id, occurred_at FROM product_events WHERE event_id = '$($event.event_id)'"
```

После обработки запроса `product_events` вернёт одну строку. Если её ещё нет,
повторите запрос после обработки асинхронного потока. Подставьте свой пароль в команду,
если изменили `ANALYTICS_CLICKHOUSE_PASSWORD`.

### Источники событий для воронки

| Событие | Где его фиксировать |
| --- | --- |
| `bot_started` | Бот, при обработке запуска |
| `app_opened` | Mini App, при открытии после установления стабильной идентичности |
| `onboarding_started` | Mini App, при входе на первый экран регистрации |
| `profile_completed` | Сервис профилей, при сохранении полностью заполненной анкеты |
| `search_results_viewed` | Mini App, при показе выдачи пользователю |
| `like_sent` | Сервис лайков, при записи успешного лайка |
| `match_created` | Сервис мэтчей, при создании мэтча, с учётом обоих участников в отчёте |
| `telegram_chat_clicked` | Mini App или бот, при нажатии на переход в Telegram |

Для `profile_completed`, `like_sent` и `match_created` подходит transactional outbox:
владелец данных сохраняет бизнес-изменение и запись события в одной транзакции своей
БД. Отдельный процесс отправляет запись в Kafka и отмечает её доставленной, после
подтверждения от брокера. Это позволяет повторить публикацию после сбоя.

Текущий отчёт считает уникальных пользователей на трёх этапах регистрации по порядку.
Поиск, лайки, мэтчи и Telegram остаются будущим расширением.
Повторные события того же пользователя остаются доступны для других запросов.
D1, D7 и D30 будут вычисляться по повторным `app_opened` и дате входа в когорту.
Текущая воронка начинается с первого наблюдаемого `app_opened`, использует календарные
даты Москвы и окно 7 суток. Методика возвратов для будущих отчётов пока не реализована.

## Целевое хранилище для отчётов

ClickHouse хранит продуктовые события. Воронки, когорты и возвраты будут читать
историю за длинные периоды и группировать события по пользователю, времени, типу
события и каналу.

```text
Источники → API приёма / transactional outbox → Kafka
Kafka → валидирующий consumer → ClickHouse → API отчётов
```

- Для источников сохраняем общий контракт с устойчивым `actor_id`, неизменяемым
  `event_id`, временем действия и версией схемы. Хранилище находится за Kafka.
- Consumer пишет события в ClickHouse пачками и подтверждает позицию каждой
  партиции только после успешной записи всех событий до этой позиции. Размер пачки
  и время ожидания задаём по пропускной способности и допустимой задержке отчёта.
  [Стратегии вставки ClickHouse](https://clickhouse.com/docs/concepts/best-practices/selecting-an-insert-strategy)
- Запись идёт в `product_events_raw` с координатами Kafka для диагностики.
  Отчёты читают представление `product_events`, которое применяет `FINAL`.
  Ключ сортировки включает дату, имя события, пользователя и `event_id`. Повтор
  неизменного события имеет тот же ключ и попадает в ту же партицию ClickHouse.
  `FINAL` даёт одну строку сразу, включая записи до фонового слияния.
  [Дедупликация в ClickHouse](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replacingmergetree)
- Срок хранения Kafka выбираем по допустимой длительности сбоя и потребности
  в повторной обработке. Для длительной истории предусматриваем резервное
  копирование ClickHouse с проверкой восстановления.

Отдельная группа `ace-analytics-clickhouse-v1` начинает чтение с самых ранних
записей, доступных в Kafka, если для неё ещё нет сохранённых offsets. События,
которые уже вышли за срок хранения Kafka, потребуют отдельного переноса.

## Локальная разработка

Нужны Python 3.12 и Poetry 2.3.4.

Если Poetry ещё требуется установить и доступен `uv`:

```powershell
uv tool install poetry==2.3.4
```

Зависимости устанавливаются из `poetry.lock`:

```powershell
poetry env use 3.12
poetry install
Copy-Item .env.example .env # если .env ещё отсутствует
poetry run python -m server.main
```

Для автоматического перезапуска при редактировании:

```powershell
poetry run uvicorn server.main:app --reload --host 127.0.0.1 --port 15700
```

## Настройки

| Переменная | По умолчанию | Назначение |
| --- | --- | --- |
| `ANALYTICS_HOST` | `127.0.0.1` | Адрес прослушивания при локальном запуске |
| `ANALYTICS_PORT` | `15700` | Локальный порт и опубликованный порт Compose |
| `ANALYTICS_LOG_LEVEL` | `info` | Уровень журналирования |
| `ANALYTICS_KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` в Compose | Адрес брокера для API и consumer |
| `ANALYTICS_KAFKA_TOPIC` | `ace.product-events.v1` | Топик продуктовых событий |
| `ANALYTICS_KAFKA_GROUP_ID` | `ace-analytics-clickhouse-v1` | Группа consumer аналитики |
| `ANALYTICS_AUTH_API_URL` | Пусто | Базовый адрес Auth для проверки Telegram и JWT |
| `ANALYTICS_AUTH_SERVICE_TOKEN` | Пусто | Серверный токен для Auth `/jwt/verify` |
| `ANALYTICS_SESSION_SECRET` | Пусто | Серверный секрет подписи сессий Mini App, от 32 символов |
| `ANALYTICS_CORS_ORIGINS` | `[]` | JSON-массив разрешённых браузерных origins |
| `ANALYTICS_REPORT_TOKEN` | Пусто | Отдельный сервисный токен чтения отчёта. При пустом значении отчёты отключены |
| `ANALYTICS_INGESTION_TOKEN` | Пусто | Токен внутреннего REST API. При пустом значении приём отключён |
| `ANALYTICS_CLICKHOUSE_HOST` | `clickhouse` в Compose | Хост ClickHouse для consumer и API отчётов |
| `ANALYTICS_CLICKHOUSE_PORT` | `8123` по HTTP, `8443` по HTTPS | Порт подключения |
| `ANALYTICS_CLICKHOUSE_DATABASE` | `analytics` | База событий |
| `ANALYTICS_CLICKHOUSE_USER` | `analytics` | Пользователь consumer |
| `ANALYTICS_CLICKHOUSE_PASSWORD` | `analytics-local` в Compose | Пароль ClickHouse для локального стенда |
| `ANALYTICS_CLICKHOUSE_SECURE` | `false` | Подключение через HTTPS при значении `true` |

Локальный запуск читает `.env`. В контейнере HTTP-приложение слушает `0.0.0.0:15700`.
Без настроек Kafka локальный процесс FastAPI поднимает `/ping` и документацию.
Сервис `clickhouse-init` применяет `db/001_product_events.sql` к базе `analytics`
после запуска ClickHouse. Команды создания таблиц можно выполнить повторно.

## Структура

```text
server/
  main.py            Приложение FastAPI, /ping и запуск Uvicorn
  events.py          Контракт трёх продуктовых событий v1
  browser_auth.py    Проверка браузерной идентичности через Auth и сессии аналитики
  reports.py         Расчёт воронки в ClickHouse и контракт отчёта
  consumer.py        Чтение из Kafka и запись пачками в ClickHouse
  core/config.py     Настройки из окружения и .env
db/                  Таблицы и представление ClickHouse
pyproject.toml       Зависимости и настройки инструментов
poetry.lock          Зафиксированные версии зависимостей
Dockerfile           Сборка образа приложения
compose.yaml         Локальный запуск контейнера
.env.example         Пример настроек
```

## Проверки и зависимости

```powershell
poetry check --lock
poetry run pytest -q
poetry run ruff check server tests
poetry run ruff format --check server tests
poetry run mypy server
```

API-тесты запускаются без внешней инфраструктуры. Для проверок на настоящих Kafka
и ClickHouse см. [инструкцию интеграционных тестов](docs/activation-api.md#настройка-и-проверки).

Добавление зависимости выполняется через `poetry add <package>`,
инструмента разработки — через `poetry add --group dev <package>`.
Изменения `pyproject.toml` и `poetry.lock` сохраняются вместе.
