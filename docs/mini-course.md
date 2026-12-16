# Мини-курс по ACE Friends Analytics

Цель — открыть репозитории и самостоятельно проследить, как запуск Mini App становится цифрой в админке. Иди по урокам по порядку. На каждый выдели 15–30 минут, сначала реши задание, потом раскрой ответ. Для более глубокого разбора есть [учебный гайд по архитектуре](architecture-guide.md), который описывает раннюю версию сервиса.

Команды рассчитаны на **локальный Docker** и Bash. Практика использует вымышленные события. На проде для чтения кода и диагностики достаточно документации и агрегатов. Ключи и данные Telegram в заданиях не нужны.

## 1. Продуктовая метрика и карта системы

```mermaid
flowchart LR
    M[Telegram Mini App] --> N[Nginx]
    N --> A[Analytics API]
    A -->|проверка запуска и JWT| H[Auth]
    A -->|события| K[Kafka]
    K --> C[Consumer]
    C --> B[ClickHouse]
    B -->|агрегаты| A
    P[Сервер админки] -->|запрос отчёта| A
    P --> U[Страница аналитики]
```

Путь записи начинается в Mini App и заканчивается в ClickHouse. Путь чтения начинается в админке и возвращает готовые числа из Analytics API. Между ними нет прямой зависимости по времени: Kafka может уже принять событие, а consumer ещё не успеть его сохранить.

На проде сейчас измеряются два этапа. `app_opened` — открытие Mini App, `onboarding_started` — первый видимый экран регистрации. Третий этап `profile_completed` уже предусмотрен в схеме и расчёте, а источник подтверждённых завершений ещё предстоит подключить. Поэтому готовые анкеты в админке отображаются прочерком.

**Задание.** Один человек открыл приложение три раза и начал регистрацию. Сколько записей открытия и сколько людей на этапе открытия увидит команда?

<details>
<summary>Ответ</summary>

Три записи, если это три отдельных запуска. В воронке один человек по дате его первого наблюдаемого открытия. Регистрация попадёт в эту же когорту, если началась в пределах окна.

</details>

## 2. TypeScript и Telegram: откуда берутся события

В соседнем репозитории `ace-friends-web-app` начни с этих файлов:

| Файл | Что найти |
| --- | --- |
| `src/app/lib/boot/appBootRunner.ts` | Вызов `startProductAnalytics()` после подтверждения Telegram, до входа в аккаунт ACE |
| `src/pages/onboarding/ui/Onboarding.tsx` и `src/pages/onboarding/model/useOnboardingAnalytics.ts` | Где ждём первый видимый экран режима «Просто поиграть» |
| `src/shared/lib/analytics/productAnalyticsClient.ts` | Как получаем сессию, ставим события в очередь и повторяем запросы |
| `vite.config.ts` и `Makefile` | Как адрес `/analytics-api` попадает из сборки в запросы |

Клиент сначала отправляет `POST /api/v1/telegram/analytics/session` с `X-Telegram-Init-Data`. Analytics просит Auth проверить подпись и выпускает временную сессию аналитики. Дальше клиент делает `POST /api/v1/events` с `X-Analytics-Session` и тремя полями:

```json
{
  "event_id": "0d75e619-9751-4b1a-ae93-0ab1774d9a21",
  "event_name": "app_opened",
  "elapsed_ms": 0
}
```

В коде очередь держит первый вход и начало регистрации в порядке отправки. Повтор того же запроса сохраняет UUID, смещение времени и исходную сессию. Если ответа на выдачу сессии ещё нет, ранние события получат смещение ноль, и одинаковое время двух этапов допустимо.

**Задание.** Найди условие, которое запускает аналитику только после подтверждения Telegram, и объясни, почему ошибка в аналитике не должна срывать вход.

<details>
<summary>Ответ</summary>

В `appBootRunner.ts` это ветка `sdkResult.confirmed`. Сетевой сценарий живёт в отдельной очереди и не ожидается самим процессом входа. Ошибки и повторы обрабатывает клиент аналитики.

</details>

Читать дальше: [контракт браузера](browser-api.md), [проверка Telegram init data](https://core.telegram.org/bots/webapps#validating-data-received-via-the-mini-app), [Fetch API](https://developer.mozilla.org/en-US/docs/Web/API/Fetch_API/Using_Fetch), [TypeScript — базовые типы](https://www.typescriptlang.org/docs/handbook/2/everyday-types.html), [React — useEffect](https://react.dev/reference/react/useEffect).

## 3. Python, FastAPI и Pydantic: вход в сервис

- [server/main.py](../server/main.py) — маршруты FastAPI и жизненный цикл сервиса. В `lifespan` создаются подключения, а обработчики используют их для запросов.
- [server/browser_auth.py](../server/browser_auth.py) — проверка Telegram, выдача и проверка сессии, проверка администратора.
- [server/events.py](../server/events.py) — Pydantic-модель `ProductEvent` для сообщения внутри сервиса. Браузерная модель `BrowserEvent` описана отдельно.

Потренируйся читать обработчик сверху вниз: декоратор показывает HTTP-метод и путь, сигнатура описывает вход, тело выполняет работу, `return` задаёт ответ. `async def` объявляет корутину, а `await` уступает управление, пока сервис ждёт сетевой ответ. В `publish_event` ожидание подтверждения Kafka ограничено через `asyncio.timeout`.

Analytics сам выставляет `actor_id` по проверенному Telegram ID и восстанавливает время события по времени выдачи сессии и `elapsed_ms`. Фронтенд не может указать произвольного пользователя или отправить `profile_completed` через свой маршрут.

**Задание.** Прочитай `publish_browser_event` и `publish_event`. Назови, что мы уже знаем после `202`, а чего ещё не знаем. Затем запусти тесты ниже и найди проверки ответа `422`.

<details>
<summary>Ответ</summary>

Kafka подтвердила сообщение. Запись в ClickHouse ещё может ожидать consumer. Неверное тело запроса или неподдерживаемый тип события для браузера дадут `422`.

</details>

Читать дальше: [Python 3.12 — типы](https://docs.python.org/3.12/library/typing.html), [Python — корутины и таймауты](https://docs.python.org/3.12/library/asyncio-task.html), [FastAPI — тело запроса](https://fastapi.tiangolo.com/tutorial/body/), [FastAPI — зависимости](https://fastapi.tiangolo.com/tutorial/dependencies/), [Pydantic — модели](https://pydantic.dev/docs/validation/latest/concepts/models/), [Uvicorn — настройки](https://www.uvicorn.org/settings/), [Poetry — зависимости и lock-файл](https://python-poetry.org/docs/basic-usage/).

## 4. Kafka: producer, consumer и offset

`ace.product-events.v1` — топик по умолчанию. Топик разделён на партиции, а `offset` — позиция сообщения внутри конкретной партиции. Analytics использует `actor_id` как ключ, чтобы события одного человека попадали в одну партицию при неизменном количестве партиций. Для воронки важен `occurred_at`, поскольку доставка и поступление событий могут идти в другом порядке.

Открой [server/consumer.py](../server/consumer.py). Найди `getmany`, `database.insert`, затем `consumer.commit`. Consumer сохраняет валидные записи в `product_events_raw` и координаты отклонённых сообщений в `rejected_events`. После записи он подтверждает Kafka позицию следующего сообщения.

**Задание.** Consumer упал сразу после INSERT и до commit. Что будет после запуска и почему воронка не должна удвоиться?

<details>
<summary>Ответ</summary>

Kafka может снова выдать записи из неподтверждённой пачки. При повторе того же сообщения ключ сортировки ClickHouse сохраняется. Представление `product_events` читает `ReplacingMergeTree` через `FINAL`, поэтому в расчёте остаётся одна запись на этот ключ. Новое открытие с новым UUID остаётся отдельным событием.

</details>

Читать дальше: [Kafka 4.1 — базовые понятия](https://kafka.apache.org/41/getting-started/introduction/), [Apache Kafka — документация](https://kafka.apache.org/documentation/), [aiokafka — код клиента](https://github.com/aio-libs/aiokafka).

## 5. ClickHouse и SQL: почему открытий много, а человек один

Открой [схему ClickHouse](../db/001_product_events.sql) и [расчёт воронки](../server/reports.py). В запросе `ACTIVATION_SQL` каждый блок отвечает на один вопрос:

1. `events` берёт события Mini App до времени расчёта `asOf`.
2. `openings` находит первое наблюдаемое открытие пользователя во всей доступной истории.
3. `cohort` оставляет людей, чьё первое открытие попало в выбранные даты по Москве.
4. `starts` и `progression` ищут следующие этапы по порядку в пределах 7 × 24 часов от открытия.
5. Итоговый `SELECT` считает людей на каждом этапе. Python превращает счётчики в проценты.

**Задание.** Отчёт за 10 декабря. У A первое открытие 9-го, повтор 10-го и старт 10-го. У B первое открытие 10-го, старт 11-го и готовая анкета 12-го. У C первое открытие 10-го, старт 18-го. Какие три счётчика получишь, если считать 20-го и предположить, что событие готовой анкеты подключено?

<details>
<summary>Ответ</summary>

`opened=2`, `started=1`, `completed=1`. A относится к когорте 9-го. B засчитывается после окончания выбранной даты, поскольку его этапы укладываются в окно. C начал слишком поздно. Конверсия от открытия в готовую анкету — 50%.

</details>

В живом интерфейсе `observing` означает, что семидневное окно ещё открыто хотя бы для одного участника. `ready` означает, что окна закрылись по времени. Эти статусы сами по себе не подтверждают полноту сбора. `no_data` означает, что для выбранного периода не нашлось первых наблюдаемых открытий.

Читать дальше: [ClickHouse — ReplacingMergeTree и FINAL](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replacingmergetree), [агрегатные комбинаторы If и OrNull](https://clickhouse.com/docs/reference/functions/aggregate-functions/combinators), [ClickHouse — WITH](https://clickhouse.com/docs/sql-reference/statements/select/with).

## 6. Docker: образ, контейнер, сеть, том

| Понятие | Где это у нас |
| --- | --- |
| Образ | `Dockerfile` собирает Python-код и зависимости. Цель `production` запускает сервис, цель `test` содержит pytest |
| Контейнер | `analytics` и `consumer` стартуют из одного образа, но запускают разные команды |
| Compose | [compose.yaml](../compose.yaml) описывает сервисы, подключения и условия старта |
| Сеть | Из контейнера Analytics адрес Kafka — `kafka:9092`. Внутреннее имя разрешается в сети Compose |
| Порт | Запись `127.0.0.1:15700:15700` публикует порт контейнера на loopback хоста |
| Том | `kafka-data` и `clickhouse-data` хранят данные между перезапусками |
| Bind mount | `clickhouse-init` получает SQL-файл из папки проекта. На Docker Desktop путь должен быть доступен виртуальной машине |

`kafka-init` создаёт топик, `clickhouse-init` накатывает схему. Это одноразовые контейнеры, после успеха для них ожидается `Exited (0)`. Брокер, БД, API и consumer должны продолжать работать.

**Лабораторная.** Запусти отдельный Compose-проект. На Linux с Docker Desktop при проблеме с монтированием возьми копию репозитория в домашней папке. Выполняй команды из корня аналитики.

```bash
export ANALYTICS_PORT=15710
export ANALYTICS_INGESTION_TOKEN="$(python3 -c 'import secrets; print(secrets.token_hex(32))')"
docker compose -p ace-analytics-lab config --quiet
docker compose -p ace-analytics-lab up -d --build --wait
curl -fsS http://127.0.0.1:15710/ping
docker compose -p ace-analytics-lab ps -a
docker compose -p ace-analytics-lab logs --tail 15 analytics consumer
docker compose -p ace-analytics-lab exec -T analytics python -c \
  "import socket; print(socket.gethostbyname('kafka'))"
```

По умолчанию в этой лаборатории удобнее проверять приём через внутренний маршрут и тестовый токен. Для живого сценария Mini App понадобятся тестовый Auth и данные запуска подходящего Telegram-бота. Тесты браузерных маршрутов ниже обходятся без этого.

**Задания по Docker.**

1. Найди в `ps -a`, кто завершился штатно, а кто продолжает работать. Сверь с `depends_on` и `healthcheck`.
2. Останови только consumer. Отправь локальное тестовое событие следующей командой. Что покажет HTTP, что увидишь в БД до и после запуска consumer?

```bash
docker compose -p ace-analytics-lab stop consumer
python3 -c 'import json, uuid; from datetime import datetime, UTC; print(json.dumps(dict(schema_version=1, event_id=str(uuid.uuid4()), event_name="app_opened", actor_id="lab-user", channel="mini_app", occurred_at=datetime.now(UTC).isoformat())))' > /tmp/ace-analytics-lab-event.json
curl -sS -w '\nHTTP %{http_code}\n' http://127.0.0.1:15710/internal/v1/events \
  -H "Authorization: Bearer $ANALYTICS_INGESTION_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @/tmp/ace-analytics-lab-event.json

docker compose -p ace-analytics-lab exec -T clickhouse sh -ec \
  'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database "$CLICKHOUSE_DB" --query "SELECT event_name, count() FROM product_events GROUP BY event_name"'

docker compose -p ace-analytics-lab start consumer
```

Ещё раз выполни SELECT после запуска consumer. Затем отправь **тот же JSON-файл**, чтобы проверить повторную доставку без нового UUID. В конце останови лабораторию через `docker compose -p ace-analytics-lab stop`.

<details>
<summary>Ответ к лабораторной</summary>

API вернёт 202, пока Kafka доступна. Пока worker остановлен, новая запись ещё не видна в ClickHouse. После запуска worker её обработает. Повтор того же JSON может попасть в журнал Kafka снова, но результат запроса к `product_events` по этому событию останется один. `stop` сохраняет контейнеры и тома. Команда `down -v` удаляет именованные тома этого проекта.

</details>

**Ещё три вопроса по Docker.**

1. Ты изменил `server/events.py`. Почему `docker compose restart analytics`
   обычно не подхватит новый код в нашей production-сборке? Что надо пересобрать
   и какие контейнеры пересоздать, если изменилась схема событий?
2. Где работает `127.0.0.1:15710` из лаборатории, а где `kafka:9092`? Почему
   `localhost:9092` из контейнера Analytics укажет в другое место?
3. Назови случай, когда `docker compose ps` показывает рабочий API, но отчёт
   не получает свежие события. Какими двумя командами начнёшь проверку?

Читать дальше: [образы и контейнеры](https://docs.docker.com/learn/content/what-is-a-container/), [сборка в несколько этапов](https://docs.docker.com/build/building/multi-stage/), [сеть Compose](https://docs.docker.com/compose/how-tos/networking/), [порядок старта](https://docs.docker.com/compose/how-tos/startup-order/), [тома](https://docs.docker.com/engine/storage/volumes/).

## 7. Nginx, JWT, Vault и админка

В проде Nginx принимает запросы к Mini App по HTTPS и [проксирует два браузерных маршрута](../deploy/nginx-mini-app-analytics.conf) на Analytics. Сервер админки обращается к Analytics напрямую по Docker-сети. Браузер администратора вызывает маршрут панели `/api/admin/analytics/activation`, дальше панель передаёт пользовательский JWT в Analytics. Analytics обращается к Auth с отдельным сервисным токеном и проверяет актуальную роль пользователя из ответа.

Три вида доступа удобно запомнить по назначению:

| Данные | Куда идут |
| --- | --- |
| Telegram init data и сессия аналитики | Mini App → Analytics для выдачи сессии и отправки событий |
| JWT администратора | Сервер админки → Analytics → Auth для проверки конкретного пользователя |
| Сервисный токен проверки JWT | Analytics → Auth, только для проверки токена версии `ADMIN_V1` |

Секрет проверки JWT настроен через Vault на стороне Auth. Фактические значения не нужны ни фронтенду, ни при чтении репозитория. Для трассировки ответа панели читай `ace-friends-admin-panel/routes/admin.js`, затем `app/admin/activation-report.js` и `client/src/components/activation-funnel.tsx` в том же репозитории.

**Задание.** Объясни разницу между `401` при отсутствии учётных данных, `403` при отсутствии прав, `503` при недоступности зависимости и успешным пустым отчётом.

<details>
<summary>Ответ</summary>

При 401 нужно проверить сессию или токен. При 403 сессия может быть корректной, но роли администратора недостаточно или она отсутствует. При 503 сервис не может выполнить действие из-за конфигурации или внешней зависимости. `200` с `no_data` означает, что SQL успешно выполнился и в периоде нет подходящих первых открытий.

</details>

Читать дальше: [выпуск нашего сервиса](production.md), [Nginx — proxy_pass](https://nginx.org/en/docs/http/ngx_http_proxy_module.html#proxy_pass), [HTTP — коды ответа](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Status), [JWT — RFC 7519](https://www.rfc-editor.org/rfc/rfc7519), [Vault — KV v2](https://developer.hashicorp.com/vault/docs/secrets/kv/kv-v2).

## 8. Pytest и диагностика: проверь понимание на коде

Тесты API с подменой зависимостей работают самостоятельно. Интеграционные тесты используют локальные Kafka и ClickHouse, создают временные базы и топик и удаляют их после проверки.

```bash
docker build --target test -t ace-analytics-lab:test .
docker run --rm ace-analytics-lab:test python -m pytest -q tests/test_browser_api.py
docker run --rm --network ace-analytics-lab_default \
  -e ANALYTICS_TEST_CLICKHOUSE_HOST=clickhouse \
  -e ANALYTICS_TEST_KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
  ace-analytics-lab:test python -m pytest -q
```

Вторая команда с тестами предполагает, что Compose-проект из урока 6 ещё запущен и использует локальный пароль ClickHouse по умолчанию. Если уже остановил лабораторию, подними её снова. Для отдельных уроков удобно выбирать тесты по имени через `pytest -k`.

**Итоговое задание.** Поменяй только в тесте [проверку семидневной границы](../tests/test_reports_integration.py). Добавь человека, у которого старт был вовремя, а завершение произошло на микросекунду после закрытия окна. До запуска запиши ожидаемое изменение счётчиков. После запуска объясни, почему отчёт всё ещё показывает старт.

Если пропало событие, проверяй цепочку по порядку:

| Что видно | Где смотреть дальше |
| --- | --- |
| Нет HTTP-запроса | Точка вызова во фронте, Telegram-контекст, адрес аналитики |
| Сессия возвращает 401 | Проверка init data и срок действия запуска |
| Событие возвращает 202, строки нет | Consumer, топик и подключение к ClickHouse |
| Строка в БД есть, отчёт не изменился | Дата первого открытия, этапы, порядок и 7-дневное окно |
| Расчёт работает, панель возвращает ошибку | Запрос сервера панели, JWT администратора, ответ Auth и формат агрегатов |

Читать дальше: [pytest — фикстуры](https://docs.pytest.org/en/stable/how-to/fixtures.html), [наш сквозной тест](../tests/test_pipeline_integration.py), [граничные тесты расчёта](../tests/test_reports_integration.py).

После прохождения попробуй без шпаргалки объяснить путь одного события, воспроизвести задержку consumer на локальном стенде и рассчитать конверсию вручную. Следующий продуктовый шаг — подключить серверный источник `profile_completed` и проверить конверсию от первого открытия до готовой анкеты.
