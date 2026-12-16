# API для фронтенда

База локально: `http://127.0.0.1:15700`.
Swagger: <http://127.0.0.1:15700/docs> — разделы **browser events** и **browser reports**.

Сервисные Bearer-токены нужны только для `/internal/*`. В браузер их передавать не нужно.
Фронтенд Mini App в этом workspace: `ace-friends-web-app`.

## 1. Получить сессию до регистрации

```http
POST /api/v1/telegram/analytics/session
X-Telegram-Init-Data: <исходная строка window.Telegram.WebApp.initData>
```

Тело не нужно. Заголовок — исходная query string Telegram, не `initDataUnsafe` и не
JSON-объект. На фронте уже есть `getInitDataHeader()` в
`src/shared/api/initDataSource.ts`, который возвращает эту строку.

Аналитика проверяет свежесть запуска (до 5 минут, до 30 секунд допустимого опережения
часов) и отправляет **эту же строку** в существующий `POST /telegram/verify` Auth.
Идентификатор человека извлекается только после успешной проверки подписи Auth.
Аккаунт ACE и анкета для этого не нужны.

Ответ `200`:

```json
{
  "session_token": "opaque-signed-token",
  "issued_at": "2026-12-14T12:00:00Z",
  "expires_at": "2026-12-14T14:00:00Z"
}
```

Сессия действительна 2 часа и содержит проверенную Telegram-идентичность. Это
индивидуальная сессия аналитики, а не сервисный ключ и не авторизация для профиля.
Держать её в памяти текущего запуска, не писать в логи. Получать сразу при запуске
Mini App, пока init data свежая. После истечения требуется новый запуск Telegram
Mini App с актуальной init data. Обновление сессии в фоне в этой версии отсутствует.

## 2. Отправить событие

```http
POST /api/v1/events
Content-Type: application/json
X-Analytics-Session: <session_token из предыдущего ответа>
```

```json
{
  "event_id": "0d75e619-9751-4b1a-ae93-0ab1774d9a21",
  "event_name": "app_opened",
  "elapsed_ms": 0
}
```

Разрешены `app_opened` и `onboarding_started`. `elapsed_ms` — целое число миллисекунд
от локального момента получения сессии, измеренное монотонными часами `performance.now()`.
Сервер восстанавливает время по моменту выдачи сессии и этому смещению. Время
отправки запроса не заменяет время события. Допустим диапазон `0 <= elapsed_ms < 7200000`;
время, опережающее серверные часы, отклоняется с `422`.

`actor_id`, `channel`, `occurred_at`, `schema_version` передавать не надо: их задаёт
сервер. Попытка передать их или событие `profile_completed` даёт `422`.
Внутренний `actor_id` для Telegram — `tg_<telegram_id>`, канал — `mini_app`.
Бэкенд, отправляющий `profile_completed`, должен использовать тот же `actor_id`.

Ответ `202 {"event_id":"…"}` подтверждает Kafka. Отчёт обновится после обработки consumer.
На каждый реальный новый запуск/начало регистрации — новый UUID. При повторе доставки
сохранять UUID, `elapsed_ms`, имя события **и исходную сессию**. Не пересчитывать
смещение и не переносить повтор события в новую сессию.

Пример вызовов из браузера:

```ts
const base = 'http://127.0.0.1:15700';
const response = await fetch(`${base}/api/v1/telegram/analytics/session`, {
  method: 'POST',
  headers: { 'X-Telegram-Init-Data': getInitDataHeader() ?? '' },
});
if (!response.ok) throw new Error(`Analytics session: ${response.status}`);
const session = await response.json();
const startedAt = performance.now();

function makeEvent(event_name: 'app_opened' | 'onboarding_started') {
  return {
    event_id: crypto.randomUUID(),
    event_name,
    elapsed_ms: Math.floor(performance.now() - startedAt),
  };
}

async function sendEvent(event: ReturnType<typeof makeEvent>) {
  const result = await fetch(`${base}/api/v1/events`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Analytics-Session': session.session_token,
    },
    body: JSON.stringify(event),
  });
  if (!result.ok) throw new Error(`Analytics event: ${result.status}`);
}

// При повторе запроса использовать тот же объект opened.
const opened = makeEvent('app_opened');
await sendEvent(opened);
// При первом показе онбординга:
// const onboarding = makeEvent('onboarding_started');
// await sendEvent(onboarding);
```

Это пример транспорта. В продукте ошибки аналитики обрабатывать в фоне: они не
должны блокировать открытие приложения, регистрацию или сохранение анкеты.

`profile_completed` подтверждает сервис, который сохраняет завершённую анкету,
через `POST /internal/v1/events`. Клиентское сообщение не подтверждает сохранение.
Подключение отправителя в Dating/Auth — отдельная интеграция владельца бэкенда;
в рамках этого изменения их исходники и обработчики не менялись.

## 3. Получить отчёт администратору

```http
GET /api/v1/reports/activation?from=2026-12-01&to=2026-12-14
X-Access-Token: <обычный access JWT администратора>
X-Token-Version: ADMIN_V1
```

Аналитика отправляет JWT в существующий `POST /jwt/verify` Auth с серверным сервисным
ключом. Затем проверяет назначение токена `ACCESS`, версию `ADMIN_V1`, срок действия,
положительный `user_id` и роль `user_role = 3`. Декодирование JWT без проверки подписи
не используется для выдачи доступа. Пользовательская версия, роль 0/1/2 и refresh-токен
не дают доступа к отчёту.

Сервисные `ANALYTICS_REPORT_TOKEN` и `ANALYTICS_AUTH_SERVICE_TOKEN` браузеру не нужны.
Формат ответа, даты, конверсии, статусы `no_data` / `observing` / `ready` и методика
совпадают с [контрактом отчёта](activation-api.md#отчёт).

Пример браузерного запроса:

```ts
const query = new URLSearchParams({ from: '2026-12-01', to: '2026-12-14' });
const response = await fetch(`${base}/api/v1/reports/activation?${query}`, {
  headers: {
    'X-Access-Token': adminAccessToken,
    'X-Token-Version': 'ADMIN_V1',
  },
});
if (!response.ok) throw new Error(`Activation report: ${response.status}`);
const report = await response.json();
```

Публичный API читает JWT из указанных заголовков, а не из cookies. Если приложение
держит JWT только в HttpOnly-cookie, его сервер должен передать пользовательскую
сессию/сделать прокси-вызов; извлекать HttpOnly-cookie из JavaScript не нужно.

## Ошибки

| HTTP | Значение |
| --- | --- |
| `401` | Нет/неверна/истекла Telegram init data, сессия аналитики или JWT |
| `403` | Нужна версия и роль администратора |
| `422` | Неверное тело, период или смещение времени; запрещённое клиентское событие |
| `503` | Маршрут выключен конфигурацией либо недоступны Auth, Kafka или ClickHouse |

## Серверная конфигурация и CORS

- `ANALYTICS_AUTH_API_URL` — базовый URL Auth, например `http://host.docker.internal:15100`
  для локального Docker Desktop. К нему добавляются `/telegram/verify` и `/jwt/verify`.
- `ANALYTICS_AUTH_SERVICE_TOKEN` — согласованный сервисный токен для `/jwt/verify`.
  Держится только на сервере аналитики.
- `ANALYTICS_SESSION_SECRET` — случайный серверный секрет от 32 символов для подписания
  индивидуальных сессий. Изменение секрета делает существующие сессии недействительными.
- `ANALYTICS_CORS_ORIGINS` — JSON-массив точных origins браузерных приложений. По умолчанию
  пустой: междоменные запросы не разрешены. Для локального запуска указать origin
  фронтенда, включая схему и порт. Cookies между origins не используются.

В Swagger поля `X-Telegram-Init-Data`, `X-Analytics-Session`, `X-Access-Token` и
`X-Token-Version` вводятся в параметрах соответствующего публичного эндпоинта.
Кнопка **Authorize** с `IngestionToken`/`ReportToken` нужна только для внутренних маршрутов.

Тесты проверяют пользовательские маршруты, подмену идентичности/подписи/времени,
истечение сессий, неверные роли, отказы Auth и поток публичные события → Kafka →
consumer → ClickHouse → отчёт администратора в отдельной временной базе. В полном
тесте транспорт Auth подменяется; реальные JWT отдельно проверены на локальном Auth.
