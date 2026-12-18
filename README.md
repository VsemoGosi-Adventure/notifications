# Авантюра · notifications

Сервис получает адресные команды из Kafka/Redpanda, хранит inbox в отдельной БД PostgreSQL и отправляет новые записи активным WebSocket-клиентам получателя. В локальном Compose порты HTTP 18084 и Kafka 19092 доступны только на 127.0.0.1. В общей сборке HTTP доступен только через Traefik, который заменяет X-User-ID результатом проверки JWT в personal. Прямые обращения к порту на общей сети допустимы только для доверенного шлюза. См. [передача на интеграцию](docs/integration.md).

## С чистого клона на Windows

Требования: Git, Go 1.26.1 (или совместимый патч), Docker Desktop с Compose v2.

    git clone https://github.com/VsemoGosi-Adventure/notifications.git
    cd notifications
    go test ./...
    go vet ./...
    go build ./...
    docker compose up -d --build
    go run ./cmd/smoke
    go run ./cmd/publish
    docker compose down

В рабочей ветке команды выполняются после применения патча. Можно вместо двух команд запуска выполнить .\smoke.ps1 или с уже поднятым Compose .\smoke.ps1 -NoCompose. Обычный docker compose down сохраняет тома. Fixture для ручной публикации имеет стабильные ID специально для проверки повторов; smoke для каждого запуска создаёт новые синтетические ID. Smoke проверяет два WS одного пользователя, REST, чужой 404, отметку чтения, конфликтующий дубль и курсор после вставки. Локальное обращение из PowerShell:

    $h = @{ 'X-User-ID' = 'f59e5f88-8dc0-4bfc-b323-d45e69d9d816' }
    Invoke-RestMethod http://127.0.0.1:18084/api/v1/notifications -Headers $h

## HTTP и WS

Префикс защищённых путей: /api/v1/notifications. X-User-ID обязателен, отсутствующий или неверный даёт 401. Ошибка: {"error":{"code":"invalid_request","message":"..."}}. Все даты UTC.

| Запрос | Параметры / результат |
|---|---|
| GET /healthz | 200 status ok |
| GET /readyz | 200 status ready после миграций и ping БД; 503 not_ready при ошибке БД; не зависит от Kafka |
| GET /api/v1/notifications | limit 1..100, default 20; unread_only true/false; cursor; ответ items и next_cursor |
| GET /api/v1/notifications/unread-count | 200 с unread_count |
| PATCH /api/v1/notifications/{id}/read | пустое тело; 200 объект уведомления; 404 для чужого/несуществующего; read_at не меняется в повторах |
| GET /api/v1/notifications/ws | 101 WebSocket, затем notification.created с полем notification; ping/pong и максимальный срок соединения 10m |

Неверные параметры дают 400, курсор имеет собственный код invalid_cursor. Объект: id, type, title, body, payload, is_read, read_at, created_at. Порядок created_at DESC, id DESC. Использовать курсор с теми же фильтрами. Origin при наличии должен быть в NOTIFY_WS_ALLOWED_ORIGINS. Одна реплика; если сокет отключился, клиент восполняет историю через REST и исключает дубли по id.

## Kafka v1

Топик notifications.requested.v1, группа notifications-v1. [Пример команды](fixtures/nearby_ping.json), key = recipient_user_id, UUID. Размер до 16 КиБ, заголовок 120 и тело 500 символов. Формат RFC3339, схема 1. У всех payload есть event_id; nearby_ping добавляет ping_id, event_reminder starts_at, chat_message message_id. Первые три типа имеют source events; chat_message source chat. Неизвестные дополнения не пересылаются. Источник выбирает ровно одного получателя на команду, для повтора использует тот же request_id.

Kafka offset коммитится после фиксации PostgreSQL. Недоступность БД оставляет offset неподтверждённым, повторяется с backoff. Совпадающие (source,request_id) не создают новую запись; конфликт содержимого сохраняет первую запись и фиксируется в журнале. Постоянно невалидные команды логируются по координатам и подтверждаются, отдельной DLQ в MVP нет. Kafka payload, JWT и push-токены не выводятся. Гарантия доставки ровно один раз на экран не заявляется.

Конфигурация в [.env.example](.env.example). Для production не использовать пароли Compose. Goose применяет встроенные SQL-миграции до готовности.

## Этап B: устройства и Expo

- PUT /api/v1/notifications/devices/{installation_id}: UUID установки, JSON {"platform":"ios","expo_push_token":"ExpoPushToken[example]"}. Ответ 204; активный токен другой установки или пользователя даёт 409 push_token_already_registered.
- DELETE /api/v1/notifications/devices/{installation_id}: пустое тело, ответ 204 даже при повторе или неизвестной установке. При logout мобильный клиент вызывает DELETE до сброса авторизации. При повторном входе регистрирует актуальный токен той же установки.
- В активном приложении держать WS, при уходе в фон закрывать. Если хотя бы один сокет принял пакет, push не ставится. Иначе создаются задачи для активных устройств. Inbox хранится даже при сбое провайдера.
- NOTIFY_PUSH_MODE по умолчанию disabled: ни одного запроса к Expo. Для реальной доставки задать expo и при необходимости NOTIFY_EXPO_ACCESS_TOKEN через секрет среды. Тесты подставляют HTTP-имитатор, токен для тестов синтетический.
- Expo ticket означает, что Expo принял отправление. Проверка receipt начинается через 15 минут; после ticket повторяется получение receipt, а не отправка push. Receipt ok — принят платформой, а не прочитан на устройстве. После 23 часов без результата задача закрывается ошибкой. Сетевые ошибки, 429/5xx повторяются с backoff и jitter; DeviceNotRegistered деактивирует только соответствующее поколение токена. Хранение lease позволяет продолжить после падения. Возможны повторные доставки при падении до записи ticket; клиент полагается на notification_id.
- Проверка тестового провайдера с настоящим PostgreSQL: задать NOTIFY_TEST_DATABASE_URL для локальной роли PostgreSQL с правом CREATEDB (тест создаёт и удаляет собственную временную БД) и запустить go test -count=1 -tags=integration ./internal/push. Тесты физического устройства требуют конфигурации Expo и выполняются отдельно владельцем Expo-проекта.
