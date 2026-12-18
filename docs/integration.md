# Передача на интеграцию

В общем adventure-dev закрепить проверенный SHA в sources.lock.json и собрать notifications из sources/notifications. Добавить сервис во внутреннюю сеть, передать NOTIFY_DATABASE_URL к отдельной БД adventure_notifications и обеспечить доступ к Redpanda. Не публиковать порт и probes. В bootstrap для новых томов создать отдельную БД; для существующих томов создать её недеструктивно через администратора PostgreSQL. Не удалять том. Миграции сервис применяет сам. Запускать одну реплику.

Пример правил (адаптировать имена entrypoint, сети и-provider при включении):

    http:
      routers:
        notifications:
          rule: PathPrefix(`/api/v1/notifications`)
          middlewares: [strip-client-notify-user, auth-verify]
          service: notifications
      middlewares:
        strip-client-notify-user:
          headers:
            customRequestHeaders:
              X-User-ID: ""
      services:
        notifications:
          loadBalancer:
            servers:
              - url: http://notifications:8080

Существующий auth-verify должен передать только X-User-ID из проверенного JWT (authResponseHeaders), а не принять значение клиента. Traefik передаёт WebSocket Upgrade. На общем тестовом стенде зарегистрировать двух синтетических пользователей через personal, повторить сценарии с Bearer и проверить, что заголовок клиента не подменяет идентификатор. Не направлять smoke в боевую среду. Для публикации образа следовать существующему ручному pipeline GHCR команды. Этот файл не меняет adventure-dev.

Events публикует nearby_event, nearby_ping, event_reminder уже с выбранным получателем. Chat публикует chat_message для участников без автора, передавая только event_id/message_id, а не содержимое переписки. Источник хранит стабильный request_id для каждого получателя в своём outbox и повторяет сообщение с тем же ID. Kafka key = recipient_user_id. Интеграционный тест каждой команды: действие в events/chat → одна команда на получателя → правильный inbox → проверка доступности deep link отдельно в исходном сервисе.

Frontend: загрузить inbox REST, передавать возвращённый курсор неизменным, объединять WS и REST по id, перечитывать при reconnect. На этапе A браузеру доступен REST, нативный клиент может передать Bearer при Upgrade. Никаких токенов в query string. HTTP/WS не являются механизмом выдачи доступа к данным события или чата.

Для push frontend регистрирует UUID установки и актуальный Expo-токен; на logout отзывает регистрацию до сброса авторизации. При уходе приложения в фон закрывает WebSocket. Проверка реального телефона отдельно: владелец Expo-проекта настраивает credentials, проверяет сборку на устройстве и подтверждает доставку. Проверка через локальный HTTP-имитатор не является проверкой доставки на телефон.
