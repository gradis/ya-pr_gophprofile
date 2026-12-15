# GophProfile

Сервис аватарок на Go и Chi. Основан на шаблоне Яндекс Практикума. Запуск из корня проекта в Docker Compose v2 или новее.

```sh
docker compose up -d --build
python3 scripts/check.py
```

Откройте http://localhost:18080 для загрузки, предпросмотра, просмотра галереи и удаления. Введите email или идентификатор пользователя. Сквозная проверка ждёт старта компонентов, создаёт временного пользователя с уникальным идентификатором, сверяет оригинал и обе миниатюры, проверяет права и удаляет запись. Для остановки выполните `docker compose down`. Именованные тома сохранятся.

## API

```sh
base=http://localhost:18080/api/v1
curl -H 'X-User-ID: demo' -F file=@photo.png "$base/avatars"
curl "$base/users/demo/avatars"
curl "$base/users/demo/avatar" -o current.png
curl "$base/avatars/$id/metadata"
curl "$base/avatars/$id?size=100x100" -o thumb.jpg
curl -X DELETE -H 'X-User-ID: demo' "$base/avatars/$id"
```

Подставьте в id UUID из ответа на загрузку. GET /avatars/{id} возвращает оригинал либо JPEG при size=100x100 или 300x300. Допускаются PNG, WebP и JPEG до 10 МиБ и 16 млн пикселей. GET /users/{user}/avatar отдаёт последнюю аватарку или SVG-заглушку. DELETE по этому пути удаляет последнюю аватарку. GET /health проверяет PostgreSQL, доступ к бакету и состояние подключения RabbitMQ.

## Обработка и хранение

Сервер сохраняет оригинал в S3 и метаданные в PostgreSQL. Миграция из internal/avatar/migrations применяется при старте под блокировкой. Строки processing и deleting служат очередью публикации. Сервер резервирует работу через SKIP LOCKED и отправляет UUID через durable direct exchange avatars с подтверждением. При сбое интервал повторной публикации растёт от 4 секунд до 5 минут. Worker блокирует строку, сверяет актуальное состояние, обрезает центральный квадрат и пишет JPEG по фиксированным ключам либо удаляет все три объекта. Повторные сообщения для completed и deleted ничего не меняют. Сбой БД после загрузки оригинала может оставить объект без строки.

## Конфигурация и проверки

В Compose задаются PORT, DB_PASS, MQ_PASS и S3_PASS. По умолчанию используются демонстрационные значения для локального запуска с доступом через loopback. MinIO предоставлен сборкой сообщества pgsty с фиксированным digest. За пределами Compose нужны DATABASE_URL, AMQP_URL, S3_HOST, S3_USER, S3_PASS и при необходимости S3_TLS=true. Клиентский X-User-ID предназначен для учебного окружения. В реальной сети его должен устанавливать доверенный шлюз после аутентификации. Чтение публичное.

```sh
go vet ./...
go test -race -count=1 -coverprofile=tests.out ./...
go tool cover -func=tests.out
```

## Спринт 12. Наблюдаемость

```sh
docker compose -f compose.yaml -f compose.monitor.yaml up -d --build
curl -fsS --retry 30 --retry-all-errors --retry-delay 2 http://127.0.0.1:13100/ready
python3 scripts/observe.py
docker compose -f compose.yaml -f compose.monitor.yaml down
```

Скрипт загружает тестовое изображение, проверяет API, сопоставляет след в Jaeger с логами API и воркера в Loki, проверяет счётчик загрузок, правила и дашборд.

- Grafana на http://localhost:13000/d/gophprofile, локальный вход admin и devgrafana (переменная GF_PASSWORD). Десять панелей показывают интенсивность и ошибки HTTP, задержку p95, загрузки, хранение оригиналов, очередь, БД, ресурсы и потери логов.
- Prometheus на http://localhost:19090 опрашивает /metrics каждые 5 секунд. В метках используются шаблоны маршрутов без идентификаторов пользователей.
- Jaeger на http://localhost:16686 принимает OTLP через OTEL_EXPORTER_OTLP_ENDPOINT. X-Trace-ID ответа соответствует цепочке HTTP, SQL, S3, публикации и обработки сообщения. Контекст W3C хранится в PostgreSQL вместе с заданием и передаётся в заголовке AMQP.
- В Grafana Explore выберите Loki и запрос `{service=~"avatar-.+"} | json | level="ERROR"`. JSON выводится через slog в stdout и асинхронно копируется в LOKI_URL. При недоступности Loki возможна потеря копий. Уровень задаётся LOG_LEVEL.
- Alertmanager на http://localhost:19093 принимает локальные предупреждения о недоступности API, более 10% ошибок 5xx и p95 выше 5 секунд. Внешняя отправка не настроена.
