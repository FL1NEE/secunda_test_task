# Асинхронный сервис процессинга платежей - Тестовое задание Secunda

Микросервис для асинхронной обработки платежей: приём платежа по HTTP,
публикация события через **Outbox pattern**, обработка эмулированным
платёжным шлюзом в отдельном consumer'е и уведомление клиента через
webhook с retry и Dead Letter Queue.

## Стек

- FastAPI + Pydantic v2
- SQLAlchemy 2.0 (async, asyncpg)
- PostgreSQL 16
- RabbitMQ (FastStream)
- Alembic
- Docker / docker-compose

## Архитектура

```
POST /api/v1/payments
        │
        ▼
  ┌───────────┐   одна транзакция    ┌────────────┐
  │ payments  │ ───────────────────► │   outbox   │
  └───────────┘                      └────────────┘
                                            │
                                  outbox relay (polling,
                                  фоновая задача в api)
                                            │
                                            ▼
                              exchange "payments" ──► queue "payments.new"
                                                              │
                                                              ▼
                                                        consumer (worker)
                                                     - эмуляция шлюза (2-5с,
                                                       90% success/10% fail)
                                                     - обновление payments.status
                                                     - отправка webhook (retry)
                                                              │
                                        успех/провал webhook  │
                              retry (2s/4s/8s, exp. backoff)◄─┘ (при исключении)
                                            │
                                  3 неудачные попытки
                                            ▼
                                queue "payments.new.dlq"
```

### Outbox pattern

Создание платежа и запись события в таблицу `outbox` происходят в одной
БД-транзакции (`app/services/payment_service.py`). Отдельная фоновая
задача (`app/services/outbox.py`), запущенная внутри API-процесса,
опрашивает таблицу `outbox` и публикует необработанные события в
RabbitMQ, помечая их `published`. Если процесс упадёт между коммитом в БД
и публикацией — событие останется `pending` и будет опубликовано повторно
при следующем опросе. Это гарантирует **at-least-once** доставку события
без распределённых транзакций.

### Идемпотентность

- Обязательный заголовок `Idempotency-Key` на создание платежа.
- Колонка `idempotency_key` в `payments` имеет уникальный индекс.
- Если платёж с таким ключом уже существует **и тело запроса совпадает**
  с исходным — возвращается существующий платёж вместо создания дубликата
  (в т.ч. при гонке параллельных запросов — обрабатывается `IntegrityError`
  от уникального индекса).
- Если тот же `Idempotency-Key` используется с **другим** телом запроса
  (другая сумма/валюта/webhook_url/...) — это трактуется как ошибка
  клиента, а не как новый запрос: возвращается `409 Conflict`, а не тихая
  подмена данных на старые.
- Consumer идемпотентен по обработке: строка платежа блокируется
  (`SELECT ... FOR UPDATE`) на время обработки, поэтому повторная доставка
  одного и того же сообщения (at-least-once от RabbitMQ) не может дважды
  прогнать эмуляцию шлюза — если платёж уже в терминальном статусе
  (`succeeded`/`failed`), повторяется только отправка webhook.

### Retry и Dead Letter Queue

- **Webhook delivery**: до `WEBHOOK_MAX_ATTEMPTS` (по умолчанию 3) попыток
  с экспоненциальной задержкой (`tenacity`) — но только при таймаутах,
  сетевых ошибках и 5xx. Ответ 4xx означает, что получатель отклонил сам
  запрос (неверный payload/URL), retry тут не поможет — повторов не будет.
- Все публикуемые сообщения (outbox → `payments.new`, retry, DLQ) идут с
  `persist=True`, чтобы пережить рестарт RabbitMQ вместе с durable-очередями.
- **Message-level retry**: если обработка сообщения из `payments.new`
  завершилась исключением (включая исчерпанные попытки webhook), consumer
  публикует сообщение в одну из очередей `payments.retry.{1,2,3}` с TTL
  2с/4с/8с. Каждая retry-очередь настроена с `x-dead-letter-exchange`,
  указывающим обратно на основной exchange — по истечении TTL сообщение
  автоматически возвращается в `payments.new`.
- После `MAX_DELIVERY_ATTEMPTS` (по умолчанию 3) неудачных попыток
  сообщение публикуется в `payments.new.dlq` и больше не обрабатывается
  автоматически.

### Аутентификация

Все эндпоинты `/api/v1/payments/*` требуют заголовок `X-API-Key`,
значение сверяется со статическим ключом из переменной окружения
`API_KEY`.

## Запуск

```bash
cp .env.example .env      # при необходимости поменяйте API_KEY
docker compose up --build
```

Поднимутся: `postgres`, `rabbitmq`, одноразовый `migrate` (применяет
Alembic-миграции), `api` (порт 8000) и `worker` (consumer).

RabbitMQ management UI: http://localhost:15672 (guest/guest).
Swagger UI: http://localhost:8000/docs.

## Примеры запросов

### Создание платежа

```bash
curl -X POST http://localhost:8000/api/v1/payments \
  -H "X-API-Key: supersecret-api-key" \
  -H "Idempotency-Key: 8f14e45f-ceea-4c3d-9b1a-111111111111" \
  -H "Content-Type: application/json" \
  -d '{
        "amount": "1500.00",
        "currency": "RUB",
        "description": "Order #42",
        "metadata": {"order_id": 42},
        "webhook_url": "https://example.com/webhooks/payments"
      }'
```

Ответ `202 Accepted`:

```json
{
  "payment_id": "b6e5d6c2-...",
  "status": "pending",
  "created_at": "2026-08-17T12:00:00Z"
}
```

Повторный запрос с тем же `Idempotency-Key` вернёт тот же `payment_id`
без создания нового платежа.

### Получение информации о платеже

```bash
curl http://localhost:8000/api/v1/payments/b6e5d6c2-... \
  -H "X-API-Key: supersecret-api-key"
```

```json
{
  "payment_id": "b6e5d6c2-...",
  "amount": "1500.00",
  "currency": "RUB",
  "description": "Order #42",
  "metadata": {"order_id": 42},
  "status": "succeeded",
  "idempotency_key": "8f14e45f-ceea-4c3d-9b1a-111111111111",
  "webhook_url": "https://example.com/webhooks/payments",
  "created_at": "2026-08-17T12:00:00Z",
  "processed_at": "2026-08-17T12:00:03Z"
}
```

## Локальная разработка без Docker

```bash
python -m venv .venv
.venv/Scripts/activate         # Windows
pip install -r requirements.txt

# требуются локальные postgres и rabbitmq (см. docker-compose.yml)
alembic upgrade head
uvicorn app.main:app --reload

# в отдельном терминале
faststream run app.consumer:app
```

## Почему так, а не иначе

**Outbox в одной транзакции с платежом, а не прямая публикация в очередь
из API-хендлера.** Если публиковать в RabbitMQ отдельным вызовом после
коммита платежа — между этими двумя шагами процесс может упасть (краш,
рестарт), и платёж останется в БД без единого шанса получить webhook.
Транзакция гарантирует: платёж и событие коммитятся вместе или не
коммитятся вовсе. Публикация в брокер — отдельный шаг (фоновый polling),
который просто вычитывает `pending`-события и умеет повторить попытку.

**Идемпотентность в двух разных местах, а не в одном.** `Idempotency-Key`
на API защищает от повторных HTTP-запросов клиента (двойной клик, ретрай
по таймауту). Лок на строке платежа в consumer'е защищает от другого
источника дублей — повторной доставки того же сообщения самим RabbitMQ
(это часть контракта at-least-once, а не баг). Разные причины дублей —
разная защита.

**Retry-очереди с TTL + dead-letter-exchange вместо `nack(requeue=True)`.**
Обычный `nack` с requeue вернёт сообщение в очередь мгновенно — если
ошибка временная (например, недоступен webhook получателя), моментальный
повтор её не переживёт, просто получится busy-loop. RabbitMQ сам по себе
не умеет "отложить" сообщение на N секунд, а плагин delayed-message
не входит в стандартный образ — поэтому задержка сделана через очередь
с `x-message-ttl`, которая по истечении TTL сама dead-letter'ит сообщение
обратно в рабочую очередь. TTL растёт по степени двойки (2с/4с/8с) — это
и есть exponential backoff.

**`no_ack=True` + ручной `message.ack()` в consumer'е.** По умолчанию
FastStream сам ack'ает сообщение при успехе и nack'ает при исключении.
Это не подходит: при ошибке нужно самому решить — публиковать в
retry-очередь или сразу в DLQ, в зависимости от счётчика попыток в
заголовке `x-retry-count`. Поэтому ack взят под ручное управление.

**Webhook retry фильтрует 4xx от 5xx.** 5xx и сетевые ошибки — временные,
повтор может помочь. 4xx означает, что получатель отклонил сам запрос
(например, неправильный payload или URL) — повтор того же запроса даст
тот же результат, поэтому в этом случае retry не запускается.

## Структура проекта

```
app/
  main.py                 FastAPI-приложение, lifespan, health-check
  consumer.py              FastStream-приложение (consumer)
  config.py                Настройки (pydantic-settings)
  database.py               Async SQLAlchemy engine/session
  models.py                 ORM-модели: Payment, OutboxEvent
  schemas.py                 Pydantic-схемы запросов/ответов
  security.py                Проверка X-API-Key
  broker.py                   Топология RabbitMQ (exchanges/queues/DLQ)
  api/payments.py              Эндпоинты POST/GET /api/v1/payments
  services/payment_service.py   Создание платежа + outbox в одной транзакции
  services/outbox.py             Outbox relay (фоновый polling)
  services/payment_processor.py   Бизнес-логика consumer'а (эмуляция шлюза)
  services/webhook.py              Отправка webhook с retry
alembic/                          Миграции
docker-compose.yml
Dockerfile
```