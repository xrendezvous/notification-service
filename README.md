## 1. Компоненти та структура проєкту

| Файл | Призначення |
|---|---|
| `api.py` | HTTP API, валідація, ідемпотентність, створення сповіщень і читання статусів |
| `publisher.py` | Публікація подій outbox у RabbitMQ |
| `worker.py` | Емуляція доставки, повторні спроби, координація обробки та підтвердження повідомлень |
| `schema.sql` | Таблиці, обмеження та індекси PostgreSQL |
| `docker-compose.yml` | Сервіси, ресурси, змінні середовища та перевірки доступності |
| `Dockerfile` | Побудова образу застосування |
| `requirements.txt` | Python-залежності контейнерів |
| `nginx.conf` | Проксіювання та балансування запитів між API |
| `load.js` | Сценарій HTTP-навантаження k6 |
| `scripts/smoke.py` | Функціональні перевірки та наскрізна перевірка доставки |
| `scripts/bench.py` | Автоматизовані навантажувальні експерименти |
| `scripts/fault_test.py` | Експеримент із примусовою зупинкою API та воркера |
| `results/` | Збережені результати перевірок |

Клієнтські статуси сповіщення:
- `queued` — сповіщення прийняте, обробка ще не завершена;
- `sent` — емуляція доставки завершилася успішно;
- `failed` — спроби доставки вичерпано.

HTTP 202 означає приймання та збереження завдання. Це не підтвердження завершеної доставки.

## 2. Підготовка та запуск

### 2.1. Перевірка інструментів і конфігурації

```cmd
docker version
docker compose version
python --version
docker compose config --quiet
```

Якщо `docker compose config --quiet` не вивів помилок, конфігурація успішно пройшла перевірку.
Перегляд повної конфігурації після підстановки змінних:

```cmd
docker compose config
```

### 2.2. Python-залежності

Залежності з `requirements.txt` встановлюються всередині Docker-образу під час його побудови.
Для запуску `scripts/smoke.py`, `scripts/bench.py` та `scripts/fault_test.py` на основному комп’ютері окреме 
встановлення FastAPI, asyncpg або aio-pika не потрібне, бо ці скрипти використовують стандартну бібліотеку Python.
За бажанням можна створити локальне віртуальне середовище:

```cmd
python -m venv .venv
call .venv\Scripts\activate.bat
```

### 2.3. Запуск основного стенду

Запуск з двома API та двома воркерами:

```cmd
docker compose up -d --build --wait --wait-timeout 180 --scale api=2 --scale worker=2
```

Перевірка стану контейнерів:

```cmd
docker compose ps
```

Перевірка залежностей усередині контейнера API:

```cmd
docker compose exec -T api python -m pip check
```

Перевірка імпорту основних бібліотек:

```cmd
docker compose exec -T api python -c "import fastapi, uvicorn, pydantic, asyncpg, aio_pika, uvloop, httptools; print('IMPORTS OK')"
```

Очікувані результати:

```text
No broken requirements found.
IMPORTS OK
```

## 3. Доступ до сервісів і журнали

### 3.1. Перевірка API

```cmd
curl.exe -i http://127.0.0.1:8080/health
```

Очікується:

- HTTP 200;
- заголовок `X-API-Instance`;
- JSON зі значенням `"status": "ok"`.


### 3.2. Перегляд журналів

Останні повідомлення основних компонентів:

```cmd
docker compose logs --tail 100 api publisher worker nginx
```

Журнали за останні п’ять хвилин із часовими позначками:

```cmd
docker compose logs --since 5m --timestamps --tail 200 api publisher worker nginx
```

Спостереження за publisher:

```cmd
docker compose logs -f publisher
```

Спостереження за воркерами:

```cmd
docker compose logs -f worker
```

## 4. Створення сповіщень та ідемпотентність

### 4.1. Створення нового сповіщення

Для кожного нового виконання перевірки сформувати новий ключ:

```cmd
set "DEMO_KEY=demo-%RANDOM%-%RANDOM%"
echo %DEMO_KEY%
```

Надіслати запит:

```cmd
curl.exe -i -X POST http://127.0.0.1:8080/notifications -H "Content-Type: application/json" -H "Idempotency-Key: %DEMO_KEY%" -d "{\"user_id\":\"user-1\",\"channel\":\"email\",\"message\":\"Hello from notification service\"}"
```

Очікується HTTP 202, ідентифікатор `id` і `replayed: false`.

### 4.2. Повторення того самого запиту

Повторити запит без зміни ключа та JSON:

```cmd
curl.exe -i -X POST http://127.0.0.1:8080/notifications -H "Content-Type: application/json" -H "Idempotency-Key: %DEMO_KEY%" -d "{\"user_id\":\"user-1\",\"channel\":\"email\",\"message\":\"Hello from notification service\"}"
```

Очікується:

- HTTP 202;
- той самий `id`;
- `replayed: true`.

Статус може вже змінитися з `queued` на `sent`, оскільки воркер працює асинхронно.

### 4.3. Той самий ключ з іншим повідомленням

```cmd
curl.exe -i -X POST http://127.0.0.1:8080/notifications -H "Content-Type: application/json" -H "Idempotency-Key: %DEMO_KEY%" -d "{\"user_id\":\"user-1\",\"channel\":\"email\",\"message\":\"Different message\"}"
```

Очікується HTTP 409 Conflict.

### 4.4. Отримання статусу

Підставити фактичний UUID із відповіді POST:

```cmd
set "NID=сюди-встав-UUID"
curl.exe -i http://127.0.0.1:8080/notifications/%NID%
```

У відповіді доступні статус, кількість спроб, остання помилка та часові позначки.

### 4.5. Автоматична функціональна перевірка

```cmd
python scripts\smoke.py
```

Скрипт перевіряє:
- конкурентне створення з однаковим ключем;
- повернення одного ID;
- конфлікт ключа з іншим вмістом;
- валідацію запитів;
- отримання сповіщення;
- HTTP 404 для невідомого UUID;
- завершення наскрізного сценарію через publisher і воркери.

Результат зберігається в:

```text
results\smoke.json
```
Новий запуск перезаписує цей файл. Якщо попередній результат використовується у звіті, його потрібно попередньо 
зберегти окремо.

## 5. Перевірка PostgreSQL, outbox і черг

### 5.1. Останні сповіщення

```cmd
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT id, idempotency_key, channel, status, attempts, created_at, completed_at FROM notifications ORDER BY created_at DESC LIMIT 10;"
```

### 5.2. Останні події outbox

```cmd
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT id, notification_id, attempt_no, channel, publish_attempts, available_at, published_at, last_error FROM outbox ORDER BY id DESC LIMIT 10;"
```

`attempt_no` — номер спроби доставки, для якої створено подію.

`publish_attempts` — кількість спроб публікації цієї події в RabbitMQ.

Це різні лічильники.

### 5.3. Перевірка початкової події та повторних спроб

Виконувати в тому самому cmd, де задано `DEMO_KEY`:

```cmd
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT n.id, n.idempotency_key, count(o.id) FILTER (WHERE o.attempt_no = 1) AS initial_events, count(o.id) FILTER (WHERE o.attempt_no > 1) AS retry_events, count(o.id) AS total_events FROM notifications n LEFT JOIN outbox o ON o.notification_id = n.id WHERE n.idempotency_key = '%DEMO_KEY%' GROUP BY n.id, n.idempotency_key;"
```

Очікується один рядок сповіщення та `initial_events = 1`.

`total_events` може бути більшим за один: для повторних спроб доставки створюються додаткові outbox-події. Це не означає повторного створення самого сповіщення.

### 5.4. Стани сповіщень

```cmd
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT status, count(*) FROM notifications GROUP BY status ORDER BY status;"
```

### 5.5. Черги RabbitMQ

```cmd
docker compose exec -T rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
```

Основні поля:

- `messages_ready` — повідомлення, що очікують передавання споживачам;
- `messages_unacknowledged` — передані повідомлення, для яких ще не отримано ACK;
- `consumers` — кількість підписаних споживачів.

За запущених воркерів порожні черги після завершення обробки є нормальним результатом.

## 6. Перевірка роботи при зупиненому publisher

### 6.1. Створити окремий каталог доказів

```cmd
set "OUTBOX_KEY=outbox-test-%RANDOM%-%RANDOM%"
set "CHECK_DIR=results\%OUTBOX_KEY%"
mkdir "%CHECK_DIR%"
echo %OUTBOX_KEY%
```

Новий ключ потрібний, щоб запит створив нове сповіщення, а не повернув результат попереднього запуску.

### 6.2. Зупинити лише publisher

```cmd
docker compose stop publisher > "%CHECK_DIR%\publisher-stop.txt" 2>&1
docker compose ps -a publisher > "%CHECK_DIR%\publisher-state-before.txt" 2>&1
type "%CHECK_DIR%\publisher-state-before.txt"
```

У виводі publisher має бути зупинений. API, PostgreSQL, RabbitMQ та воркери залишаються запущеними.

### 6.3. Створити нове сповіщення

```cmd
curl.exe -sS -i -X POST http://127.0.0.1:8080/notifications -H "Content-Type: application/json" -H "Idempotency-Key: %OUTBOX_KEY%" -d "{\"user_id\":\"user-2\",\"channel\":\"sms\",\"message\":\"Publisher is temporarily stopped\"}" > "%CHECK_DIR%\post.txt" 2>&1
type "%CHECK_DIR%\post.txt"
```

Очікується HTTP 202 та `replayed: false`.

### 6.4. Перевірити стан до відновлення publisher

```cmd
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT n.id, n.idempotency_key, n.status, n.attempts, n.completed_at, n.last_error, o.attempt_no, o.published_at, o.publish_attempts FROM notifications n JOIN outbox o ON o.notification_id = n.id WHERE n.idempotency_key = '%OUTBOX_KEY%' ORDER BY o.attempt_no;" > "%CHECK_DIR%\before.txt" 2>&1
type "%CHECK_DIR%\before.txt"
```

Очікується:

- сповіщення існує в PostgreSQL;
- `status = queued`;
- `attempts = 0`;
- початкова подія має `attempt_no = 1`;
- `published_at` не заповнено;
- `publish_attempts = 0`.

Порожнє значення `published_at` у табличному виводі psql означає SQL NULL.

### 6.5. Відновити publisher

```cmd
docker compose start publisher > "%CHECK_DIR%\publisher-start.txt" 2>&1
timeout /t 20 /nobreak
```

### 6.6. Перевірити стан після відновлення

```cmd
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT n.id, n.idempotency_key, n.status, n.attempts, n.completed_at, n.last_error, o.attempt_no, o.published_at, o.publish_attempts FROM notifications n JOIN outbox o ON o.notification_id = n.id WHERE n.idempotency_key = '%OUTBOX_KEY%' ORDER BY o.attempt_no;" > "%CHECK_DIR%\after.txt" 2>&1
type "%CHECK_DIR%\after.txt"
```

### 6.7. Зберегти журнали

```cmd
docker compose logs --since 5m --timestamps --tail 200 api publisher worker > "%CHECK_DIR%\services.log" 2>&1
echo Результати: %CHECK_DIR%
```

Для звіту використовуються:

- `publisher-state-before.txt` — підтвердження зупинки publisher;
- `post.txt` — HTTP 202 під час його зупинки;
- `before.txt` — збережене сповіщення та неопублікована подія;
- `after.txt` — публікація та кінцевий стан після відновлення;
- `services.log` — додаткові журнали компонентів.

## 7. Ручна перевірка масштабування API

### 7.1. Збільшити кількість API до чотирьох

```cmd
docker compose up -d --wait --wait-timeout 180 --scale api=4 api
timeout /t 5 /nobreak
docker compose ps api
```

### 7.2. Повторити функціональну перевірку

```cmd
python scripts\smoke.py
```

Список `API instances` показує екземпляри, які відповіли під час цієї перевірки.

Smoke-тест перевіряє ідемпотентність, але не вимагає, щоб його обмежена кількість запитів обов’язково потрапила на кожний запущений API. Окрему перевірку очікуваної кількості API виконує `bench.py`.

### 7.3. Повернутися до одного API

```cmd
docker compose up -d --wait --wait-timeout 180 --scale api=1 api
timeout /t 5 /nobreak
```

Або відновити стандартну конфігурацію з двома API:

```cmd
docker compose up -d --wait --wait-timeout 180 --scale api=2 api
```

## 8. Фінальні експерименти

Наведені команди відповідають конфігураціям фінальної серії експериментів.
Кожний новий запуск створює новий каталог у `results/`. Назви каталогів нижче позначають уже отримані результати; 
при повторному запуску вони будуть іншими.
Перед початком зупинити основний стенд:

```cmd
docker compose stop
```

`bench.py` створює окремі Compose-проєкти для тестів. Після збереження результатів їхні контейнери й тестові 
томи видаляються. Основний проєкт `notifications` при цьому не видаляється.

### 8.1. Базовий технічний прогін

Один API, один воркер, 100 RPS:

```cmd
python scripts\bench.py --rate 100 --seconds 20 --warmup 5 --repeats 1 --vus 50 --api 1 --workers 1
```

### 8.2. Масштабування API за 500 RPS

Порівняння одного, двох та чотирьох API. Воркери вимкнені:

```cmd
python scripts\bench.py --rate 500 --seconds 30 --warmup 10 --repeats 3 --vus 200 --api 1,2,4 --workers 0
```

### 8.3. Масштабування воркерів

Два API, порівняння одного та п’яти воркерів. Воркери запускаються після створення навантаження:

```cmd
python scripts\bench.py --rate 300 --seconds 20 --warmup 5 --repeats 3 --vus 100 --api 2 --workers 1,5 --workers-after-load --drain-timeout 600
```

### 8.4. Додатковий стрес-тест API за 1 000 RPS

Чотири API, воркери вимкнені, один повтор:

```cmd
python scripts\bench.py --rate 1000 --seconds 30 --warmup 10 --repeats 1 --vus 300 --api 4 --workers 0
```

### 8.5. Обмеження черг і перевантаження

Два API, один воркер після навантаження, зменшені пороги накопичення:

```cmd
python scripts\bench.py --rate 500 --seconds 20 --warmup 5 --repeats 1 --vus 100 --api 2 --workers 1 --workers-after-load --max-queued 100 --queue-max-length 30 --drain-timeout 600
```

Перевіряються:
- накопичення незавершених завдань;
- відмови HTTP;
- поведінка публікації за обмежених черг;
- завершення обробки після запуску воркера.

### 8.6. Експеримент зі збоями

```cmd
python scripts\fault_test.py
```

Скрипт створює ізольований стенд із двома API та двома воркерами, примусово зупиняє один API й один воркер та перевіряє завершення прийнятих завдань.

Основний підсумковий файл:

```text
fault-result.json
```

Додаткові докази:
```text
accepted.jsonl
http-attempts.jsonl
commands.log
services.log
queues.txt
```

### 8.7. Повний сценарій під навантаженням 500 RPS

Чотири API, п’ять воркерів та publisher працюють одночасно:

```cmd
python scripts\bench.py --rate 500 --seconds 60 --warmup 20 --repeats 3 --vus 200 --api 4 --workers 5 --drain-timeout 900
```

Окремо аналізуються:

1. виконання критеріїв HTTP-навантаження;
2. накопичення завдань під час тесту;
3. завершення обробки після припинення потоку запитів;
4. кінцеві статуси `sent` та `failed`.

## 9. Відновлення та зупинка основного стенду

Після експериментів відновити основний стенд із двома API та двома воркерами:

```cmd
docker compose up -d --wait --wait-timeout 180 --scale api=2 --scale worker=2
```

Якщо змінювався код застосування або `requirements.txt`, перебудувати образ:

```cmd
docker compose up -d --build --wait --wait-timeout 180 --scale api=2 --scale worker=2
```

Перевірити доступність:

```cmd
curl.exe -i http://127.0.0.1:8080/health
```

Зупинити основний стенд зі збереженням його даних:

```cmd
docker compose stop
```

Знову запустити вже створені контейнери:

```cmd
docker compose start
```