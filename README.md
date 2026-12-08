1. команди запуску (команди для виконання в cmd)

docker version
docker compose version
python --version
docker compose config

запуск системи з двома api:
docker compose up -d --build --wait --wait-timeout 180 --scale api=2

перевірка api:
curl.exe -i http://127.0.0.1:8080/health

(Має бути HTTP 200, а в заголовках X-API-Instance)

для rabbitmq

Login: notify
Password: notify_dev_only

журнали компонентів: 
docker compose logs --tail 100 api publisher nginx

для спостереження за публікатором: 
docker compose logs -f publisher

2. перевірка створення та ідемпотичності

створення сповіщення: 
curl.exe -i -X POST http://127.0.0.1:8080/notifications -H "Content-Type: application/json" -H "Idempotency-Key: demo-001" -d "{\"user_id\":\"user-1\",\"channel\":\"email\",\"message\":\"Hello from notification service\"}"

використання того самого ключа з іншим повідомленням: 
curl.exe -i -X POST http://127.0.0.1:8080/notifications -H "Content-Type: application/json" -H "Idempotency-Key: demo-001" -d "{\"user_id\":\"user-1\",\"channel\":\"email\",\"message\":\"Different message\"}"

отримання статусу (вставити фактичний ID): 
set "NID=сюди-встав-UUID"
curl.exe -i http://127.0.0.1:8080/notifications/%NID%

повна автоматична перевірка: 
python scripts\smoke.py

При успіху буде повідомлення PASS, список API, які відповіли, та ID створеного сповіщення. 
Деталі збережуться у results\smoke.json.


3. перевірка postgresql та outbox

перегляд останніх сповіщень: 
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT id, idempotency_key, channel, status, attempts, created_at FROM notifications ORDER BY created_at DESC LIMIT 10;"

перегляд outbox: 
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT id, notification_id, channel, publish_attempts, published_at, last_error FROM outbox ORDER BY id DESC LIMIT 10;"

перевірити, що для demo-001 створено одне сповіщення та одну початкову подію: 
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT n.id, n.idempotency_key, count(o.id) AS outbox_events FROM notifications n LEFT JOIN outbox o ON o.notification_id = n.id WHERE n.idempotency_key = 'demo-001' GROUP BY n.id, n.idempotency_key;"

переглянути черги: 
docker compose exec -T rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged


4. перевірка роботи при зупиненому публікаторі

зупинка лише публікатора: 
docker compose stop publisher

надіслення нового сповіщення: 
curl.exe -i -X POST http://127.0.0.1:8080/notifications -H "Content-Type: application/json" -H "Idempotency-Key: outbox-test-001" -d "{\"user_id\":\"user-2\",\"channel\":\"sms\",\"message\":\"Publisher is temporarily stopped\"}"

API має повернути 202, оскільки завдання зберігається в PostgreSQL

перевірка запису: 
docker compose exec -T postgres psql -U notify -d notifications -c "SELECT n.id, n.status, o.published_at, o.publish_attempts FROM notifications n JOIN outbox o ON o.notification_id = n.id WHERE n.idempotency_key = 'outbox-test-001';"

запуск публікатора: 
docker compose start publisher

таймаут кілька секунд: 
timeout /t 3 /nobreak


5. перевірка масштабування api

збільшення api до трьох: 
docker compose up -d --wait --scale api=3 api

таймаут щоб nginx оновив dns: 
timeout /t 5 /nobreak

перевірка кількості контейнерів: 
docker compose ps api

повтор функціонального тесту: 
python scripts\smoke.py

У списку API instances мають відображатися різні екземпляри

повернення до одного арі: 
docker compose up -d --wait --scale api=1 api


Експерименти

1. базовий технічний прогін

зупинка основного стенду: 
docker compose stop

тех прогін перед перевіркою: 
python scripts\bench.py --rate 100 --seconds 20 --warmup 5 --repeats 1 --vus 50 --api 1 --workers 1


2. масштабування api

три повтори: 
python scripts\bench.py --rate 500 --seconds 30 --warmup 10 --repeats 3 --vus 200 --api 1,2,3 --workers 0

наступний рівень: 
python scripts\bench.py --rate 1000 --seconds 30 --warmup 10 --repeats 3 --vus 300 --api 1,2,3 --workers 0

далі: 
python scripts\bench.py --rate 2000 --seconds 30 --warmup 10 --repeats 3 --vus 500 --api 1,2,3 --workers 0

перевірка цільових 5000 rps: 
python scripts\bench.py --rate 5000 --seconds 30 --warmup 10 --repeats 3 --vus 1000 --api 1,2,3 --workers 0

всі повідомлення не будуть доставлені, бо тут йде перевірка продуктивності прийому,
самі дані залишаються в ізольованій PostgreSQL/outbox-системі до очищення тестового середовища


3. масштабування воркерів

python scripts\bench.py --rate 300 --seconds 20 --warmup 5 --repeats 3 --vus 100 --api 2 --workers 1,5 --workers-after-load --drain-timeout 600

тут навантаження спочатку сформує backlog, а потім воркери почнуть його обробляти.
Порівнюйте drain_seconds, drain_rate_per_s, e2e_p95_ms та кількість завершених сповіщень.
Це дозволить показати вплив кількості воркерів на швидкість обробки без впливу паралельного створення нових завдань.


4. переповнення черги

python scripts\bench.py --rate 500 --seconds 20 --warmup 5 --repeats 1 --vus 100 --api 2 --workers 1 --workers-after-load --max-queued 100 --queue-max-length 30 --drain-timeout 600

спец сценарій перевантаження, очікувані ознаки backlog, відхилені спроби публікації 
при заповненні RabbitMQ та відповіді 503 після спрацьовування admission control.


5. повний сценарій обробки сповіщень під навантаженням (API, publisher та воркери працюють водночас) 

python scripts\bench.py --rate 500 --seconds 60 --warmup 20 --repeats 3 --vus 200 --api 2 --workers 5 --drain-timeout 900

6. додатковий експеримент зі збоями

python scripts\fault_test.py