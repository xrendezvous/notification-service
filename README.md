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


6. додатково: запуск автоматизованого навантажувального тестування

зупинка основного стенду: 
docker compose stop

тех прогін перед перевіркою: 
python scripts\bench.py --rate 100 --seconds 20 --warmup 5 --repeats 1 --vus 50

три повтори: 
python scripts\bench.py --rate 500 --seconds 60 --warmup 20 --repeats 3 --vus 200

наступний рівень: 
python scripts\bench.py --rate 1000 --seconds 60 --warmup 20 --repeats 3 --vus 300

далі: 
python scripts\bench.py --rate 2000 --seconds 60 --warmup 20 --repeats 3 --vus 500

перевірка цільових 5000 rps: 
python scripts\bench.py --rate 5000 --seconds 60 --warmup 20 --repeats 3 --vus 1000

кожен виклик bench.py створює окрему папку в results
треба в основному дивитися на такі файли:
runs.csv, summary.json, parameters.json, *-measure.json,
*-resources.jsonl, *-database.txt, *-queues.txt, *-services.log, python-packages.txt
