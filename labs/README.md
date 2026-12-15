# Лабораторные работы по Apache Kafka

Откройте Terminal в папке `Kafka_Labs`. Все команды ниже запускаются из неё. Для Kafka и CDC нужен запущенный Docker Desktop с Docker Compose. Для упражнений с проекцией нужен Python 3.10+.

<a id="lab-1"></a>

## Л1. Kafka, ключи и партиции

```bash
docker compose up -d --wait kafka
bash kafka.sh kafka-topics --create --if-not-exists \
  --topic booking.lifecycle.v1 --partitions 3 --replication-factor 1
bash kafka.sh kafka-topics --describe --topic booking.lifecycle.v1
```

Должны быть три партиции. У каждой один лидер и одна реплика. Команда `kafka.sh` запускает штатную Kafka CLI внутри контейнера. Ввод для producer подаётся через стандартный вход.

Для модулей Л1–Л3 загрузите ровно один набор из шести сообщений. Он разделён на Kafka key и JSON value символом `|`.

```bash
python3 -c 'import json,sys; [print(json.loads(line)["bookingId"]+"|"+line.rstrip()) for line in sys.stdin if line.strip()]' \
  < events.jsonl |
  bash kafka.sh kafka-console-producer --topic booking.lifecycle.v1 \
    --property parse.key=true --property 'key.separator=|'
```

```bash
bash kafka.sh kafka-console-consumer --topic booking.lifecycle.v1 \
  --group analytics-demo --from-beginning --max-messages 6 --timeout-ms 20000 \
  --property print.key=true --property print.partition=true --property print.offset=true
```

Найдите все три записи `B-100`: версии 1, 2 и 3 должны иметь одну партицию и возрастающие офсеты. Сравнивайте офсеты внутри одной партиции. Общий порядок строк из нескольких партиций может отличаться.

Чтобы отправить те же записи клиентом Python, подготовьте виртуальное окружение и выполните `python booking_lab.py produce`. На свежем топике можно использовать этот вариант вместо CLI. Если отправить набор обоими способами, в журнале появится 12 записей. `murmur2_random` в учебном Python producer согласует маршрутизацию заданных ключей с Java CLI при том же числе партиций.

<a id="lab-2"></a>

## Л2. Две группы, replay и ребаланс

Дождитесь завершения `analytics-demo` из Л1. Прочитайте те же шесть сообщений новой группой.

```bash
bash kafka.sh kafka-console-consumer --topic booking.lifecycle.v1 \
  --group guest-view-demo --from-beginning --max-messages 6 --timeout-ms 20000
bash kafka.sh kafka-consumer-groups --describe --group analytics-demo
bash kafka.sh kafka-consumer-groups --describe --group guest-view-demo
```

Повторите команду чтения с существующей группой после коммита. При отсутствии новых записей она дождётся тайм-аута. `--from-beginning` задаёт старт для партиций без пригодного закоммиченного офсета. Для учебного replay задайте новый group ID, например `guest-view-replay-1`.

Откройте два терминала и одновременно запустите в обоих одну и ту же команду. Через несколько секунд из третьего терминала посмотрите распределение партиций. Остановите один consumer через Ctrl+C и повторите проверку, когда группа стабилизируется.

```bash
# Терминалы 1 и 2
bash kafka.sh kafka-console-consumer --topic booking.lifecycle.v1 --group teamwork-demo

# Терминал 3
bash kafka.sh kafka-consumer-groups --describe --group teamwork-demo --members --verbose
```

Два участника делят три партиции. После остановки одного оставшийся получает все три. Если добавить четвёртого участника к трём активным, один участник окажется без партиции. Число активных участников ограничено числом партиций подписки.

<a id="lab-3"></a>

## Л3. Сбой между записью в БД и коммитом офсета

Для этого упражнения используйте шесть записей из Л1. На новом окружении создайте виртуальное окружение и установите клиент.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Первый запуск специально завершится с ошибкой после успешной записи в SQLite. Возьмите новые group ID и файл БД при повторении всей лабораторной или используйте приведённые значения при первом запуске.

```bash
python booking_lab.py consume --group crash-demo-1 --db crash-demo-1.sqlite3 --fail-after-db
python booking_lab.py consume --group crash-demo-1 --db crash-demo-1.sqlite3
```

Дождитесь, пока consumer выведет `duplicate` для того же `eventId`, партиции и офсета, что перед первым завершением. Остальные пять уникальных событий должны примениться. Остановите consumer через Ctrl+C и посмотрите состояние.

```bash
python booking_lab.py show --db crash-demo-1.sqlite3
```

Ожидаемый результат:

```text
Текущее состояние
B-100 3 CANCELLED H-01
B-200 2 CONFIRMED H-01
B-300 1 CREATED H-02
Число уникальных подтверждений по часу UTC и отелю
2026-12-15T08:00Z H-01 2
```

Повторное чтение с тем же group ID и тем же SQLite-файлом продолжит работу с закоммиченных офсетов. Для полной пересборки используйте и новый group ID, и новый файл БД. Offsets принадлежат группе в Kafka, а обработанные event ID — файлу SQLite.

Если Docker выключен, выполните `python3 booking_lab.py simulate --reverse`. Команда подаёт данные дважды в обратном порядке и проверяет только логику SQLite. В этом режиме все шесть записей второго прогона должны получить `duplicate`, а состояние будет таким же, как выше.

<a id="lab-4"></a>

## Л4. Compaction и контракт

```bash
bash kafka.sh kafka-topics --create --if-not-exists \
  --topic booking.state.v1 --partitions 3 --replication-factor 1 \
  --config cleanup.policy=compact
printf '%s\n' 'B-100|CREATED' 'B-100|CONFIRMED' 'B-100|CANCELLED' |
  bash kafka.sh kafka-console-producer --topic booking.state.v1 \
    --property parse.key=true --property 'key.separator=|'
bash kafka.sh kafka-topics --describe --topic booking.state.v1
```

При чтении сразу после записи могут быть видны все три значения. Compaction работает в фоне и зависит от сегментов и конфигурации очистки. В учебной модели актуальное состояние для `B-100` — `CANCELLED`. Для tombstone отправьте `B-100|NULL` через JSON/CLI producer с тем же разделителем и дополнительной опцией `--property null.marker=NULL`. Tombstone — запись с настоящим value `null`, которую потребитель проекции должен трактовать как удаление ключа.

Проверьте на бумаге два изменения контракта Avro из модуля 5: добавление поля `channel` типа `["null","string"]` с default `null` и переименование обязательного `bookingId` без alias или миграции. Запишите, как новый читатель прочтёт событие старой версии в каждом случае.

<a id="lab-5"></a>

## Л5. PostgreSQL → Debezium → Kafka

```bash
docker compose --profile cdc up -d --wait
bash kafka.sh kafka-topics --create --if-not-exists \
  --topic bookingraw.public.bookings --partitions 1 --replication-factor 1

# Подождите, пока REST API Connect ответит.
curl -fsS http://127.0.0.1:18083/connectors

curl -fsS -X PUT http://127.0.0.1:18083/connectors/booking-cdc/config \
  -H 'Content-Type: application/json' --data-binary @cdc-connector.json
curl -fsS http://127.0.0.1:18083/connectors/booking-cdc/status
```

Если API ещё запускается, повторите запрос списка через несколько секунд. Проверьте `RUNNING` у connector и task. Убедитесь, что снимок существующей строки появился до новых SQL-команд.

```bash
bash kafka.sh kafka-console-consumer --topic bookingraw.public.bookings \
  --group cdc-snapshot-demo --from-beginning --max-messages 1 --timeout-ms 30000 \
  --property print.key=true
```

Первый snapshot обычно даёт `op=r` со строкой `CDC-100` в `after`. Затем выполните три команды. Каждая команда работает в отдельной транзакции.

```bash
docker compose exec -T postgres psql -U lab -d booking \
  -c "UPDATE bookings SET status='CONFIRMED', version=2 WHERE booking_id='CDC-100'"
docker compose exec -T postgres psql -U lab -d booking \
  -c "INSERT INTO bookings VALUES ('CDC-200', 'CREATED', 1)"
docker compose exec -T postgres psql -U lab -d booking \
  -c "DELETE FROM bookings WHERE booking_id='CDC-200'"

bash kafka.sh kafka-console-consumer --topic bookingraw.public.bookings \
  --group cdc-history-demo --from-beginning --max-messages 5 --timeout-ms 30000 \
  --property print.key=true
```

На свежем стенде после одного прогона ожидайте `r`, `u`, `c`, `d` и tombstone. Повторный запуск с сохранёнными томами продолжит прежний поток. Если task в состоянии `FAILED`, начните с `/status` и `docker compose --profile cdc logs --tail=80 connect`. Учебный пользователь PostgreSQL имеет повышенные права при инициализации контейнера. Для проекта выделяется отдельная учётная запись с необходимыми правами на чтение и репликацию.

CDC-топик здесь читается отдельно. Он показывает изменения строк. Для публикации бизнес-событий проектируется доменный producer или transactional outbox с отдельным контрактом.

<a id="lab-6"></a>

## Л6. Потоковые метрики и задержка

После Л3 сравните метрики: в 08:00 UTC у H-01 два события подтверждения, при этом сейчас только одно бронирование H-01 имеет статус `CONFIRMED`. Отмена сохранила исторический факт подтверждения и изменила текущее состояние.

Скопируйте набор событий в учебный файл и добавьте уникальное событие подтверждения для `B-300` (версия 2) с временем `08:20:00Z` в последнюю строку. Прогоните `python3 booking_lab.py simulate --file ваш-файл.jsonl --times 1`. При запоздалой доставке подтверждение попадёт в час события. Числа будут `H-01 = 2` и `H-02 = 1` за 08:00 UTC. SQLite в этой лабораторной пересчитывает запрос по истории. В Kafka Streams та же бизнес-метрика строится через фильтр, группировку по `hotelId` и оконную агрегацию с политикой для запоздалых событий.

Для упражнения с lag после Л3 остановите consumer, снова отправьте шесть записей клиентом Python и посмотрите группу `crash-demo-1`:

```bash
python booking_lab.py produce
bash kafka.sh kafka-consumer-groups --describe --group crash-demo-1
```

По партициям, в которых у группы есть офсеты, суммарный lag вырастет на шесть. После перезапуска consumer обработает записи как дубликаты, и lag по этим партициям вернётся к нулю. У пустых партиций без закоммиченного офсета возможны прочерки.

## Остановка и диагностика

```bash
docker compose --profile cdc stop
docker compose --profile cdc ps -a
```

`stop` сохраняет данные. Для новой попытки удобно менять имя учебного топика, group ID и SQLite-файл. При ошибке подключения проверьте `docker info`, затем `docker compose logs --tail=80 kafka`. Если локальный порт занят, согласованно поменяйте проброс порта, advertised listener и `--bootstrap` Python-клиента.

Официальные справочники — [Apache Kafka 4.1 Quick Start](https://kafka.apache.org/41/getting-started/quickstart/), [Basic Kafka Operations](https://kafka.apache.org/41/operations/basic-kafka-operations/), [Debezium 3.3 Tutorial](https://debezium.io/documentation/reference/3.3/tutorial.html), [PostgreSQL Connector](https://debezium.io/documentation/reference/3.3/connectors/postgresql.html).
