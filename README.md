# Apache Kafka для архитектора

Практический курс по двум книгам Manning. За **5 недель** ты пройдёшь **10 занятий** и **6 лабораторных** — от первого события в Kafka до решения, которое можно вынести на архитектурное ревью.

> **Старт:** [Занятие 1. Как события связывают системы](lessons/01-events-and-eda.md) · [Инструкции к лабораторным](labs/README.md) · [Шаблон итогового проекта](project/README.md)

## Программа

| Неделя | Занятие | Что получится |
|:--:|---|---|
| 1 | [01 · События и EDA](lessons/01-events-and-eda.md) | Отличишь команду от события и опишешь поток бронирований |
| 1 | [02 · Топики, ключи и партиции](lessons/02-partitions-and-keys.md) | Проверишь порядок записей одной брони и объяснишь, как Kafka выбирает партицию |
| 2 | [03 · Consumer groups, офсеты и replay](lessons/03-consumer-groups.md) | Запустишь две независимые группы и увидишь ребаланс |
| 2 | [04 · Реплики и гарантии доставки](lessons/04-delivery-and-reliability.md) | Воспроизведёшь повторную доставку при сбое между БД и коммитом офсета |
| 3 | [05 · Контракты, retention и compaction](lessons/05-data-contracts.md) | Опишешь формат события и правила хранения истории и текущего состояния |
| 3 | [06 · Kafka Connect и CDC](lessons/06-connect-and-cdc.md) | Проведёшь изменения PostgreSQL через Debezium в Kafka |
| 4 | [07 · Join, окна и агрегации](lessons/07-stream-processing.md) | Посчитаешь подтверждения по отелям и спроектируешь потоковое обогащение |
| 4 | [08 · Проектирование интеграций](lessons/08-integration-design.md) | Обоснуешь место синхронного API, Kafka и пакетного обмена |
| 5 | [09 · Эксплуатация и восстановление](lessons/09-operations.md) | Измеришь lag и опишешь реакцию на инцидент |
| 5 | [10 · Итоговый проект](lessons/10-capstone.md) | Соберёшь схему, ADR, каталог потоков и отчёт о проверках |

В каждом занятии есть чтение по книгам, теория, практический пример, задания и ответы для сверки. Планируй около 20–25 часов на весь курс. Java для основных лабораторных не нужна.

## Сквозной кейс

Учебная платформа бронирования владеет статусом брони. После фиксации изменения она публикует событие. Аналитика ведёт историю, а проекция для чтения хранит текущий статус каждой брони.

```mermaid
flowchart LR
    platform["Платформа бронирования"] -->|Публикует событие| kafka["Kafka · booking.lifecycle.v1"]
    kafka -->|Группа analytics| analytics["Аналитика"]
    kafka -->|Группа booking-projection| projection["Проекция статуса"]
    projection -->|Хранит состояние| storage["SQLite"]
```

| Вопрос | Ответ в учебном проекте |
|---|---|
| Что произошло? | `BookingCreated`, `BookingConfirmed` или `BookingCancelled` |
| Что определяет партицию? | Ключ `bookingId` и стратегия партиционирования |
| Что определяет уникальность факта? | `eventId` |
| Как защититься от устаревшего события? | Сравнить `bookingVersion` при записи проекции |
| Где хранится результат обработки? | В SQLite. Состояние можно пересобрать из доступной истории |
| Где хранится прогресс чтения? | В офсетах каждой consumer group по топику и партиции |

## Как пройти практику

1. Установи Docker Desktop и Python 3.10+ или используй уже установленные версии.
2. Открой [лабораторную Л1](labs/README.md#lab-1). Она поднимает один узел Apache Kafka 4.1.2 в режиме KRaft и показывает шесть событий.
3. Для лабораторной Л5 запусти профиль CDC из того же [практикума](labs/README.md#lab-5). Он добавляет PostgreSQL и Debezium.
4. Если Docker пока недоступен, из папки `labs` запусти `python3 booking_lab.py simulate --reverse`. Команда показывает проекцию, дубликаты и обработку запоздалой версии в SQLite.

Все данные здесь вымышлены. Одноузловой стенд предназначен для обучения. Для эксперимента с отказом брокеров требуется многоброкерный кластер.

## Книги и справочники

- **[A] Anatoly Zelenin, Alexander Kropp. _Apache Kafka in Action: From Basics to Production_ (2025).** Практика Kafka, модель журнала, репликация, Kafka Connect, Streams и эксплуатация.
- **[G] Katya Gorshkova. _Kafka for Architects_ (2026).** Архитектурные решения на примере Customer 360: ответственность сервисов, ключи, контракты, проекции и эксплуатация.

Главы и страницы указаны по печатной нумерации. Например, § 2.1 [A] начинается на странице 39 PDF, а § 1.2 [G] — на странице 27 PDF. Примеры адаптированы к учебному сценарию бронирования.

- [Apache Kafka 4.1 Quick Start](https://kafka.apache.org/41/getting-started/quickstart/)
- [Apache Kafka 4.1 Design](https://kafka.apache.org/41/design/design/)
- [Apache Kafka 4.1 Basic Operations](https://kafka.apache.org/41/operations/basic-kafka-operations/)
- [Apache Kafka 4.0 Upgrade Guide и переход на KRaft](https://kafka.apache.org/40/getting-started/upgrade/)
- [Debezium 3.3 Tutorial](https://debezium.io/documentation/reference/3.3/tutorial.html)
- [Debezium PostgreSQL Connector](https://debezium.io/documentation/reference/3.3/connectors/postgresql.html)
- [Confluent Kafka Python API](https://docs.confluent.io/platform/8.0/clients/api-docs/confluent-kafka-python.html)
- [Совместимое партиционирование в Java и librdkafka](https://docs.confluent.io/platform/current/clients/client-configs.html)
