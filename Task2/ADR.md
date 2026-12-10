# ADR: событийная платформа GoFuture

### **Название задачи:** Событийная платформа
### **Автор:** Андрей Чигиринский
### **Дата:** 2026-12-06

## Контекст

GoFuture требуется распределенная архитектура событийной платформы с возможностью обрабатывать события в реальном времени.

## Требования

| Требование | Что из него следует |
| :- | :- |
| 500 тыс. одновременных поездок, поездка в среднем занимает 20 мин | держать около 420 новых заказов в секунду |
| Каждый водитель на линии (около 750 тыс.) отправляет координату раз в 5 с | держать поток около 150 тыс. координат в секунду |
| Коэффициент спроса по зонам пересчитывается каждую минуту, 95% заказов получают водителя за 60 с | нужна обработка потока событий в реальном времени |
| События о поездках и деньгах не теряются, повторное событие о платеже не списывает деньги второй раз | нужны надежная доставка и идемпотентная обработка |
| MTTR до 1 ч, метрики и алерты покрывают 100% критичных сценариев | нужна наблюдаемость для быстрого поиска, в каком сервисе и на каком шаге застрял заказ |
| Работа в 3+ регионах, требования к работе с персональными данными | события одного региона не уходят в другой без необходимости |

## Решение

### Доменные события и топики Kafka

| Событие | Публикует | Читают | Топик | Ключ |
| :- | :- | :- | :- | :- |
| `BookingCreated` | Booking | Flink (расчет спроса) | `booking.events` | `booking_id` |
| `BookingConfirmed` | Booking | Passenger BFF, Driver, Notification | `booking.events` | `booking_id` |
| `DriverArrived` | Booking | Passenger BFF, Notification | `booking.events` | `booking_id` |
| `TripStarted` | Booking | Passenger BFF, Notification | `booking.events` | `booking_id` |
| `TripCompleted` | Booking | Passenger BFF, Driver, Payouts, Corporate, Notification, Flink (выявление фрода) | `booking.events` | `booking_id` |
| `BookingCancelled` | Booking | Passenger BFF, Driver, Notification | `booking.events` | `booking_id` |
| `PaymentAuthorized` | Payments | Booking | `payments.events` | `booking_id` |
| `PaymentAuthorizationFailed` | Payments | Booking, Flink (выявление фрода) | `payments.events` | `booking_id` |
| `PaymentReleased` | Payments | Booking | `payments.events` | `booking_id` |
| `PaymentCaptured` | Payments | Booking, Notification | `payments.events` | `booking_id` |
| `PaymentCaptureFailed` | Payments | Booking, Notification | `payments.events` | `booking_id` |
| `PaymentRefunded` | Payments | Booking, Notification | `payments.events` | `booking_id` |
| `DriverOfferSent` | DriverMatching | Driver BFF | `driver-matching.events` | `booking_id` |
| `DriverAssigned` | DriverMatching | Booking, Driver BFF | `driver-matching.events` | `booking_id` |
| `DriverNotFound` | DriverMatching | Booking | `driver-matching.events` | `booking_id` |
| `DriverReleased` | DriverMatching | Driver BFF | `driver-matching.events` | `booking_id` |
| `DriverStatusChanged` | Driver | DriverMatching, Flink (расчет спроса) | `driver.events` | `driver_id` |
| `DriverLocationUpdated` | Geography | Flink (расчет спроса, выявление фрода) | `geography.driver-locations` | `driver_id` |
| `DemandStatsUpdated` | Flink (расчет спроса) | Demand Forecast, Pricing, DriverMatching | `demand-forecast.zone-stats` | `zone_id` |
| `DemandForecasted` | Demand Forecast | Pricing, DriverMatching | `demand-forecast.forecasts` | `zone_id` |
| `FraudSuspected` | Flink (выявление фрода) | Fraud | `fraud.suspicions` | id водителя или пассажира |
| `AccountBlocked` | Fraud | Booking, DriverMatching | `fraud.events` | id водителя или пассажира |
| `CompanyLimitReserved` | Corporate | Booking | `corporate.events` | `booking_id` |
| `CompanyLimitReservationFailed` | Corporate | Booking | `corporate.events` | `booking_id` |

#### Партиционирование

1. Регион. В каждом регионе свой кластер Kafka: нет межконтинентальных задержек, сбой кластера затрагивает только свой регион, данные хранятся локально.
2. Ключ партиции. Ключ - id агрегата (`booking_id`, `driver_id`, `zone_id`), поэтому события одной поездки или водителя идут по порядку.

### Сага

Заказ проходит через несколько сервисов (Booking, Payments и DriverMatching). Общей транзакции у них нет, поэтому вводим сагу.

#### Вид саги

Parallel Saga (оркестрация, асинхронность, итоговая согласованность)
- Оркестрация. У заказа много веток (отказ холда, водитель не найден, отмена, фрод итд) и таймауты шагов. При хореографии эта логика разошлась бы по сервисам.
- Асинхронность. Сага длится от создания заказа до оплаты, это 20 мин и больше, саг около 420 в секунду. Оркестратор не ждет ответа на каждый вызов и не останавливается, пока участник недоступен.
- Итоговая согласованность. Пока водитель не назначен, пассажир видит статус "ищем водителя".

#### Расположение оркестратора

Оркестратор встроен в Booking. Процесс нужен одному домену, движка готового в компании нет, аудит и ручные действия оператора конкретно саге не нужны, сценарии не меняются часто (могут быть региональные особенности, но это конфигурируемые настройки, а не ветки в сценарии). Да, в саге участвуют три сервиса, есть достаточно много веток заказа, но этих двух причин недостаточно для решения об отдельном оркестраторе.

#### Транзакции

| Транзакция | Сервис | Тип | Компенсация |
| :- | :- | :- | :- |
| CREATE_BOOKING | Booking | компенсируемая | FINALIZE_BOOKING |
| AUTHORIZE_PAYMENT | Payments | компенсируемая | RELEASE_PAYMENT |
| ASSIGN_DRIVER | DriverMatching | компенсируемая | RELEASE_DRIVER |
| RESERVE_COMPANY_LIMIT (для корпоративных заказов) | Corporate | компенсируемая | RELEASE_COMPANY_LIMIT |
| CAPTURE_PAYMENT | Payments | необратимая (точка невозврата) | только корректировка REFUND_PAYMENT |
| RELEASE_DRIVER | DriverMatching | повторяемая | - |
| RELEASE_PAYMENT | Payments | повторяемая | - |
| RELEASE_COMPANY_LIMIT (для корпоративных заказов) | Corporate | повторяемая | - |
| REFUND_PAYMENT | Payments | повторяемая | - |
| FINALIZE_BOOKING | Booking | повторяемая | - |

#### Состояния

Начальное состояние: CREATED.
Конечные состояния: COMPLETED, COMPLETED_UNPAID, REFUNDED, REJECTED, CANCELLED.

| Исходное состояние | Переходное состояние | Событие | Что отправляет Booking |
| :- | :- | :- | :- |
| CREATED | PAYMENT_AUTHORIZATION_PENDING | пассажир начал заказ | AUTHORIZE_PAYMENT |
| CREATED | COMPANY_LIMIT_PENDING | начат корпоративный заказ | RESERVE_COMPANY_LIMIT |
| PAYMENT_AUTHORIZATION_PENDING | DRIVER_ASSIGNMENT_PENDING | `PaymentAuthorized` | ASSIGN_DRIVER |
| PAYMENT_AUTHORIZATION_PENDING | REJECTED | `PaymentAuthorizationFailed` | `BookingCancelled` |
| PAYMENT_AUTHORIZATION_PENDING | REJECTED | таймаут 30 с | RELEASE_PAYMENT, `BookingCancelled` |
| COMPANY_LIMIT_PENDING | DRIVER_ASSIGNMENT_PENDING | `CompanyLimitReserved` | ASSIGN_DRIVER |
| COMPANY_LIMIT_PENDING | REJECTED | `CompanyLimitReservationFailed` | `BookingCancelled` |
| COMPANY_LIMIT_PENDING | REJECTED | таймаут 30 с | RELEASE_COMPANY_LIMIT, `BookingCancelled` |
| DRIVER_ASSIGNMENT_PENDING | DRIVER_ASSIGNED | `DriverAssigned` | `BookingConfirmed` |
| DRIVER_ASSIGNMENT_PENDING | CANCELLED | `DriverNotFound` или таймаут 10 мин | RELEASE_DRIVER, RELEASE_PAYMENT или RELEASE_COMPANY_LIMIT, `BookingCancelled` |
| DRIVER_ASSIGNED | DRIVER_ARRIVED | водитель отметил в приложении, что прибыл  | `DriverArrived` |
| DRIVER_ARRIVED | TRIP_STARTED | водитель отметил в приложении, что поездка начата | `TripStarted` |
| TRIP_STARTED | PAYMENT_CAPTURE_PENDING | водитель в приложении отметил, что поездка завершена | `TripCompleted`, CAPTURE_PAYMENT |
| TRIP_STARTED | COMPLETED | водитель в приложении отметил, что поездка завершена, корпоративный заказ | `TripCompleted` |
| PAYMENT_CAPTURE_PENDING | COMPLETED | `PaymentCaptured` | - |
| PAYMENT_CAPTURE_PENDING | COMPLETED_UNPAID | `PaymentCaptureFailed` | - (новые заказы пассажира не принимаются до оплаты долга) |
| COMPLETED | REFUND_PENDING | оператор одобрил возврат по спору | REFUND_PAYMENT |
| REFUND_PENDING | REFUNDED | `PaymentRefunded` | - |
| любое до TRIP_STARTED | CANCELLED | пассажир отменил заказ или пришел `AccountBlocked` |

#### События и команды саги

Сага использует доменные события из раздела выше.
Дополнительно оркестратор (Booking) рассылает участникам команды через Kafka:

| Команды | Получает | Топик | Ключ |
| :- | :- | :- | :- |
| AUTHORIZE_PAYMENT<br>RELEASE_PAYMENT<br>CAPTURE_PAYMENT<br>REFUND_PAYMENT | Payments | `booking.payment-commands` | booking_id |
| ASSIGN_DRIVER<br>RELEASE_DRIVER | DriverMatching | `booking.driver-matching-commands` | booking_id |
| RESERVE_COMPANY_LIMIT<br>RELEASE_COMPANY_LIMIT | Corporate | `booking.corporate-commands` | booking_id |

### Потоковая обработка

Поток обрабатывает Flink (уже есть в стеке и знаком инжинерам). Flink считает статистику в окнах по времени события. По ней три ML-модели считают результат в реальном времени: спроса (Demand Forecast), цены (Pricing) и фрода (Fraud). Сами модели работают в сервисах. Задачи пишут команды-владельцы вместе с data-инженерами.

#### Задача расчета спроса для ML-моделей спроса и цены (Demand Forecast, Pricing)
1. Читает `booking.events` (спрос), `driver.events` (предложение) и `geography.driver-locations` (координаты).
2. По каждой городской зоне (1 км^2) считает заказы и свободных водителей в скользящем окне 5 мин с шагом 30 с. Ждет опоздавшие события 10 с.
3. Пишет текущие значения в `demand-forecast.zone-stats`.
4. ML-модель Demand Forecast раз в несколько минут считает по этим значениям прогноз на 15-60 мин и публикует его в `demand-forecast.forecasts`.
5. ML-модель Pricing считает коэффициент цены по текущим значениям и прогнозу.
6. DriverMatching использует прогноз для умного распределения пводителей.

#### Задача выявления фрода для ML-модели фрода (Fraud)
1. Читает координаты, заказы и платежи, считает признаки поведения в окнах и отсеивает подозрительное по простым правилам (например, много коротких поездок одной пары пассажир-водитель за сутки, какая-то накрутка).
2. Найдя подозрительное, публикует `FraudSuspected` с этими признаками в `fraud.suspicions`. Решение принимает ML-модель Fraud, сервис хранит блокировки. При блокировке Fraud публикует `AccountBlocked`: Booking перестанет принимать заказы для пассажира, DriverMatching перестает предлагать водителю заказы.

### Обеспечение надежной доставки

1. Transactional Outbox. Debezium берет outbox из журнала изменений БД и публикует в Kafka. В строке outbox сервис сохраняет и `trace_id`.
2. Настройки Kafka. У каждой Kafka партиции фактор репликации равен 3. Запись успешна, когда ее подтвердили минимум 2 копии (`acks=all`, `min.insync.replicas=2`). Исключение - координаты водителей: Geography пишет их в Kafka напрямую, без outbox и с `acks=1`. Потеря одной точки не страшна, через 5 с придет следующая.
3. Идемпотентность консюмеров. Сервис записывает `event_id` в таблицу с уникальным индексом в той же транзакции, что и изменение данных, и пропускает повтор.
4. Ключ идемпонентности. Внешним провайдерам передается id команды, поэтому повтор не списывает деньги второй раз. Используется в Payments.
5. Повторы. Сервис повторяет обработку сообщений партиции несколько раз с паузой в несколько секунд. В случае ошибки переводит операцию в статус STALLED, фиксирует смещение и повторяет ее с бэкоффом, таким образом не блокируя партицию. Повторяемые операции сервис повторяет до успеха. Бизнес-ошибки не повторяются.
5. Dead Letter Queue. Сервис кладет туда сообщение, указывая причину, дежурный команды получает алерт и после исправления отправляет сообщение повторно.
6. Schema Registry хранит схемы событий. Поддерживается обратная совместимость.

### Мониторинг

#### Механизмы

Чтобы выполнить MTTR равный 1 часу нужны:
- Метрики и алерты. Алерты, основанные на метриках, позволяют сократить время обнаружения инцидента до минут, остальное время остается на поиск причины и исправление.
- Логи и трейсинг. По trace id дежурному проще понять, на каком сервисе и шаге саги застрял заказ, не нужно искать по всем логам.

#### Метрики

Методики:
- Для шлюза и BFF: золотые сигналы.
- Для API сервисов и консюмеров Kafka: RED.
- Для инфраструктуры: USE.
- Для Flink задач: лаг, backpressure.

| Группа | Метрики | Алерты |
| :- | :- | :- |
| Шлюз и BFF | - кол-во 5xx на критичных роутах (цель 99,95% успеха)<br>- p99 время расчета цен<br>- запросы в секунду<br>- открытые WebSocket на экземпляр | - 5xx > 0,5% в течение 5 мин - critical<br>- p99 расчета цены > цели в 1 с в течение 10 мин - warning<br>- WebSocket соединений > 80% лимита - warning |
| Сервисы | кол-во запросов, ошибок и время обработки для API и обработчиков событий | ошибок > 1% 5 мин - warning, для критичных сервисов - critical |
| Kafka, Debezium, DLQ | - лаг в секундах<br>- партиции с недостающими репликами и офлайн-партиции<br>- лаг Debezium<br>- сообщения в DLQ | - лаг саги и платежей > 30 с - critical<br>- офлайн-партиции > 0 - critical<br>- Debezium лаг > 30 с или коннектор остановлен - critical<br>- DLQ платежей > 0 - critical, остальные - warning |
| Сага | - время от создания заказа до назначения водителя (p95)<br>- операции STALLED<br>- отмены по разным причинам (кол-во)| - p95 > 60 с 15 мин - warning<br>- STALLED по платежам > 0 - critical<br>- водитель не найден > 5% заказов в зоне - warning |
| Flink | - время последнего рассчитанного значения<br>- лаг, backpressure | данные старше 60 с - critical (цена перестает следовать спросу) |
| Ресурсы | CPU, память и диск узлов, диск Kafka и PostgreSQL, соединения PostgreSQL, память Redis | > 80% - warning, диск > 90% - critical |

#### Инструменты

- уже есть: Prometheus, Alertmanager, Grafana, Loki, PostgreSQL Exporter
- новые: Kafka Exporter, Redis Exporter, JMX Exporter для Debezium, OpenTelemetry SDK, OTel Collector, Jaeger
- убираем: RabbitMQ Exporter выключаем вместе с монолитом

### C2

Событийная платформа одного региона. Стрелки - публикация и чтение через Kafka. Синхронные вызовы не показаны.

![C2 событийной платформы](c2-event-platform.svg)

Мониторинг одного региона и общая Grafana.

![C2 мониторинга](c2-monitoring.svg)

## Альтернативы

- Хореография (Anthology Saga). Логика распределена по трем сервисам, и при сбое трудно понять, на каком шаге сейчас заказ.
- Отдельный оркестратор на Temporal или Camunda. Недостаточно причин для отдельного оркестратора, это новый движок, база и сервис.
- Синхронная сага (Fairy Tale), команды участникам отправляются по HTTP. При недоступности участника Booking пришлось бы самому хранить и повторять вызовы.
- Один кластер Kafka на все регионы. Данные пересекают границы стран, задержка между континентами, сбой кластера останавливает все регионы.
- Kafka Streams вместо Flink. Сложности с Python, Flink уже есть в стеке, Flink знают инженеры.
- Cервис сам опрашивает свою таблицу outbox вместо Debezium. Опрос раз в секунду в каждом сервисе нагружает БД и добавляет задержку.
- Один центральный Prometheus. При обрыве связи с регионом его алерты перестают работать (а данные можно агрегировать и через Grafana).

## Недостатки, ограничения, риски

- Booking совмещает поездку и порядок шагов саги и может разрастись. Если сценариев станет много, выносим оркестратор в отдельный сервис.
- Каждый экземпляр Driver BFF читает все предложения для водителей региона. При росте потенциально нужна маршрутизация по экземплярам.
- Свой кластер Kafka и Prometheus в каждом регионе - больше инфраструктуры для поддержки.
- Debezium (Kafka Connect) критичен для outbox. Но его лаг и сбой дежурный видит по алерту, коннекторы можно перезапустить без потерь (ориентируется на журнал БД).
