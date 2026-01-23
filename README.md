# Shop Streaming Platform

Аналитическая платформа для маркетплейса «Покупай выгодно» на базе Apache Kafka.

## Статус реализации

| Критерий | Статус | Описание |
|----------|--------|----------|
| Kafka передает данные между сервисами | :white_check_mark: | 3-узловой кластер с репликацией |
| TLS шифрование | :white_check_mark: | SSL на порту 9192/9193/9194 |
| SASL аутентификация | :white_check_mark: | SCRAM-SHA-512 |
| ACL авторизация | :white_check_mark: | Ограничение доступа по пользователям |
| Репликация топиков | :white_check_mark: | Replication factor = 3, min.insync.replicas = 2 |
| Второй кластер (MirrorMaker2) | :white_check_mark: | Дублирование данных в backup кластер |
| Фильтрация запрещенных товаров | :white_check_mark: | Filter Service (Python) |
| Система хранения данных | :white_check_mark: | Kafka Connect File Sink |
| Аналитическая обработка | :white_check_mark: | Analytics Service (Python) |
| Рекомендации в топик Kafka | :white_check_mark: | analytics.recommendations |
| Мониторинг Prometheus + JMX Exporter | :white_check_mark: | Полностью настроен |
| Grafana дашборд | :white_check_mark: | Kafka Cluster Overview |
| Alertmanager оповещения | :white_check_mark: | Настроены критические алерты |

## Архитектура

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                                  ИСТОЧНИКИ ДАННЫХ                                    │
│    ┌──────────────┐                                   ┌──────────────┐              │
│    │   SHOP API   │                                   │  CLIENT API  │              │
│    │   :8001      │                                   │    :8002     │              │
│    │  (SASL auth) │                                   │  (SASL auth) │              │
│    └──────┬───────┘                                   └──────┬───────┘              │
│           │                                                  │                       │
│           └──────────────────┬───────────────────────────────┘                       │
│                              ▼                                                       │
│  ┌───────────────────────────────────────────────────────────────────────────────┐  │
│  │                     PRIMARY KAFKA CLUSTER (TLS + SASL + ACL)                   │  │
│  │   ┌──────────┐    ┌──────────┐    ┌──────────┐                                │  │
│  │   │ Broker 1 │    │ Broker 2 │    │ Broker 3 │    ┌─────────────┐             │  │
│  │   │  :9092   │    │  :9093   │    │  :9094   │    │  Zookeeper  │             │  │
│  │   │  :9192   │    │  :9193   │    │  :9194   │    │    :2181    │             │  │
│  │   │  (SSL)   │    │  (SSL)   │    │  (SSL)   │    └─────────────┘             │  │
│  │   └──────────┘    └──────────┘    └──────────┘                                │  │
│  │   ✓ TLS/SSL шифрование          ✓ SASL/SCRAM-SHA-512 аутентификация           │  │
│  │   ✓ ACL авторизация             ✓ Replication Factor = 3                      │  │
│  └───────────────────────────────────────────────────────────────────────────────┘  │
│                              │                                                       │
│           ┌──────────────────┼──────────────────┐                                   │
│           ▼                  ▼                  ▼                                   │
│  ┌────────────────┐  ┌───────────────┐  ┌────────────────┐                         │
│  │ Filter Service │  │Kafka Connect  │  │Analytics Svc   │                         │
│  │ (фильтрация)   │  │ (File Sink)   │  │(рекомендации)  │                         │
│  └────────┬───────┘  └───────┬───────┘  └────────┬───────┘                         │
│           │                  │                   │                                   │
│           ▼                  ▼                   ▼                                   │
│  shop.products.filtered   /data/        analytics.recommendations                   │
│                                                                                      │
│  ┌───────────────────────────────────────────────────────────────────────────────┐  │
│  │                        MirrorMaker 2                                           │  │
│  │                 (репликация во вторичный кластер)                              │  │
│  └───────────────────────────────────────────────────────────────────────────────┘  │
│                              │                                                       │
│                              ▼                                                       │
│  ┌───────────────────────────────────────────────────────────────────────────────┐  │
│  │                     SECONDARY KAFKA CLUSTER (Backup)                           │  │
│  │   ┌────────────────┐    ┌──────────────┐                                      │  │
│  │   │ Broker Secondary│    │ Zookeeper-2  │                                      │  │
│  │   │     :9095      │    │    :2182     │                                      │  │
│  │   └────────────────┘    └──────────────┘                                      │  │
│  └───────────────────────────────────────────────────────────────────────────────┘  │
│                                                                                      │
│  ┌───────────────────────────────────────────────────────────────────────────────┐  │
│  │                              МОНИТОРИНГ                                        │  │
│  │   ┌────────────┐    ┌─────────┐    ┌──────────────┐                           │  │
│  │   │ Prometheus │───▶│ Grafana │    │ Alertmanager │                           │  │
│  │   │   :9090    │    │  :3000  │    │    :9096     │                           │  │
│  │   └─────┬──────┘    └─────────┘    └──────────────┘                           │  │
│  │         │                                                                      │  │
│  │   ┌─────┴──────────────────────────────────────────────────────┐              │  │
│  │   │  JMX Exporter (:7071-7073)  │  Kafka Exporter (:9308)      │              │  │
│  │   └────────────────────────────────────────────────────────────┘              │  │
│  └───────────────────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

## Используемые технологии

### Kafka Cluster

| Компонент | Версия | Описание |
|-----------|--------|----------|
| Apache Kafka | 7.5.0 (Confluent) | Распределенная платформа потоковой передачи |
| Zookeeper | 7.5.0 (Confluent) | Координация кластера |
| Schema Registry | 7.5.0 (Confluent) | Управление схемами данных |
| Kafka Connect | 7.5.0 (Confluent) | Интеграция с внешними системами |
| MirrorMaker 2 | 7.5.0 (Confluent) | Репликация между кластерами |
| Kafdrop | 4.0.1 | Web UI для Kafka |

### Безопасность

| Механизм | Описание |
|----------|----------|
| TLS/SSL | Шифрование соединений (порты 9192-9194) |
| SASL/SCRAM-SHA-512 | Аутентификация пользователей |
| ACL | Авторизация доступа к топикам |

### Мониторинг

| Компонент | Версия | Описание |
|-----------|--------|----------|
| Prometheus | 2.47.0 | Сбор и хранение метрик |
| Grafana | 10.1.0 | Визуализация и дашборды |
| Alertmanager | 0.26.0 | Управление алертами |
| JMX Exporter | 0.20.0 | Экспорт JVM/Kafka метрик |
| Kafka Exporter | latest | Экспорт consumer lag метрик |

### Приложения

| Сервис | Язык | Описание |
|--------|------|----------|
| Shop API | Python 3.11 / FastAPI | Управление товарами |
| Client API | Python 3.11 / FastAPI | Управление клиентами и заказами |
| Filter Service | Python 3.11 | Фильтрация запрещенных товаров |
| Analytics Service | Python 3.11 | Генерация рекомендаций |

## Структура проекта

```
shop/
├── docker-compose.yml              # Конфигурация всех сервисов
├── README.md                       # Документация
│
├── shop-api/                       # Shop API (товары)
├── client-api/                     # Client API (клиенты, заказы)
├── filter-service/                 # Фильтрация запрещённых товаров
├── analytics-service/              # Аналитика и рекомендации
│
├── secrets/                        # Безопасность
│   ├── certs/                      # SSL сертификаты
│   ├── broker_jaas.conf            # JAAS для брокеров
│   └── *.properties                # Клиентские конфигурации
│
├── config/
│   └── mm2.properties              # Конфигурация MirrorMaker 2
│
├── monitoring/
│   ├── prometheus/                 # Prometheus конфигурация
│   ├── grafana/                    # Grafana дашборды
│   ├── alertmanager/               # Alertmanager конфигурация
│   └── jmx-exporter/               # JMX Exporter
│
├── scripts/
│   └── generate-certs.sh           # Генерация SSL сертификатов
│
└── data/
    └── connect/                    # Данные Kafka Connect (filtered products)
```

## Инструкция по запуску

### Предварительные требования

- Docker Desktop 4.x+
- Docker Compose v2
- OpenSSL
- Java keytool (входит в JDK)
- Минимум 12GB RAM
- curl

### Шаг 1: Генерация SSL сертификатов

```bash
cd /Users/amadrakhimov/shop/shop
chmod +x scripts/generate-certs.sh
./scripts/generate-certs.sh
```

### Шаг 2: Запуск платформы

```bash
docker compose up -d
```

### Шаг 3: Проверка статуса

```bash
# Проверка контейнеров
docker compose ps

# Проверка логов
docker compose logs -f

# Проверка топиков
docker compose exec broker-1 kafka-topics --bootstrap-server localhost:9092 --list
```

### Шаг 4: Доступ к интерфейсам

| Сервис | URL | Логин/Пароль |
|--------|-----|--------------|
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | - |
| Alertmanager | http://localhost:9096 | - |
| Kafdrop | http://localhost:9000 | - |
| Schema Registry | http://localhost:8081 | - |
| Kafka Connect | http://localhost:8083 | - |
| Shop API Docs | http://localhost:8001/docs | - |
| Client API Docs | http://localhost:8002/docs | - |

## Пользователи и права доступа (ACL)

| Пользователь | Пароль | Права доступа |
|--------------|--------|---------------|
| admin | admin-secret | Super User (полный доступ) |
| shop-producer | shop-producer-secret | Write: shop.products, shop.inventory |
| client-producer | client-producer-secret | Write: client.customers, client.orders |
| filter-service | filter-secret | Read: shop.products, Write: shop.products.filtered |
| connect-worker | connect-secret | Read: shop.products.filtered, All: connect-* |
| analytics-service | analytics-secret | Read: shop.products.filtered, client.orders, Write: analytics.recommendations |
| mirror-maker | mirror-secret | Read: все топики |

## Топики Kafka

| Топик | Partitions | Replication | Описание |
|-------|------------|-------------|----------|
| shop.products | 3 | 3 | События о товарах |
| shop.products.filtered | 3 | 3 | Отфильтрованные товары |
| shop.inventory | 3 | 3 | События инвентаря |
| client.customers | 3 | 3 | События о клиентах |
| client.orders | 3 | 3 | События о заказах |
| analytics.recommendations | 3 | 3 | Рекомендации |

## Компоненты системы

### 1. Filter Service (Фильтрация товаров)

Фильтрует запрещённые товары на основе:
- **Ключевых слов**: запрещённый, нелегальный, контрафакт, и др.
- **Категорий**: оружие, наркотики, контрафакт

**Поток данных:**
```
shop.products → Filter Service → shop.products.filtered
```

### 2. Kafka Connect (File Sink)

Записывает отфильтрованные товары в файл:
```
shop.products.filtered → /data/connect/filtered-products.txt
```

### 3. Analytics Service (Рекомендации)

Генерирует рекомендации на основе:
- Популярности товаров
- Категорий товаров
- Ценовых сегментов

**Поток данных:**
```
shop.products.filtered + client.orders → Analytics Service → analytics.recommendations
```

### 4. MirrorMaker 2 (Репликация)

Реплицирует топики во вторичный кластер:
```
Primary Cluster → MirrorMaker 2 → Secondary Cluster (broker-secondary:9095)
```

Реплицируемые топики:
- shop.products.filtered
- client.orders
- analytics.recommendations

## Мониторинг

### Grafana Dashboard

Дашборд "Kafka Cluster Overview" включает:
- Active Brokers
- Offline/Under-Replicated Partitions
- Messages In/Out Per Second
- Bytes In/Out Per Second
- Produce/Fetch Latency
- JVM Metrics
- Topic Metrics

### Alertmanager Alerts

| Alert | Severity | Описание |
|-------|----------|----------|
| KafkaBrokerDown | critical | Брокер недоступен |
| KafkaOfflinePartitions | critical | Есть offline партиции |
| KafkaUnderReplicatedPartitions | warning | Недостаточная репликация |
| KafkaNoActiveController | critical | Нет контроллера |
| KafkaHighProduceLatency | warning | Высокая задержка |
| ShopAPIDown | critical | Shop API недоступен |
| ClientAPIDown | critical | Client API недоступен |

## Примеры использования

### Создание товара

```bash
curl -X POST http://localhost:8001/products \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Смартфон XYZ",
    "description": "Современный смартфон",
    "price": 29999.99,
    "category": "Электроника",
    "stock": 100
  }'
```

### Проверка отфильтрованных товаров

```bash
docker compose exec broker-1 kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic shop.products.filtered \
  --from-beginning --max-messages 5
```

### Проверка рекомендаций

```bash
docker compose exec broker-1 kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic analytics.recommendations \
  --from-beginning --max-messages 5
```

### Проверка репликации (вторичный кластер)

```bash
docker compose exec broker-secondary kafka-topics \
  --bootstrap-server localhost:9095 --list
```

## Остановка платформы

```bash
# Остановка
docker compose down

# Остановка с удалением данных
docker compose down -v
```

## Troubleshooting

### Проверка ACL

```bash
docker compose exec broker-1 kafka-acls \
  --bootstrap-server localhost:9092 --list
```

### Проверка SCRAM пользователей

```bash
docker compose exec broker-1 kafka-configs \
  --bootstrap-server localhost:9092 \
  --describe --entity-type users
```

### Проверка Kafka Connect

```bash
curl http://localhost:8083/connectors
curl http://localhost:8083/connectors/file-sink-filtered-products/status
```

### Логи сервисов

```bash
docker compose logs -f filter-service
docker compose logs -f analytics-service
docker compose logs -f mirror-maker
docker compose logs -f kafka-connect
```

## Дополнительные материалы

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Confluent Platform Security](https://docs.confluent.io/platform/current/security/index.html)
- [MirrorMaker 2 Guide](https://kafka.apache.org/documentation/#georeplication)
- [Kafka Connect](https://kafka.apache.org/documentation/#connect)
