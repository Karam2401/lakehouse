# Отчёт по лабораторной работе: Lakehouse (TPC-H Q10 — Returned Item Reporting)

## 1. Стек и окружение
* **ОС:** macOS (Docker Desktop)
* **Стек:** Trino 476, Lakekeeper, MinIO, Apache Iceberg
* **BI-инструмент:** Metabase (подключён к Trino в общей Docker-сети `lakehouse-net`)
* **Набор данных:** TPC-H SF1

---

## 2. Архитектура слоёв
Развёрнуты и заполнены 3 слоя хранилища данных:
* **Bronze (`bronze.lakehouse`):** сырые таблицы `lineitem`, `orders`, `customer`, `nation`.
* **Silver (`silver.lakehouse.returned_orders`):** очищенные и объединённые данные о возвращённых заказах (**114 705 строк**, время создания — **5.1 с**).
* **Gold (`gold.lakehouse.q10_top20_returns`):** итоговая витрина топ-20 клиентов по возвратам для запроса TPC-H Q10 (время создания — **1.2 с**).

---

## 3. Сравнение кодеков сжатия (GZIP vs ZSTD) на слое Bronze

### Размеры таблиц слоя Bronze

| Таблица | Размер GZIP, МБ | Размер ZSTD, МБ |
|---|---|---|
| `bronze.lineitem` | 142.6 | 146.2 |
| `bronze.orders` | 33.5 | 35.0 |
| `bronze.customer` | 7.7 | 7.8 |
| `bronze.nation` | 0 | 0 |
| **Итого Bronze** | **183.8 МБ** | **189.0 МБ** |

### Результаты бенчмаркинга запроса TPC-H Q10

| Сжатие на Bronze | Время запроса Q10 | Размер Bronze, МБ | Вывод |
|---|---|---|---|
| **GZIP** | **1.7 с** | 183.8 | Даёт чуть лучшее сжатие (~на 5.2 МБ меньше), но требует больше ресурсов CPU на сжатие и распаковку при больших объёмах. |
| **ZSTD** | **1.8 с** (повторный) / **6.1 с** (первый холодный) | 189.0 | Почти такой же размер (+2.8%), но обеспечивает лучший баланс скорости и сжатия; первый запуск был дольше из-за прогрева кэша и метаданных после пересоздания таблиц. |

### Проверка чистого времени выполнения через `system.runtime.queries`
```sql
SELECT
    state,
    date_diff('millisecond', started, "end") / 1000.0 AS elapsed_sec,
    substring(query, 1, 60) AS query_start
FROM system.runtime.queries
WHERE query LIKE '%extendedprice%'
ORDER BY created DESC
LIMIT 10;
```
**Зафиксированные значения `elapsed_sec`:**
* Запуск Q10 на `GZIP`: **`1.7` с**
* Первый («холодный») запуск Q10 на `ZSTD`: **`6.1` с**
* Повторный («тёплый») запуск Q10 на `ZSTD`: **`1.8` с**
* Создание витрины `gold.lakehouse.q10_top20_returns`: **`1.2` с**
* Создание таблицы `silver.lakehouse.returned_orders`: **`5.1` с**

---

## 4. Возможности Apache Iceberg (Schema Evolution и Time Travel)

### Зачем нужен Lakehouse, а не обычная БД
Обычные реляционные БД (OLTP) плохо справляются с аналитикой по большим объёмам данных и дороги в масштабировании. Lakehouse объединяет дешевизну и масштабируемость объектного хранилища (MinIO/S3) с возможностями хранилища данных (ACID-транзакции, Schema Evolution, Time Travel) через открытый формат Apache Iceberg.

### Schema Evolution
В таблицу слоя Silver добавлена новая колонка:
```sql
ALTER TABLE silver.lakehouse.returned_orders ADD COLUMN comment_note varchar;
```
В Apache Iceberg операция обновила только метаданные таблицы без перезаписи существующих Parquet-файлов на диске. Для ранее загруженных 114 705 строк новая колонка по умолчанию возвращает `NULL`.

### Time Travel
Проверка доступных снапшотов таблицы:
```sql
SELECT snapshot_id, committed_at FROM silver.lakehouse."returned_orders$snapshots";
```
* **Snapshot ID:** `7993784788637988127`
* **Время коммита:** `2026-12-23 14:12:55.694 +0300`

Чтение состояния таблицы на момент конкретного снапшота:
```sql
SELECT count(*) FROM silver.lakehouse.returned_orders FOR VERSION AS OF 7993784788637988127;
```
**Результат:** **`114 705` строк**.

Для полного отката таблицы к состоянию снапшота используется процедура:
```sql
CALL silver.system.rollback_to_snapshot('lakehouse', 'returned_orders', 7993784788637988127);
```

---

## 5. Интеграция с BI-инструментом (Metabase) и логи терминала

### Запуск контейнера Metabase
```bash
docker run -d -p 3000:3000 --name metabase --network lakehouse-net metabase/metabase
```

### Диагностика и настройка сети Docker (выводы терминала)

1. **Проверка Docker-сети, в которой работает `trino`:**
```text
maryryryp@MacBook-Air lakehouse % docker inspect trino --format '{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{"\n"}}{{end}}'
lakehouse-net
```

2. **Проверка подключения `metabase` к сети `lakehouse-net`:**
```text
maryryryp@MacBook-Air lakehouse % docker network connect lakehouse-net metabase
Error response from daemon: endpoint with name metabase already exists in network lakehouse-net
```
*(Подтверждено, что `metabase` уже находится в одной сети с `trino`.)*

3. **Проверка статуса контейнера `trino` и сетевой доступности:**
```text
maryryryp@MacBook-Air lakehouse % docker ps --filter "name=trino"
CONTAINER ID   IMAGE     COMMAND   CREATED   STATUS    PORTS     NAMES
maryryryp@MacBook-Air lakehouse % 
docker exec metabase curl -s http://trino:8080/v1/info || docker exec metabase wget -qO- http://trino:8080/v1/info
wget: bad address 'trino:8080'
```
*(Выявлена причина ошибки `UnknownHostException: trino` — контейнер `trino` был остановлен.)*

4. **Запуск `trino` и проверка ответа:**
```bash
docker start trino
docker exec metabase wget -qO- http://trino:8080/v1/info
```
После запуска получен JSON-ответ со статусом `"starting": false`, что подтвердило готовность Trino к приёму запросов от Metabase.

### Параметры подключения в Metabase (Starburst / Trino)
* **Отображаемое имя:** `Trino Bronze`
* **Host:** `trino`
* **Port:** `8080`
* **Catalog:** `bronze`
* **Schema:** `lakehouse`
* **Username:** `admin`
* **Password:** *(пусто)*
* **SSL:** выключен

**Результат:** Подключение успешно установлено, в интерфейсе Metabase отображаются все 4 таблицы слоя Bronze: `Customer`, `Lineitem`, `Nation`, `Orders`.
