В Open Source-версии ClickHouse (на базе `ReplicatedMergeTree` и `Distributed`) репликация по умолчанию работает асинхронно, что обеспечивает итоговую согласованность (eventual consistency) [[Data Replication](https://clickhouse.com/docs/concepts/core-concepts/academic-overview#3-6-data-replication)]. Для гарантии строгой согласованности при записи и чтении используются специальные настройки и команды.

---

### Пример на кластере 12 нод (4 шарда х 3 реплики)

В Open Source версии (`ReplicatedMergeTree` + `Distributed`) согласованность настраивается на уровне каждого из 4 шардов с помощью параметров кворума и репликации [[Server setup](https://clickhouse.com/docs/guides/oss/deployment-and-scaling/examples/2-shards-2-replicas#server-setup); [insert_quorum](https://clickhouse.com/docs/reference/settings/session-settings/insert-quorum#page-title)].

### Базовая конфигурация кластера (4 шарда × 3 реплики)

Для корректной работы репликации и распределения данных в конфигурации `<remote_servers>` задаются 4 блока `<shard>`, в каждом из которых указываются 3 блока `<replica>` и параметр `<internal_replication>true</internal_replication>` [[Server setup](https://clickhouse.com/docs/guides/oss/deployment-and-scaling/examples/2-shards-2-replicas#server-setup)].

* При `internal_replication = true` таблица `Distributed` записывает данные только на одну здоровую реплику каждого шарда, а `ReplicatedMergeTree` автоматически реплицирует их на две оставшиеся реплики через ClickHouse Keeper [[Distributed writing](https://clickhouse.com/docs/reference/engines/table-engines/special/distributed#distributed-writing-data)].
* Если оставить `false` (по умолчанию), `Distributed` будет писать во все 3 реплики самостоятельно без проверки их консистентности, что со временем приведет к расхождению данных [[Distributed writing](https://clickhouse.com/docs/reference/engines/table-engines/special/distributed#distributed-writing-data)].

---

### Согласованность на запись (Write Consistency)

В рамках каждого шарда из 3 реплик вы можете гарантировать запись на большинство нод до возврата ответа клиенту:

| Параметр | Значение для 3 реплик | Как работает |
|---|---|---|
| `insert_quorum` | `'auto'` (или `2`) | При `'auto'` кворум вычисляется как `3 / 2 + 1 = 2` реплики на шард. Вставка считается успешной только после записи на 2 реплики; при сбое данные удаляются со всех реплик [[insert_quorum](https://clickhouse.com/docs/reference/settings/session-settings/insert-quorum#page-title)]. |
| `insert_quorum_parallel` | `0` (по умолчанию `1`) | Отключает параллельные кворумные вставки и линеаризует их. Обязательно для работы `select_sequential_consistency = 1` в OSS [[select_sequential_consistency](https://clickhouse.com/docs/reference/settings/session-settings/other#select_sequential_consistency)]. |

---

### Согласованность на чтение (Read Consistency)

При чтении через `Distributed`-таблицу запрос перенаправляется на одну реплику каждого из 4 шардов (по умолчанию предпочтение отдается локальной реплике) [[Table shards and replicas](https://clickhouse.com/docs/guides/oss/deployment-and-scaling/shards#what-are-table-replicas-in-clickhouse)]. Чтобы гарантировать чтение самых свежих данных (read-after-write), применяются три подхода (в порядке предпочтения):

1. **Запись и чтение через одну и ту же ноду (сессию)**
   Используйте нативный протокол или HTTP-сессию с привязкой к одной реплике. В этом случае чтение происходит с той же ноды, куда шла запись, и данные всегда актуальны [[Sequential consistency](https://clickhouse.com/docs/get-started/migrate/postgres/appendix#sequential-consistency); [Read consistency](https://clickhouse.com/docs/resources/support-center/knowledge-base/data-management/read-consistency#page-title)].

2. **Ручная синхронизация реплики перед чтением**
   Если запись и чтение распределены по разным репликам (например, через балансировщик), перед запросом `SELECT` выполните синхронизацию метаданных на целевой реплике [[Sequential consistency](https://clickhouse.com/docs/get-started/migrate/postgres/appendix#sequential-consistency); [Read consistency](https://clickhouse.com/docs/resources/support-center/knowledge-base/data-management/read-consistency#page-title)]:
   ```sql
   SYSTEM SYNC REPLICA db.table_name LIGHTWEIGHT;
   ```

3. **Последовательная согласованность (`select_sequential_consistency = 1`)**
   Запрещает выполнение `SELECT` на реплике, если она еще не получила все предыдущие кворумные вставки (в таком случае возвращается исключение) [[select_sequential_consistency](https://clickhouse.com/docs/reference/settings/session-settings/other#select_sequential_consistency)]:
   ```sql
   SELECT count() FROM db.table_name
   SETTINGS select_sequential_consistency = 1;
   ```
   В OSS этот режим работает только в связке с `insert_quorum = 'auto'` (или `2`) и `insert_quorum_parallel = 0` [[Sequential consistency](https://clickhouse.com/docs/get-started/migrate/postgres/appendix#sequential-consistency); [select_sequential_consistency](https://clickhouse.com/docs/reference/settings/session-settings/other#select_sequential_consistency)].
