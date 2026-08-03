## Схема потоков данных

Ниже показана схема, как данные идут от Kafka в Greenplum.

```mermaid
graph TD
    A[Kafka Topic: raw_events] -->|Consumer| B(Airflow DAG)
    B --> C{Greenplum: staging}
    C -->|Transform| D[Greenplum: core]
    D -->|Vault| E[Greenplum: Data Vault]
```

### Статистика пайплайна

Здесь мы можем использовать макросы, чтобы вставить данные, рассчитанные Python-скриптом при сборке.

{{ last_run_time }}
