# Modelagem

A tabela `orders` já está implementada no consumer-service: migração `V1__create_orders.sql` (Flyway) e `OrderEntity`.
Única mudança em relação à proposta: as datas são `TIMESTAMPTZ` (com fuso), para casar com `Instant`.

## Tabela orders (Postgres, gravada pelo consumer-service)
| coluna       | tipo           | obs                                   |
|--------------|----------------|---------------------------------------|
| order_id     | UUID (PK)      | vem do evento; garante idempotencia   |
| customer_id  | VARCHAR(50)    | key da mensagem no Kafka              |
| amount       | NUMERIC(12,2)  |                                       |
| created_at   | TIMESTAMPTZ    | quando o pedido foi criado            |
| kafka_partition | INT         | partição de onde veio (didatico)      |
| kafka_offset | BIGINT         | offset da mensagem (didatico)         |
| processed_at | TIMESTAMPTZ    | quando o consumer gravou              |

## Classes
- producer-api: OrderRequest (entrada HTTP), OrderEvent (vai ao Kafka), OrderController, OrderService
- consumer-service: OrderEvent (mesmo formato), OrderEntity (@Entity da tabela), OrderRepository (JPA), OrderListener (@KafkaListener)
