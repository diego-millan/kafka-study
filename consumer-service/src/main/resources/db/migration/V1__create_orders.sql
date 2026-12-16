-- Tabela gravada pelo consumer-service a partir dos eventos do tópico orders.
CREATE TABLE orders (
    order_id        UUID          PRIMARY KEY,                 -- vem do evento; a PK impede duplicar o mesmo pedido
    customer_id     VARCHAR(50)   NOT NULL,                    -- também é a key da mensagem no Kafka
    amount          NUMERIC(12,2) NOT NULL,
    created_at      TIMESTAMPTZ   NOT NULL,                    -- quando o pedido foi criado (producer)
    kafka_partition INT           NOT NULL,                    -- didático: partição de origem
    kafka_offset    BIGINT        NOT NULL,                    -- didático: offset na partição
    processed_at    TIMESTAMPTZ   NOT NULL                     -- quando o consumer gravou
);

CREATE INDEX idx_orders_customer_id ON orders (customer_id);
