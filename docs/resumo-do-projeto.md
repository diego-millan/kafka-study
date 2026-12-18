# Resumo do projeto

Projeto de estudo de Kafka com Kotlin e Spring Boot, construído camada por camada.

```
cliente --HTTP--> producer-api --> [orders, 3 partições] --> consumer-service --> Postgres
                   (8080)                  |                    (8081)
                                           +--> [orders.DLT]  <-- POST /dlt/reprocess
```

Para rodar e testar: [README](../README.md). Para ver a fila andando: Kafka UI em http://localhost:8089.

## O que cada camada ensina

| Camada | O que foi feito | Conceito de Kafka / Spring |
|---|---|---|
| Infra | Kafka (KRaft) e Postgres no Docker | broker, tópico, partições; sem Zookeeper |
| producer 1-4 | `POST /orders`, validação, `KafkaTemplate` | chave (`customerId`) define a partição; envio assíncrono; 202 = aceito, não gravado |
| producer: erros | `GlobalExceptionHandler` com `errorMessage` | 400 do cliente vs 503 do Kafka fora do ar |
| consumer 1-3 | `@KafkaListener`, JPA, Flyway | consumer group, offset, deserialização JSON |
| consumer 4a | `INSERT ... ON CONFLICT DO NOTHING` | Kafka entrega "pelo menos uma vez": o consumer precisa ser idempotente |
| consumer 4b | `DefaultErrorHandler` + `ExponentialBackOff` | retry bloqueia a partição enquanto espera |
| consumer 4c | `DeadLetterPublishingRecoverer` -> `orders.DLT` | erro sem retry (JSON) vs com retry (banco) |
| consumer 5 | `DltReader`, `DltReprocessor`, `POST /dlt/reprocess` | reprocessar com limite (`reprocess-count`) |
| 6 | Actuator, Micrometer, contadores próprios | lag, `orders.saved`, `orders.duplicates`, `orders.dlt.*` |
| 7 | logs `evento=...` com INFO / WARN / ERROR | ERROR = alguém precisa olhar |
| 8 | métricas do producer | `orders.published`, `orders.publish.failed` |
| 9 | testes de integração com Kafka embarcado | fluxo real sem mocks |
| Extra | Kafka UI no compose | listener interno `study-kafka:29092` para containers |

## Testes

- producer-api: 28 testes, 0 falhas. consumer-service: 70 testes, 0 falhas.
- Unitários (mocks, `MockConsumer`, `SimpleMeterRegistry`), repositório com Postgres descartável (Testcontainers) e integração com Kafka embarcado.
- Os testes de integração foram validados por mutação: quebrar de propósito a idempotência (consumer) ou a chave do Kafka (producer) faz o teste falhar.

## Achados que valem lembrar

- `save()` do Spring Data com id atribuído faz SELECT + UPDATE: um duplicado seria sobrescrito. A idempotência exige o `INSERT ... ON CONFLICT`.
- No Spring Kafka 4.x o nome padrão da DLT é `<tópico>-dlt`; aqui foi fixado em `orders.DLT`.
- Com o Kafka parado e o producer já "aquecido", a API ainda responde 202 e a falha só aparece ~2 min depois (log `publicacao_falhou`). Isso é consequência do envio assíncrono.
- Um contador com tag só existe depois do primeiro incremento (404 antes disso).

## Ficou de fora (ideias para continuar)

- Integração: retry com o banco caindo e reprocessamento da DLT; um teste producer + consumer juntos.
- Logs em JSON, `orderId` em todo log (MDC), alertas sobre os contadores de falha.
- Envio síncrono no producer (para o 202 significar "gravado") e `Dockerfile` para rodar os apps no compose.
- Volumes no compose para não perder dados ao recriar os containers.
