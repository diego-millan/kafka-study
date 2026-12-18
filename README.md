# Kafka Study

Projeto de estudo de Kafka com Kotlin e Spring.

Fluxo: cliente -> producer-api (REST) -> tópico Kafka `orders` -> consumer-service -> Postgres

## Estrutura

- `docker-compose.yml`: Kafka (KRaft, porta 9092), Postgres (5432) e Kafka UI (8089)
- `producer-api/`: API REST que publica no Kafka (porta 8080)
- `consumer-service/`: consome do Kafka, grava no Postgres, trata erros com retry e DLT e reprocessa a DLT (porta 8081)
- `docs/resumo-do-projeto.md`: **comece por aqui**: visão geral, o que cada camada ensina, testes e o que ficou de fora
- `docs/modelagem.md`: tabela e classes planejadas
- `docs/consumer-erros-e-retry.md`: onde cada erro acontece e como o retry funciona

## Comandos Docker

Rode os comandos `docker compose` dentro desta pasta.

### Ver o estado

| Comando | O que faz |
|---|---|
| `docker compose ps` | Containers deste projeto e se estão up |
| `docker ps` | Todos os containers rodando (`-a` inclui os parados) |
| `docker stats` | CPU e memória ao vivo |
| `docker logs -f study-kafka` | Logs do Kafka em tempo real (`--tail 50` mostra as últimas linhas) |
| `docker logs -f study-postgres` | Logs do Postgres em tempo real |
| `docker inspect study-kafka` | Detalhes completos em JSON (portas, rede, variáveis) |

### Controlar

| Comando | O que faz |
|---|---|
| `docker compose up -d` | Sobe tudo em segundo plano |
| `docker compose stop` / `docker compose start` | Pausa e retoma, mantendo os dados |
| `docker compose restart kafka` | Reinicia só um serviço |
| `docker compose down` | Remove os containers (os tópicos se perdem, pois não há volumes) |
| `docker compose down -v` | Remove também os volumes |

### Postgres

```bash
# Abre o SQL no banco (\dt lista as tabelas, \q sai)
docker exec -it study-postgres psql -U study -d orders
```

Conexão pelo Spring: `jdbc:postgresql://localhost:5432/orders`, usuário `study`, senha `study`.

### Kafka

```bash
# Listar tópicos
docker exec study-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list

# Criar tópico
docker exec study-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic orders --partitions 3

# Ver partições e líderes
docker exec study-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic orders

# Ler as mensagens do tópico (Ctrl+C para sair)
docker exec -it study-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --property print.key=true --property print.partition=true

# Ver grupos de consumidores e o atraso (lag)
docker exec study-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --list
```

Sem volumes, um `docker compose down` apaga os tópicos. Não precisa recriar à mão: ao subir, o
producer-api cria o `orders` sozinho (bean `NewTopic` em `config/KafkaTopicConfig.kt`).

## Rodar o producer-api

```bash
docker compose up -d          # 1. infra (na raiz do projeto)
cd producer-api
./gradlew bootRun             # 2. API em http://localhost:8080
```

O tópico `orders` (3 partições) é criado pela própria API ao subir, se ainda não existir.
Para conferir: `docker exec study-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders`

## Como testar o envio

Use `/orders` **sem barra no final** (`/orders/` dá 404) e sempre envie `Content-Type` e corpo JSON.

### 1. Enviar um pedido

```bash
curl -i -X POST 'localhost:8080/orders' \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"cli-1","amount":99.90}'
```

Resposta esperada: `202 Accepted` com `{"orderId":"..."}`.

### 2. Ver o que chegou no Kafka

Em outro terminal, deixe o consumer aberto (Ctrl+C para sair). Ele mostra partição e key de cada mensagem:

```bash
docker exec -it study-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --property print.key=true --property print.partition=true
```

Nos logs da API aparece também a confirmação do broker:
`Publicado orderId=... key=cli-1 topic=orders partition=0 offset=0`

### 3. Ver key e partição na prática

Mesma key: todas caem na mesma partição, com offsets em sequência.

```bash
for i in 1 2 3 4 5 6; do
  curl -s -o /dev/null -X POST localhost:8080/orders \
    -H 'Content-Type: application/json' \
    -d "{\"customerId\":\"cli-1\",\"amount\":$i.50}"
done
```

Keys diferentes: podem se espalhar pelas partições.

```bash
for c in cli-2 cli-3 cli-4; do
  curl -s -o /dev/null -X POST localhost:8080/orders \
    -H 'Content-Type: application/json' \
    -d "{\"customerId\":\"$c\",\"amount\":10}"
done
```

### 4. Testar os erros (400 com `errorMessage`)

```bash
# campos inválidos
curl -s -X POST localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"","amount":0}'

# campo ausente
curl -s -X POST localhost:8080/orders -H 'Content-Type: application/json' -d '{}'

# sem corpo
curl -s -X POST localhost:8080/orders -H 'Content-Type: application/json'

# tipo errado
curl -s -X POST localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"c1","amount":"abc"}'
```

### 5. Conferir as partições do tópico

```bash
docker exec study-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic orders
```

## Testes automatizados

```bash
cd producer-api
./gradlew test     # roda os testes e gera o relatório de cobertura (JaCoCo)
```

Relatório: `producer-api/build/reports/jacoco/test/html/index.html`

| Classe de teste | Casos | O que cobre |
|---|---|---|
| `OrderControllerTest` | 11 | status 202, 400 e 503, mensagens de erro, publicação do evento (service simulado) |
| `OrderServiceTest` | 8 | tópico, key = `customerId`, resultado com partição, falhas do broker e contadores |
| `OrderMetricsTest` | 2 | contadores `orders.published` e `orders.publish.failed` |
| `KafkaTopicConfigTest` | 2 | nome, 3 partições e 1 réplica do tópico |
| `OrderPublishIntegrationTest` | 4 | API + Kafka embarcado de verdade (ver "Teste de integração do producer") |
| `ProducerApiApplicationTests` | 1 | o contexto do Spring sobe |

Total: 28 testes. Nenhum precisa do Docker: os unitários simulam o `KafkaTemplate` e o de integração usa Kafka embarcado.

## Interface gráfica: Kafka UI

Sobe junto com `docker compose up -d`. Abra **http://localhost:8089** (cluster `study`).

| Onde clicar | O que você vê |
|---|---|
| **Topics** > `orders` > **Messages** | chave, partição, offset e o JSON de cada mensagem (ligue o auto-refresh para ver chegando) |
| **Topics** > `orders.DLT` > **Messages** | as mensagens mortas, com os cabeçalhos `kafka_dlt-*` (motivo do erro) |
| **Consumers** > `orders-consumer` | membros, offset por partição e o **lag** (0 = em dia) |

Como o Kafka da Kafka UI roda em outro container, o broker tem um segundo endereço, só para containers: `study-kafka:29092`
(listener `INTERNAL`). Os apps na sua máquina continuam usando `localhost:9092`, sem mudança.
Dica: para ver a fila andando, `for i in $(seq 1 20); do curl -s -X POST localhost:8080/orders -H 'Content-Type: application/json' -d "{\"customerId\":\"c$i\",\"amount\":$i}" >/dev/null; sleep 1; done`.
Sem volumes: `docker compose down` apaga as mensagens (os apps recriam os tópicos ao subir).

## Fluxo completo (producer -> Kafka -> consumer -> Postgres)

```bash
docker compose up -d
(cd producer-api && ./gradlew bootRun)      # terminal 1, porta 8080
(cd consumer-service && ./gradlew bootRun)  # terminal 2, porta 8081

curl -X POST localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"cli-1","amount":99.90}'

docker exec -it study-postgres psql -U study -d orders \
  -c 'select customer_id, amount, kafka_partition, kafka_offset from orders'

# atraso (lag) do consumer: deve ficar em 0
docker exec study-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group orders-consumer
```

## Rodar o consumer-service

```bash
docker compose up -d          # Kafka e Postgres precisam estar de pé
cd consumer-service
./gradlew bootRun             # http://localhost:8081
```

Ao subir, o Flyway cria a tabela `orders` sozinho (`src/main/resources/db/migration/V1__create_orders.sql`).
O `OrderListener` (`@KafkaListener`) lê do tópico `orders` e grava cada mensagem na tabela.
A gravação é idempotente: `INSERT ... ON CONFLICT (order_id) DO NOTHING`. Se a mesma mensagem chegar duas vezes,
a segunda é ignorada (log `Duplicado ignorado`) e a linha original não muda.

Se a gravação falhar (ex.: Postgres parado), o `DefaultErrorHandler` tenta de novo após 1s, 2s e 4s
(`app.kafka.retry.*` no `application.yml`). Violação de dados e JSON inválido não são repetidos.
Esgotados os retries (ou em erro sem retry), a mensagem vai para o tópico `orders.DLT` (Dead Letter Topic, 3 partições)
com o motivo do erro nos cabeçalhos `kafka_dlt-*`, e o consumer segue para a próxima.
Detalhes de onde cada erro acontece: [docs/consumer-erros-e-retry.md](docs/consumer-erros-e-retry.md).

### Testando duplicado, JSON quebrado e banco fora do ar

Com `docker compose up -d` e o consumer rodando. O producer gera o `orderId` sozinho, então para repetir um
pedido publicamos direto no tópico com o console producer (formato `chave|valor`):

```bash
ID=$(cat /proc/sys/kernel/random/uuid)
J="{\"orderId\":\"$ID\",\"customerId\":\"e2e-1\",\"amount\":10.50,\"createdAt\":\"2026-12-16T18:00:00Z\"}"

# 1) o mesmo pedido duas vezes e 2) um JSON quebrado
printf 'e2e-1|%s\ne2e-1|%s\ne2e-bad|isto nao e json\n' "$J" "$J" | docker exec -i study-kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders \
  --property parse.key=true --property key.separator='|'

# banco: 1 linha para o pedido; o log do consumer mostra "Duplicado ignorado"
docker exec study-postgres psql -U study -d orders -c "select count(*) from orders where order_id='$ID'"

# ver a DLT (os cabeçalhos kafka_dlt-* trazem o motivo do erro)
docker exec study-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders.DLT --from-beginning --timeout-ms 8000 --property print.key=true --property print.headers=true
```

3) **Banco fora do ar:** `docker stop study-postgres`, publique um pedido válido (mesmo comando acima, com outro
`orderId`) e acompanhe no log as tentativas (`Falha ao processar ... tentativa 1..4`). Esgotadas, o pedido vai para
`orders.DLT`. Depois `docker start study-postgres`: o consumer volta a gravar sozinho.
Dica: rode o consumer com `SPRING_DATASOURCE_HIKARI_CONNECTION_TIMEOUT=3000` para cada tentativa falhar em 3s, em vez de 30s.

### Reprocessando a DLT

Depois de corrigir a causa (ex.: `docker start study-postgres`), reenvie as mensagens da `orders.DLT` para `orders`:

```bash
curl -X POST localhost:8081/dlt/reprocess
# {"read":2,"resent":1,"skippedNotReplayable":1,"skippedLimitReached":0}
```

| Campo | Significado |
|---|---|
| `read` | Mensagens novas lidas da DLT nesta chamada |
| `resent` | Reenviadas para `orders` (mesma chave e valor, cabeçalho `reprocess-count` +1) |
| `skippedNotReplayable` | JSON quebrado ou dado inválido: reenviar falharia de novo, exige correção manual |
| `skippedLimitReached` | Já reenviadas 2 vezes (`app.kafka.dlt.max-reprocess`) e voltaram à DLT: evita loop |

- Cada chamada só lê o que ainda não foi tratado (grupo `orders-dlt-reprocessor`): chamar de novo devolve `read: 0`.
- As mensagens não são apagadas da DLT, só têm o offset confirmado. Para vê-las, use o `kafka-console-consumer` da seção acima.
- Reenviar um pedido que já está no banco é seguro: a gravação é idempotente (camada 4a).
- Se o Kafka falhar durante o envio, o endpoint responde `502` e a mensagem não confirmada continua pendente.
- Para ver o cabeçalho no tópico: `kafka-console-consumer.sh ... --topic orders --from-beginning --property print.headers=true`.

### Métricas e lag (Actuator)

O consumer expõe `health` e `metrics` em `localhost:8081/actuator`. O Spring Kafka já publica as métricas do consumer do Kafka, sem código extra:

```bash
curl localhost:8081/actuator/health
curl localhost:8081/actuator/metrics                                                  # lista todas
curl localhost:8081/actuator/metrics/kafka.consumer.fetch.manager.records.lag.max    # lag máximo (mensagens atrás)
curl localhost:8081/actuator/metrics/kafka.consumer.fetch.manager.records.consumed.total  # lidas desde que subiu
curl localhost:8081/actuator/metrics/spring.kafka.listener                           # tempo gasto no listener
```

O lag é a distância entre a última mensagem do tópico e a que o consumer já leu: 0 = em dia. Para ver por partição, use o Kafka:
`docker exec study-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group orders-consumer`.

#### Contadores próprios

Além das métricas do Kafka, o consumer conta o que fez (desde que subiu; zera ao reiniciar):

| Métrica | Quando sobe |
|---|---|
| `orders.saved` | pedido novo gravado no banco |
| `orders.duplicates` | pedido repetido ignorado (idempotência) |
| `orders.dlt.published` | mensagem publicada na `orders.DLT` |
| `orders.dlt.reprocessed` | por mensagem no `POST /dlt/reprocess`; use a tag `result` |

```bash
curl localhost:8081/actuator/metrics/orders.saved
curl localhost:8081/actuator/metrics/orders.duplicates
curl localhost:8081/actuator/metrics/orders.dlt.published
curl 'localhost:8081/actuator/metrics/orders.dlt.reprocessed?tag=result:resent'   # ou not_replayable, limit_reached
```

### Teste de integração do producer

`integration/OrderPublishIntegrationTest` sobe a API inteira com **Kafka embarcado** (sem Docker) e lê o tópico `orders` para conferir
o que foi gravado: chave = `customerId`, mesmo `orderId` devolvido pela API, mesma partição para o mesmo cliente, 400 sem publicar nada
e o contador `orders.published`. Rode só ele: `cd producer-api && ./gradlew test --tests '*OrderPublishIntegrationTest'`.

### Métricas do producer (Actuator)

O producer-api expõe `health` e `metrics` em `localhost:8080/actuator`. O Spring Kafka já publica as métricas do producer do Kafka (85 delas), e há dois contadores próprios:

| Métrica | Quando sobe |
|---|---|
| `orders.published` | o broker confirmou a gravação |
| `orders.publish.failed` | o envio falhou (na hora ou depois de aceito) |

```bash
curl localhost:8080/actuator/metrics/orders.published
curl localhost:8080/actuator/metrics/orders.publish.failed
curl localhost:8080/actuator/metrics/kafka.producer.record.send.total   # total enviado, medido pelo cliente Kafka
```

Atenção: o `202` da API **não** garante que o Kafka gravou (o envio é assíncrono). Se o Kafka cair com o producer já aquecido, a API ainda responde 202 e a falha só aparece ~2 min depois (`orders.publish.failed` e o log `publicacao_falhou`). Um contador com valor 0 só aparece depois do 1º incremento (senão dá 404).

### Logs do producer

Mesmo padrão `evento=<nome>` do consumer:

| Nível | Evento | Quando |
|---|---|---|
| INFO | `pedido_publicado` | Kafka confirmou a gravação (traz partition e offset) |
| WARN | `requisicao_invalida` | 400: erro do cliente, não do sistema |
| ERROR | `publicacao_falhou` | o broker recusou o envio depois de aceito |
| ERROR | `kafka_indisponivel` | Kafka fora do ar: a API responde **503** (antes era um 500 genérico) |

### Logs do consumer

Toda linha de log importante tem `evento=<nome>` e campos `chave=valor`, fáceis de filtrar (`grep evento=enviado_dlt`).

| Nível | Quando | Eventos |
|---|---|---|
| INFO | fluxo normal | `pedido_gravado`, `dlt_reenviada`, `dlt_resumo` |
| WARN | anomalia que o sistema já tratou | `pedido_duplicado`, `falha_tentativa`, `dlt_ignorada` |
| ERROR | alguém precisa olhar | `enviado_dlt` (mensagem foi para a DLT), `dlt_reprocesso_falhou` |

Exemplo: `grep "evento=" consumer.log` mostra a história de cada mensagem pelo `partition` e `offset`.

Ver a tabela:

```bash
docker exec -it study-postgres psql -U study -d orders -c '\d orders' -c 'select * from orders'
```

Teste de integração do consumer (`integration/OrderFlowIntegrationTest`): sobe o Spring inteiro com **Kafka embarcado** (broker
dentro do teste, sem Docker) e Postgres descartável, e confere o fluxo real: mensagem válida grava, duplicada não duplica,
JSON quebrado vai para a `orders.DLT` sem travar o consumer. Rode só ele com `./gradlew test --tests '*OrderFlowIntegrationTest'`.

Testes do consumer: `cd consumer-service && ./gradlew test`. O `OrderRepositoryTest` sobe um Postgres descartável
(Testcontainers), então precisa do Docker daemon rodando, mas não do `docker compose up`.
