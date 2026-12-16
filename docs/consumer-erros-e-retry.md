# Consumer: onde os erros acontecem e o que é repetido

Quando uma mensagem falha no `consumer-service`, o destino depende de **onde** ela falhou.

```
Kafka ──> [1. parse: ErrorHandlingDeserializer] ──> [2. OrderListener.consume] ──> insertIfAbsent (banco)
               falha de JSON                              falha de banco
               SEM retry                                  COM retry (1s, 2s, 4s)
```

## 1. Falha no parse (JSON inválido)
- Acontece **antes** do listener rodar.
- O `ErrorHandlingDeserializer` não deixa a exceção explodir no consumer: guarda o erro na própria mensagem, e o
  container entrega um `DeserializationException` ao error handler.
- Esse tipo é **sem retry** por padrão: o mesmo JSON quebrado falharia igual na segunda tentativa.

## 2. Falha no banco (`insertIfAbsent`)
- A exceção sobe do `consume` para o error handler.
- Aqui o **retry faz sentido**: o problema costuma ser temporário (Postgres parado, conexão caindo).
- Exceção: `DataIntegrityViolationException` (campo nulo, por exemplo) é marcada como **sem retry**,
  porque repetir não conserta o dado.

## Como o retry funciona na prática
O handler não chama o listener de novo por conta própria. Ele faz um *seek* (volta o offset da partição para a
mensagem que falhou), espera o intervalo do backoff e o consumer lê a mesma mensagem outra vez.

- Enquanto isso a **partição fica parada**: as mensagens seguintes dela esperam.
- As outras partições também esperam, porque a thread de consumo é uma só.
- Por isso o backoff é curto e limitado (3 retries, em vez de tentar para sempre).

## Quando os retries acabam (ou o erro é "sem retry")
A mensagem é entregue ao *recoverer*. Na camada 4c, ele a publica no tópico `orders.DLT` (Dead Letter Topic),
com o motivo do erro nos cabeçalhos, e o consumer segue para a próxima mensagem.

| Origem do erro | Retry? | Destino final |
|---|---|---|
| JSON inválido (parse) | não | `orders.DLT` |
| Violação de integridade no banco | não | `orders.DLT` |
| Banco fora do ar / erro temporário | sim, 3x (1s, 2s, 4s) | `orders.DLT` se esgotar |
| Pedido duplicado | não é erro | ignorado com log (camada 4a) |
