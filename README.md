# pay-command-ms

Lado de comando do workload de pagamentos instantâneos do open-eda-labs, com dados sintéticos. Recebe o pedido de pagamento, orquestra a saga (risco, reserva no ledger, ordem ao SPI, efetivação ou liberação) e publica `payment.updated` e `return.received` pelo outbox.

Especificação: [pagamentos.md](https://github.com/open-eda-labs/pay-platform/blob/main/docs/pagamentos.md). Plano: [plano-nuvem.md](https://github.com/open-eda-labs/pay-platform/blob/main/docs/plano-nuvem.md), onda 1, tarefa 2. Contrato copiado em `contract/`, do commit em `contract/COMMIT`.

## HTTP

`POST /v1/payments` com o cabeçalho `Idempotency-Key` e o corpo `{"account_id": "acc-1", "amount_cents": 1500}`.

| Resposta | Quando |
|---|---|
| `202` com `Location: /v1/payments/{id}` | Pagamento aceito. A consulta é do `pay-query-ms`. |
| `202`, o mesmo `Location` | Mesma chave e mesmo corpo (espaço e ordem dos campos não contam). A chave é guardada para sempre. |
| `409` | Mesma chave, outro corpo. Nada muda. |
| `400` | Campo desconhecido, valor zero, negativo, fracionário ou acima do int64, conta ou chave fora do pattern de id do contrato, mais de um objeto no corpo. Nada é gravado. |

## Saga

Cada passo é gravado na linha (`step`) antes de executar. Roda com duas réplicas no mesmo banco (decisão do Rafa, 2026-12-16): cada passo pega a linha com `SELECT ... FOR UPDATE SKIP LOCKED` e a mantém travada até gravar o passo seguinte, na mesma transação. A outra réplica pula a linha travada e olha de novo em 100 ms; nunca executa o mesmo passo junto. A cada prazo de reenvio (10 s), cada réplica varre as linhas não finais: no início pega as do reinício, depois as que a outra réplica largou ao parar. `updated_at` guarda a hora da última mudança de `status` ou `step`; num pagamento `SETTLED`, é a hora da liquidação (o recon lê daqui).

| Passo | Chamada | Resultado |
|---|---|---|
| `risk` | `RiskService.Score`, prazo de 50 ms | Nota válida é de 1 a 1000. Nota a partir de 900: `REJECTED`. Sem nota válida (prazo, erro, 0 ou acima de 1000): até R$ 1.000,00 segue com `risk_degraded`; acima, `REJECTED`. |
| `reserve` | `LedgerService.Execute`, `<id>:reserve` | `APPLIED`: `RESERVED`. Saldo insuficiente ou conta encerrada: `REJECTED`. `RETRY`, erro ou sem resposta: repete com o mesmo `command_id`. `CONFLICT`: para e alerta. |
| `send` | `POST /api/v1/in/{ispb}/msgs` do SPI | `201`: `SENT`. `400` ou `409`: o SPI não gravou; libera a reserva (`REJECTED`) com o motivo no log. Outro código (`503`, 5xx), prazo ou rede: `UNKNOWN`, nunca recusa. |
| `await` | leitura do SPI | Sem resposta em 10 s: `UNKNOWN` e reenvio da mesma ordem, com o mesmo `EndToEndId`. Com 23 h desde o primeiro envio, ou com a data do `EndToEndId` mais de 12 h no passado (o SPI recusaria): para de reenviar, mantém a reserva e alerta. Na prática a parada vira 12 h. Uma resposta que chega depois ainda vale. |
| `settle` | `<id>:settle` | Depois do `ACSC`. Repete até `APPLIED`: `SETTLED`. |
| `release` | `<id>:release` | Depois do `RJCT`. Repete até `APPLIED`: `REJECTED`. |

- **Ledger:** um stream bidirecional com janela fixa de 32 comandos em voo. A vaga volta em toda resposta, inclusive erro, e quando o stream cai. Comando sem resposta em 5 s derruba o stream, que reabre na próxima chamada.
- **SPI:** um leitor só por ISPB entre as réplicas, porque o cursor do SPI confirma tudo o que saiu antes dele, inclusive o lote entregue a outro leitor. Quem lê segura `pg_try_advisory_lock` de sessão numa conexão própria; a outra réplica tenta de novo a cada 1 s e assume quando essa conexão fecha. Leitura com long-poll e cursor (`PI-Pull-Next`), cursor e mensagens gravados na mesma transação, nessa conexão: perdido o lock, nada mais se grava. Resposta repetida não muda nada; resposta diferente da primeira gera alerta no log (`alert=true`). Mensagem inválida (`pacs.002` fora de `ACSC`/`RJCT`, `pacs.004` sem `return_id` ou com valor não positivo, tipo desconhecido) vai para `spi_quarantine` na transação do cursor, com alerta, e não para a leitura.
- **Devolução (`pacs.004`):** guardada uma vez por `return_id`. Publicada em `return.received` quando o pagamento está `SETTLED`; antes disso, espera a efetivação. A leitura trava a linha do pagamento (`FOR UPDATE`): a devolução não se perde no meio da efetivação. Com um passo da saga em curso na linha, a leitura espera ele terminar. Devolução de pagamento `REJECTED` ou parado gera alerta.
- **Outbox:** publica no stream `PAY` o que está sem marca, nunca por `id > último`. O lote é pego com `FOR UPDATE SKIP LOCKED` e marcado na mesma transação: a outra réplica publica outras linhas. Entre réplicas, a ordem de publicação pode trocar; o consumidor descarta `version` menor ou igual à que tem. `ce-id` é o id da linha; `Nats-Msg-Id` evita duplicata depois de queda entre publicar e marcar.
- **`EndToEndId`:** `E` + ISPB sintético `LAB00001` + data e hora UTC + 11 caracteres aleatórios, no pattern do contrato.

## Rodar

| Variável | Uso |
|---|---|
| `DATABASE_URL` | URI do libpq, com o papel `pay_command` (esquema `command`) |
| `NATS_URL` | `nats://host:porta`, com o stream `PAY` do contrato já criado |
| `RISK_ADDR`, `LEDGER_ADDR` | `host:porta` do `pay-risk-ms` e do `pay-ledger-ms` |
| `SPI_URL` | URL base do `pay-spi-sim` |

Escuta em `:8080`. Conexões por réplica: 10 para os passos da saga (pool à parte, para não tirar a do HTTP), 6 para HTTP, outbox e varredura, e 1 da leitura do SPI. Ao subir, aplica as migrações (goose, embutidas no binário); com o banco fora do ar, não abre a porta e tenta de novo a cada segundo.

```bash
go test -race ./...   # sem DATABASE_URL e NATS_URL, sobe postgres:18.7 e nats:2.11.17-alpine com Testcontainers
go generate ./...     # sqlc e buf generate (código do proto em internal/gen)
```

Nos testes, risco e ledger são servidores gRPC falsos no processo e o SPI é um falso HTTP com o mesmo protocolo do `pay-spi-sim`.
