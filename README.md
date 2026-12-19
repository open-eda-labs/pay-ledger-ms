# pay-ledger-ms

Único serviço que move saldo no workload de pagamentos do open-eda-labs. Reserva, efetiva e libera
pelo stream gRPC do contrato, credita devoluções vindas do NATS e publica os eventos pelo outbox.
Só dados sintéticos.

- Especificação: [pagamentos.md](https://github.com/open-eda-labs/pay-platform/blob/main/docs/pagamentos.md)
- Plano, tarefa 1: [plano-nuvem.md](https://github.com/open-eda-labs/pay-platform/blob/main/docs/plano-nuvem.md)
- Contrato: cópia em [contract/](contract/), do commit em [contract/COMMIT](contract/COMMIT).

## Como funciona

- `Execute` atende até 32 comandos em voo por stream, em paralelo. Cada comando é uma transação:
  chave de idempotência (`command_id`), efeito e linha do outbox entram juntos ou nada entra.
  A resposta sai depois do commit. Falha antes do commit responde `OUTCOME_RETRY`.
- Saldo lançado e reservado ficam na linha da conta, travada com `FOR UPDATE`: uma conta presa não
  atrasa as outras. Disponível = lançado − reservado, nunca negativo (`CHECK` no banco).
- Contas internas: `internal:spi-settlement` (contrapartida no SPI) e `internal:returns-suspense`
  (conta transitória das devoluções não aplicadas). Cada transação de lançamentos soma zero.
- Devolução: credita até o valor pago, uma vez por `return_id`. Com a reserva ainda aberta, fica
  pendente e entra na efetivação (ou vai para a transitória na liberação), na mesma transação.
  Conta encerrada ou excedente vão para a conta transitória e saem em `return.unapplied`.
  Mensagem fora do contrato vai crua para `quarantine`. Confirmação no NATS só depois do commit.
- Outbox: publica o que está sem marca, com `ce-id` = id da linha, e marca depois de todas as
  confirmações do JetStream, sem segurar conexão do banco enquanto espera.
- Pronto: o health gRPC (`ledger.v1.LedgerService`) fica `NOT_SERVING` até o banco responder e migrar.

## Configuração

| Variável | Uso |
|---|---|
| `DATABASE_URL` | `postgres://pay_ledger@host:5432/banco`; o papel usa o esquema `ledger` |
| `NATS_URL` | `nats://host:4222`; o stream `PAY` já existe |
| `GRPC_ADDR` | padrão `0.0.0.0:50051` |
