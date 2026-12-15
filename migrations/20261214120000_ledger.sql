-- Esquema ledger, papel pay_ledger: o search_path do papel põe tudo aqui (db/roles.sql do pay-platform).

-- Conta de cliente. posted_cents é a soma dos lançamentos da conta (regra 3).
-- Disponível = posted_cents - reserved_cents, nunca negativo (regra 2).
-- Contas internas ("internal:...") não têm linha aqui: o saldo delas é só a soma dos lançamentos.
CREATE TABLE account (
    id text PRIMARY KEY,
    closed boolean NOT NULL DEFAULT false,
    posted_cents bigint NOT NULL DEFAULT 0,
    reserved_cents bigint NOT NULL DEFAULT 0 CHECK (reserved_cents >= 0),
    version bigint NOT NULL DEFAULT 0,
    CHECK (reserved_cents <= posted_cents)
);

-- Chave de idempotência dos comandos, guardada para sempre. outcome é gravado na mesma
-- transação do efeito, antes do commit; nunca fica nulo depois dele.
CREATE TABLE command (
    command_id text PRIMARY KEY,
    payment_id text NOT NULL,
    kind text NOT NULL,
    account_id text,
    amount_cents bigint,
    outcome integer
);

-- Toda reserva termina uma única vez: OPEN vira SETTLED ou RELEASED (regra 4).
CREATE TABLE reservation (
    payment_id text PRIMARY KEY,
    account_id text NOT NULL REFERENCES account,
    amount_cents bigint NOT NULL CHECK (amount_cents > 0),
    state text NOT NULL DEFAULT 'OPEN' CHECK (state IN ('OPEN', 'SETTLED', 'RELEASED')),
    -- Lidas pelo pay-recon-job (regras 5 e 6, janela de 60 s).
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);

-- Lançamentos. Os de um mesmo transaction_id somam zero (regra 1). Positivo põe na conta.
CREATE TABLE entry (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id text NOT NULL,
    account_id text NOT NULL,
    payment_id text,
    amount_cents bigint NOT NULL CHECK (amount_cents <> 0),
    booked_at timestamptz NOT NULL DEFAULT now()
);

-- Devoluções recebidas, uma vez por return_id. credited_cents é o que entrou na conta.
-- pending: chegou com a reserva aberta; a efetivação ou a liberação aplica, na ordem de chegada.
CREATE TABLE return_received (
    return_id text PRIMARY KEY,
    payment_id text NOT NULL,
    account_id text NOT NULL,
    amount_cents bigint NOT NULL CHECK (amount_cents > 0),
    credited_cents bigint NOT NULL DEFAULT 0,
    pending boolean NOT NULL DEFAULT false,
    traceparent text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX return_received_payment_id ON return_received (payment_id);

-- Outbox, gravado na mesma transação do efeito. O id é o ce-id. Nunca é apagado no lab.
CREATE TABLE outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    subject text NOT NULL,
    payload jsonb NOT NULL,
    traceparent text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
-- O publicador lê pelo que está sem marca, nunca por id > último.
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- return.received que não passa no contrato: guardada crua, depois confirmada; a fila segue.
CREATE TABLE quarantine (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payload bytea NOT NULL,
    reason text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);
