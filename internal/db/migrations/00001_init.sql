-- +goose Up
-- Um pagamento por linha. step é o próximo passo da saga, gravado antes de executar.
CREATE TABLE payments (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    -- Chave de idempotência guardada para sempre, sem janela (decisão 3 do Rafa).
    idempotency_key text NOT NULL UNIQUE,
    request_hash bytea NOT NULL,
    account_id text NOT NULL,
    amount_cents bigint NOT NULL CHECK (amount_cents > 0),
    end_to_end_id text NOT NULL UNIQUE,
    status text NOT NULL CHECK (status IN ('RECEIVED', 'RESERVED', 'SENT', 'UNKNOWN', 'SETTLED', 'REJECTED')),
    step text NOT NULL CHECK (step IN ('risk', 'reserve', 'send', 'await', 'settle', 'release', 'done', 'stalled')),
    version bigint NOT NULL DEFAULT 1,
    risk_degraded boolean NOT NULL DEFAULT false,
    -- Resposta final do SPI: uma só. Outra diferente depois é conflito e alerta.
    spi_status text CHECK (spi_status IN ('ACSC', 'RJCT')),
    first_sent_at timestamptz,
    due_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX payments_open ON payments (step) WHERE step NOT IN ('done', 'stalled');

-- Publicado pelo que está sem marca, nunca por id > último: uma transação lenta não perde o evento.
CREATE TABLE outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    subject text NOT NULL,
    payload jsonb NOT NULL,
    traceparent text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Devoluções (pacs.004). Chegou antes do ACSC: fica guardada e sai depois da efetivação.
CREATE TABLE returns (
    return_id text PRIMARY KEY,
    payment_id uuid NOT NULL REFERENCES payments,
    amount_cents bigint NOT NULL CHECK (amount_cents > 0),
    published boolean NOT NULL DEFAULT false
);

-- Cursor da leitura do SPI, gravado na mesma transação das mensagens lidas.
CREATE TABLE spi_cursor (
    ispb text PRIMARY KEY,
    next text NOT NULL
);

-- +goose Down
DROP TABLE spi_cursor;
DROP TABLE returns;
DROP TABLE outbox;
DROP TABLE payments;
