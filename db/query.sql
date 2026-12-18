-- name: InsertPayment :one
INSERT INTO payments (idempotency_key, request_hash, account_id, amount_cents, end_to_end_id, status, step)
VALUES ($1, $2, $3, $4, $5, 'RECEIVED', 'risk')
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING *;

-- name: PaymentByKey :one
SELECT * FROM payments WHERE idempotency_key = $1;

-- Pega a linha para um passo da saga; a trava vale até o fim do passo. Linha travada é passo em
-- curso na outra réplica: esta pula e olha de novo depois (duas réplicas, pagamentos.md).
-- name: ClaimPayment :one
SELECT * FROM payments WHERE id = $1 FOR UPDATE SKIP LOCKED;

-- Trava a linha: uma devolução não se perde entre a leitura e a efetivação que a saga confirma.
-- name: PaymentByEndToEndID :one
SELECT * FROM payments WHERE end_to_end_id = $1 FOR UPDATE;

-- name: OpenPayments :many
SELECT id FROM payments WHERE step NOT IN ('done', 'stalled');

-- Só avança quem ainda está no passo lido: outra escrita no meio faz a linha ser relida.
-- name: Advance :one
UPDATE payments SET
    step = sqlc.arg(to_step),
    status = sqlc.arg(status),
    version = version + (status <> sqlc.arg(status))::int,
    due_at = sqlc.arg(due_at),
    risk_degraded = risk_degraded OR sqlc.arg(degraded),
    first_sent_at = coalesce(first_sent_at, CASE WHEN sqlc.arg(sent)::boolean THEN now() END),
    updated_at = now() -- todo Advance muda o step
WHERE id = sqlc.arg(id) AND step = sqlc.arg(from_step)
RETURNING *;

-- name: RecordAnswer :one
UPDATE payments SET
    spi_status = sqlc.arg(spi_status)::text,
    step = CASE sqlc.arg(spi_status)::text WHEN 'ACSC' THEN 'settle' WHEN 'RJCT' THEN 'release' END,
    updated_at = now()
WHERE end_to_end_id = sqlc.arg(end_to_end_id) AND spi_status IS NULL AND step IN ('send', 'await', 'stalled')
RETURNING id;

-- name: InsertOutbox :exec
INSERT INTO outbox (subject, payload, traceparent) VALUES ($1, $2, $3);

-- Travadas até a marca: a outra réplica pula as linhas que esta publica.
-- name: Unpublished :many
SELECT * FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED;

-- name: MarkPublished :exec
UPDATE outbox SET published_at = now() WHERE id = $1;

-- name: InsertReturn :exec
INSERT INTO returns (return_id, payment_id, amount_cents) VALUES ($1, $2, $3)
ON CONFLICT (return_id) DO NOTHING;

-- name: TakeHeldReturns :many
UPDATE returns SET published = true WHERE payment_id = $1 AND NOT published RETURNING *;

-- Um leitor do SPI por ISPB entre as réplicas: lock de sessão, solto quando a conexão fecha.
-- name: LeadSPI :one
SELECT pg_try_advisory_lock(hashtextextended(sqlc.arg(ispb)::text, 0));

-- name: Cursor :one
SELECT next FROM spi_cursor WHERE ispb = $1;

-- name: SaveCursor :exec
INSERT INTO spi_cursor (ispb, next) VALUES ($1, $2)
ON CONFLICT (ispb) DO UPDATE SET next = excluded.next;

-- name: Quarantine :exec
INSERT INTO spi_quarantine (message, reason) VALUES ($1, $2);
