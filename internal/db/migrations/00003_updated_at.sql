-- +goose Up
-- Hora da última mudança de status ou de step: o recon (regra 5) lê a hora da liquidação daqui.
ALTER TABLE payments ADD COLUMN updated_at timestamptz NOT NULL DEFAULT now();

-- +goose Down
ALTER TABLE payments DROP COLUMN updated_at;
