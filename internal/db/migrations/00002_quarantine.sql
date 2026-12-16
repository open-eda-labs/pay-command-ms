-- +goose Up
-- Mensagem do SPI que não passa na validação: guardada para análise, sem parar a leitura.
CREATE TABLE spi_quarantine (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message jsonb NOT NULL,
    reason text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE spi_quarantine;
