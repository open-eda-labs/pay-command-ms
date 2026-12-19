package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/open-eda-labs/pay-command-ms/internal/db"
)

// spiClient fala o HTTP do SPI (ICOM v1.12): envio em /in e leitura com long-poll e cursor em /out.
type spiClient struct {
	base string
	http *http.Client
}

type pulled struct {
	ResourceID int64 `json:"resource_id"`
	Message    pacs  `json:"message"`
}

// pacs é a mensagem do SPI simulado: JSON no lugar do XML assinado do Bacen.
type pacs struct {
	Type        string `json:"type"`
	EndToEndID  string `json:"end_to_end_id"`
	Status      string `json:"status,omitempty"`
	Reason      string `json:"reason,omitempty"`
	ReturnID    string `json:"return_id,omitempty"`
	AmountCents int64  `json:"amount_cents,omitempty"`
}

// send manda a ordem (pacs.008). refused: o SPI respondeu 400 ou 409 e não gravou a ordem.
// Outro erro é resultado desconhecido: 5xx, prazo ou rede.
func (c *spiClient) send(ctx context.Context, e2e string, amount int64) (refused bool, err error) {
	body, _ := json.Marshal(map[string]any{"end_to_end_id": e2e, "amount_cents": amount}) // string e int64: não falha
	ctx, cancel := context.WithTimeout(ctx, spiSendTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/api/v1/in/"+ispb+"/msgs", bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return false, err
	}
	_ = resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusCreated:
		return false, nil
	case http.StatusBadRequest, http.StatusConflict:
		return true, fmt.Errorf("SPI recusou a ordem: %d", resp.StatusCode)
	}
	return false, fmt.Errorf("SPI respondeu %d", resp.StatusCode)
}

// pull lê um lote no caminho do cursor e devolve as mensagens e o próximo cursor (PI-Pull-Next).
func (c *spiClient) pull(ctx context.Context, path string) ([]pulled, string, error) {
	ctx, cancel := context.WithTimeout(ctx, spiPullTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	next := resp.Header.Get("PI-Pull-Next")
	var msgs []pulled
	switch {
	case next == "": // a ICOM só manda PI-Pull-Next no 200 e no 204; sem ele, é erro
		return nil, "", fmt.Errorf("SPI respondeu %d sem PI-Pull-Next", resp.StatusCode)
	case resp.StatusCode == http.StatusOK:
		err = json.NewDecoder(resp.Body).Decode(&msgs)
	}
	return msgs, next, err
}

// readSPI lê as respostas do SPI até o serviço parar. Lê só a réplica que segura o lock do ISPB; a
// outra espera e assume quando a conexão da primeira fecha.
func (a *app) readSPI(ctx context.Context) error {
	for ctx.Err() == nil {
		if err := a.leadSPI(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("leitura do SPI falhou", "err", err)
		}
		sleepCtx(ctx, spiRetryAfter)
	}
	return nil
}

// leadSPI espera o lock do ISPB numa conexão própria e lê enquanto ela vive.
// pg_try_advisory_lock de sessão: cai sozinho quando a réplica ou a conexão morre e não depende de linha no spi_cursor.
func (a *app) leadSPI(ctx context.Context) error {
	conn, err := pgx.Connect(ctx, a.cfg.databaseURL)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	q := db.New(conn)
	led, err := q.LeadSPI(ctx, ispb)
	for err == nil && !led {
		sleepCtx(ctx, spiRetryAfter)
		led, err = q.LeadSPI(ctx, ispb)
	}
	if err != nil {
		return err
	}
	return a.follow(ctx, conn)
}

// follow lê do cursor gravado em diante. Mensagens e cursor vão na mesma transação, na conexão do
// lock: perdida a conexão, nada mais se grava e a leitura recomeça pelo lock.
func (a *app) follow(ctx context.Context, conn *pgx.Conn) error {
	cursor, err := db.New(conn).Cursor(ctx, ispb)
	if errors.Is(err, pgx.ErrNoRows) {
		cursor, err = "/api/v1/out/"+ispb+"/stream/start", nil
	}
	for err == nil {
		var msgs []pulled
		var next string
		if msgs, next, err = a.spi.pull(ctx, cursor); err == nil {
			err = a.apply(ctx, conn, msgs, next)
		}
		cursor = next
	}
	return err
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// apply grava as mensagens lidas e o cursor numa transação e acorda as sagas afetadas.
func (a *app) apply(ctx context.Context, conn *pgx.Conn, msgs []pulled, next string) error {
	ctx, span := tracer.Start(ctx, "spi.read")
	defer span.End()
	var woken []string
	err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		q := db.New(tx)
		woken = nil
		for _, m := range msgs {
			id, err := applyMessage(ctx, q, m.Message)
			if err != nil {
				return err
			}
			if id != "" {
				woken = append(woken, id)
			}
		}
		return q.SaveCursor(ctx, db.SaveCursorParams{Ispb: ispb, Next: next})
	})
	for _, id := range woken {
		if err == nil {
			a.start(ctx, id)
		}
	}
	return err
}

// invalid diz por que a mensagem não pode ser aplicada; vazio quando ela é válida.
func invalid(m pacs) string {
	switch {
	case m.Type == "pacs.002" && m.Status != "ACSC" && m.Status != "RJCT":
		return "pacs.002 com status fora de ACSC e RJCT"
	case m.Type == "pacs.004" && (m.ReturnID == "" || m.AmountCents <= 0):
		return "pacs.004 sem return_id ou com valor não positivo"
	case m.Type != "pacs.002" && m.Type != "pacs.004":
		return "tipo desconhecido"
	}
	return ""
}

// applyMessage grava uma mensagem do SPI e devolve o pagamento a acordar, se houver. A inválida vai
// para a quarentena, na transação do cursor: não para a leitura nem se perde.
func applyMessage(ctx context.Context, q *db.Queries, m pacs) (string, error) {
	if why := invalid(m); why != "" {
		slog.Error("alerta: mensagem do SPI em quarentena", "alert", true, "end_to_end_id", m.EndToEndID, "motivo", why)
		body, err := json.Marshal(m)
		if err != nil {
			return "", err
		}
		return "", q.Quarantine(ctx, db.QuarantineParams{Message: body, Reason: why})
	}
	p, err := q.PaymentByEndToEndID(ctx, m.EndToEndID)
	if errors.Is(err, pgx.ErrNoRows) {
		slog.Warn("mensagem do SPI para EndToEndId desconhecido", "end_to_end_id", m.EndToEndID, "type", m.Type)
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if m.Type == "pacs.004" {
		return "", receiveReturn(ctx, q, p, m)
	}
	id, err := q.RecordAnswer(ctx, db.RecordAnswerParams{SpiStatus: m.Status, EndToEndID: m.EndToEndID})
	if errors.Is(err, pgx.ErrNoRows) {
		// Resposta repetida é normal (a leitura entrega de novo). Outra resposta é conflito.
		if p.SpiStatus == nil || *p.SpiStatus != m.Status {
			slog.Error("alerta: resposta do SPI em conflito ou fora de hora", "alert", true, "payment_id", p.ID, "status", m.Status)
		}
		return "", nil
	}
	return id, err
}

// receiveReturn guarda a devolução (uma vez por return_id) e a publica se o pagamento já foi
// efetivado; senão, ela sai na efetivação.
func receiveReturn(ctx context.Context, q *db.Queries, p db.Payment, m pacs) error {
	if err := q.InsertReturn(ctx, db.InsertReturnParams{ReturnID: m.ReturnID, PaymentID: p.ID, AmountCents: m.AmountCents}); err != nil {
		return err
	}
	switch {
	case p.Status == "SETTLED":
		return publishHeldReturns(ctx, q, p)
	case p.Status == "REJECTED" || p.Step == "stalled":
		// Dinheiro devolvido de ordem que não foi efetivada: alguém precisa olhar.
		slog.Error("alerta: devolução de pagamento não efetivado", "alert", true, "payment_id", p.ID, "return_id", m.ReturnID, "status", p.Status)
	}
	return nil
}
