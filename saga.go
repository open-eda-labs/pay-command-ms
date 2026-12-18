package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/open-eda-labs/pay-command-ms/internal/db"
	ledgerv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/ledger/v1"
	riskv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/risk/v1"
)

// Risco: sem nota válida, até este valor segue como degraded; acima, é recusado.
const riskLowAmountCents = 100_000

// Nota válida a partir desta é recusada (1 a 1000; mais alto é mais risco).
const riskRefuseScore = 900

// Janela do SPI para a data do EndToEndId: ±12 h da hora do envio.
const endToEndWindow = 12 * time.Hour

// again: o próximo passo sai já.
const again time.Duration = 0

// lockedRetryAfter: a linha está num passo da outra réplica (ou na leitura do SPI); olha de novo depois.
const lockedRetryAfter = 100 * time.Millisecond

// idle: a saga não tem o que fazer até alguém acordá-la (resposta do SPI) ou nunca mais.
const idle time.Duration = -1

var tracer = otel.Tracer("pay-command-ms")

// start põe a saga do pagamento para andar, ou acorda a que já anda. Uma por pagamento.
// running guarda o canal que start fecha para acordar; nil quer dizer "acordada, refaça o passo".
func (a *app) start(ctx context.Context, id string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if wake, ok := a.running[id]; ok {
		if wake != nil {
			close(wake)
		}
		a.running[id] = nil
		return
	}
	a.running[id] = make(chan struct{})
	a.drivers.Add(1)
	go a.drive(trace.ContextWithSpanContext(a.base, trace.SpanContextFromContext(ctx)), id)
}

// resume pega as linhas não finais a cada resendAfter: ao subir, as do reinício; depois, as que a
// outra réplica largou ao parar. Saga já em execução só é acordada e relê a linha.
func (a *app) resume(ctx context.Context) error {
	for ctx.Err() == nil {
		ids, err := a.q.OpenPayments(ctx)
		if err != nil {
			slog.Warn("varredura das sagas abertas falhou", "err", err)
		}
		for _, id := range ids {
			a.start(ctx, id)
		}
		sleepCtx(ctx, a.cfg.resendAfter)
	}
	return nil
}

func (a *app) drive(ctx context.Context, id string) {
	defer a.drivers.Done()
	for {
		wait, err := a.step(ctx, id)
		if err != nil {
			slog.Error("passo da saga falhou", "payment_id", id, "err", err)
			wait = ledgerRetryAfter
		}
		if !a.sleep(ctx, id, wait) {
			return
		}
	}
}

// sleep espera o tempo pedido ou o sinal de acordar. Devolve false quando a saga sai de cena.
func (a *app) sleep(ctx context.Context, id string, wait time.Duration) bool {
	a.mu.Lock()
	wake := a.running[id]
	switch {
	case wake == nil: // acordada durante o passo: ainda há trabalho
		a.running[id] = make(chan struct{})
		a.mu.Unlock()
		return true
	case wait == idle:
		delete(a.running, id)
		a.mu.Unlock()
		return false
	}
	a.mu.Unlock()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-wake:
		return true
	case <-ctx.Done():
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.running, id)
	return false
}

// step pega a linha (FOR UPDATE SKIP LOCKED), executa o passo gravado nela e devolve quanto esperar
// até o próximo. A trava vai até o fim do passo: a outra réplica nunca executa o mesmo passo junto.
func (a *app) step(ctx context.Context, id string) (wait time.Duration, err error) {
	err = pgx.BeginFunc(ctx, a.saga, func(tx pgx.Tx) error {
		q := db.New(tx)
		p, err := q.ClaimPayment(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) {
			wait = lockedRetryAfter
			return nil
		}
		if err != nil {
			return err
		}
		wait, err = a.run(ctx, q, p)
		return err
	})
	return wait, err
}

// run executa o passo da linha travada, na transação da trava.
func (a *app) run(ctx context.Context, q *db.Queries, p db.Payment) (time.Duration, error) {
	ctx, span := tracer.Start(ctx, "saga."+p.Step)
	defer span.End()
	switch p.Step {
	case "risk":
		return again, a.assessRisk(ctx, q, p)
	case "reserve":
		return a.reserve(ctx, q, p)
	case "send":
		return again, a.send(ctx, q, p)
	case "await":
		return a.await(ctx, q, p)
	case "settle":
		return a.finish(ctx, q, p, "settle", "SETTLED", &ledgerv1.ExecuteRequest{Command: &ledgerv1.ExecuteRequest_Settle{Settle: &ledgerv1.Settle{}}})
	case "release":
		return a.finish(ctx, q, p, "release", "REJECTED", &ledgerv1.ExecuteRequest{Command: &ledgerv1.ExecuteRequest_Release{Release: &ledgerv1.Release{}}})
	}
	return idle, nil // done ou stalled
}

func (a *app) assessRisk(ctx context.Context, q *db.Queries, p db.Payment) error {
	rctx, cancel := context.WithTimeout(ctx, riskTimeout)
	resp, err := a.risk.Score(rctx, &riskv1.ScoreRequest{PaymentId: p.ID, AccountId: p.AccountID, AmountCents: p.AmountCents})
	cancel()
	valid := err == nil && resp.GetScore() >= 1 && resp.GetScore() <= 1000 // 0 é inválido: falha
	switch {
	case valid && resp.GetScore() >= riskRefuseScore:
		return advance(ctx, q, p, next{step: "done", status: "REJECTED"})
	case valid:
		return advance(ctx, q, p, next{step: "reserve", status: p.Status, degraded: resp.GetDegraded()})
	case p.AmountCents <= riskLowAmountCents:
		slog.Warn("risco sem nota; valor baixo segue degradado", "payment_id", p.ID, "err", err)
		return advance(ctx, q, p, next{step: "reserve", status: p.Status, degraded: true})
	}
	slog.Warn("risco sem nota; valor alto recusado", "payment_id", p.ID, "err", err)
	return advance(ctx, q, p, next{step: "done", status: "REJECTED"})
}

// command manda ao ledger o comando com a chave "<payment_id>:<nome>", a mesma em toda repetição.
func (a *app) command(ctx context.Context, p db.Payment, name string, req *ledgerv1.ExecuteRequest) (ledgerv1.Outcome, error) {
	req.CommandId, req.PaymentId, req.Traceparent = p.ID+":"+name, p.ID, traceparent(ctx)
	return a.ledger.execute(ctx, req)
}

func (a *app) reserve(ctx context.Context, q *db.Queries, p db.Payment) (time.Duration, error) {
	out, err := a.command(ctx, p, "reserve", &ledgerv1.ExecuteRequest{
		Command: &ledgerv1.ExecuteRequest_Reserve{Reserve: &ledgerv1.Reserve{AccountId: p.AccountID, AmountCents: p.AmountCents}},
	})
	switch {
	case err != nil || out == ledgerv1.Outcome_OUTCOME_RETRY || out == ledgerv1.Outcome_OUTCOME_UNSPECIFIED:
		// Sem resposta não é recusa: repete com a mesma chave até saber (pagamentos.md, passo 3).
		return ledgerRetryAfter, nil
	case out == ledgerv1.Outcome_OUTCOME_APPLIED:
		return again, advance(ctx, q, p, next{step: "send", status: "RESERVED"})
	case out == ledgerv1.Outcome_OUTCOME_CONFLICT:
		return again, stall(ctx, q, p, "ledger respondeu CONFLICT à reserva")
	}
	return again, advance(ctx, q, p, next{step: "done", status: "REJECTED"}) // saldo insuficiente ou conta encerrada
}

// finish efetiva (ACSC) ou libera (RJCT). Repete até conseguir: o SPI já decidiu.
func (a *app) finish(ctx context.Context, q *db.Queries, p db.Payment, name, status string, req *ledgerv1.ExecuteRequest) (time.Duration, error) {
	out, err := a.command(ctx, p, name, req)
	switch {
	case err != nil || out == ledgerv1.Outcome_OUTCOME_RETRY || out == ledgerv1.Outcome_OUTCOME_UNSPECIFIED:
		return ledgerRetryAfter, nil
	case out == ledgerv1.Outcome_OUTCOME_APPLIED:
		return again, advance(ctx, q, p, next{step: "done", status: status})
	}
	return again, stall(ctx, q, p, "ledger recusou "+name+": "+out.String())
}

// send manda a ordem ao SPI. 400 e 409: o SPI não gravou, libera a reserva. Outro código ou erro:
// resultado desconhecido, UNKNOWN e reenvio da mesma ordem.
func (a *app) send(ctx context.Context, q *db.Queries, p db.Payment) error {
	refused, err := a.spi.send(ctx, p.EndToEndID, p.AmountCents)
	if refused {
		slog.Warn("SPI recusou a ordem sem gravar; reserva liberada", "payment_id", p.ID, "err", err)
		return advance(ctx, q, p, next{step: "release", status: p.Status})
	}
	status := "UNKNOWN" // o evento payment.updated com UNKNOWN é o sinal do envio sem confirmação
	if err == nil && p.Status == "RESERVED" {
		status = "SENT"
	}
	return advance(ctx, q, p, next{step: "await", status: status, due: time.Now().Add(a.cfg.resendAfter), sent: true})
}

// await espera a resposta do SPI. Passou o prazo: reenvia; perto de 24 h, ou com o EndToEndId fora
// da janela de ±12 h do SPI, para e alerta.
func (a *app) await(ctx context.Context, q *db.Queries, p db.Payment) (time.Duration, error) {
	if time.Now().Before(p.DueAt) {
		return time.Until(p.DueAt), nil
	}
	if p.FirstSentAt != nil && p.FirstSentAt.Add(a.cfg.giveUpAfter).Before(time.Now()) {
		return again, stall(ctx, q, p, "SPI sem resposta perto de 24 h; reserva mantida")
	}
	// Na prática a parada vira 12 h: o SPI recusa o EndToEndId com data além de 12 h.
	if born, err := time.Parse("200601021504", p.EndToEndID[9:21]); err == nil && born.Add(endToEndWindow).Before(time.Now()) {
		return again, stall(ctx, q, p, "EndToEndId fora da janela de 12 h do SPI; reserva mantida")
	}
	return again, advance(ctx, q, p, next{step: "send", status: "UNKNOWN"})
}

// stall para a saga sem mexer no dinheiro e abre alerta. Uma resposta do SPI ainda a retoma.
func stall(ctx context.Context, q *db.Queries, p db.Payment, why string) error {
	slog.Error("alerta: saga parada", "alert", true, "payment_id", p.ID, "motivo", why)
	return advance(ctx, q, p, next{step: "stalled", status: p.Status})
}

type next struct {
	step, status   string
	due            time.Time
	degraded, sent bool
}

// advance grava o próximo passo e o evento da mudança de estado, na transação da trava do passo.
func advance(ctx context.Context, q *db.Queries, p db.Payment, n next) error {
	if n.due.IsZero() {
		n.due = time.Now()
	}
	row, err := q.Advance(ctx, db.AdvanceParams{
		ID: p.ID, FromStep: p.Step, ToStep: n.step, Status: n.status,
		DueAt: n.due, Degraded: n.degraded, Sent: n.sent,
	})
	if err != nil || row.Version == p.Version {
		return err
	}
	if err := paymentUpdated(ctx, q, row); err != nil {
		return err
	}
	if row.Status == "SETTLED" {
		return publishHeldReturns(ctx, q, row)
	}
	return nil
}

func paymentUpdated(ctx context.Context, q *db.Queries, p db.Payment) error {
	return enqueue(ctx, q, "payment.updated", map[string]any{
		"payment_id": p.ID, "account_id": p.AccountID, "version": p.Version, "status": p.Status,
		"amount_cents": p.AmountCents, "end_to_end_id": p.EndToEndID,
	})
}

// publishHeldReturns solta as devoluções que chegaram antes da efetivação.
func publishHeldReturns(ctx context.Context, q *db.Queries, p db.Payment) error {
	held, err := q.TakeHeldReturns(ctx, p.ID)
	for _, r := range held {
		if err == nil {
			err = enqueue(ctx, q, "return.received", map[string]any{
				"return_id": r.ReturnID, "payment_id": p.ID, "account_id": p.AccountID, "amount_cents": r.AmountCents,
			})
		}
	}
	return err
}

// enqueue grava o evento no outbox, na transação de quem chama.
func enqueue(ctx context.Context, q *db.Queries, subject string, body map[string]any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	return q.InsertOutbox(ctx, db.InsertOutboxParams{Subject: subject, Payload: payload, Traceparent: traceparent(ctx)})
}

func traceparent(ctx context.Context) string {
	c := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, c)
	return c["traceparent"]
}
