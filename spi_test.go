package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/open-eda-labs/pay-command-ms/internal/db"
	ledgerv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/ledger/v1"
)

// alerts devolve as linhas de log com a mensagem dada.
func alerts(logs *syncBuffer, msg string) []string {
	var got []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, msg) {
			got = append(got, line)
		}
	}
	return got
}

// insertPayment grava um pagamento direto no banco, no passo e estado dados.
func (h *harness) insertPayment(key, e2e, status, step string) string {
	h.t.Helper()
	var id string
	if err := h.pool.QueryRow(context.Background(), `INSERT INTO payments (idempotency_key, request_hash, account_id, amount_cents, end_to_end_id, status, step, first_sent_at)
		VALUES ($1, '\x00', 'acc-1', 1500, $2, $3, $4, now()) RETURNING id`, key, e2e, status, step).Scan(&id); err != nil {
		h.t.Fatal(err)
	}
	return id
}

func TestReturnDuringSettlementIsPublished(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	e2e := newEndToEndID(time.Now())
	id := h.insertPayment("k-1", e2e, "SENT", "settle")
	// A saga grava SETTLED e ainda não confirmou.
	saga, err := h.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = saga.Rollback(ctx) }()
	row, err := db.New(saga).Advance(ctx, db.AdvanceParams{ID: id, FromStep: "settle", ToStep: "done", Status: "SETTLED", DueAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	// A leitura do SPI recebe a devolução no meio da efetivação.
	reader, err := h.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback(ctx) }()
	done := make(chan error, 1)
	go func() {
		_, err := applyMessage(ctx, db.New(reader), pacs{Type: "pacs.004", EndToEndID: e2e, ReturnID: "D9", AmountCents: 100})
		done <- err
	}()
	var finished bool
	h.eventually("leitura terminou ou espera a trava", func() bool {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			finished = true
			return true
		default:
		}
		return h.count("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'") > 0
	})
	if err := publishHeldReturns(ctx, db.New(saga), row); err != nil {
		t.Fatal(err)
	}
	if err := saga.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !finished {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if err := reader.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if n := h.count("SELECT count(*) FROM outbox WHERE subject = 'return.received' AND payload->>'return_id' = 'D9'"); n != 1 {
		t.Fatalf("devolução publicada %d vezes", n)
	}
}

func TestAcscBeforeSendAnswerSettlesOnce(t *testing.T) {
	h := newHarness(t)
	h.spi.setOnSend(func(e2e string, n int) int {
		h.spi.emit(pacs{Type: "pacs.002", EndToEndID: e2e, Status: "ACSC"})
		// O 201 só sai quando a leitura, com o ACSC na mão, espera a trava do passo de envio.
		for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			var waiting int
			_ = h.pool.QueryRow(context.Background(), "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'").Scan(&waiting)
			if waiting > 0 {
				break
			}
		}
		return http.StatusCreated
	})
	h.start()
	id := h.pay("k-1", 1500)
	h.waitStatus(id, "SETTLED")
	if n := h.ledger.count(id + ":settle"); n != 1 {
		t.Fatalf("efetivações: %d", n)
	}
	// A leitura aplica o ACSC depois do passo de envio: SENT antes de SETTLED, nunca UNKNOWN.
	if got := h.statuses(id); !slices.Equal(got, []string{"RECEIVED", "RESERVED", "SENT", "SETTLED"}) {
		t.Fatalf("eventos: %v", got)
	}
}

func TestSpi400Or409ReleasesAndRejects(t *testing.T) {
	for _, code := range []int{http.StatusBadRequest, http.StatusConflict} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			h := newHarness(t)
			logs := captureLogs(t)
			h.spi.setOnSend(func(string, int) int { return code })
			h.start()
			id := h.pay("k-1", 1500)
			r := h.waitStatus(id, "REJECTED")
			if h.ledger.count(id+":release") != 1 || h.spi.sent(r.e2e) != 1 {
				t.Fatalf("liberações %d, envios %d", h.ledger.count(id+":release"), h.spi.sent(r.e2e))
			}
			if len(alerts(logs, "SPI recusou a ordem sem gravar")) != 1 {
				t.Fatalf("sem motivo no log: %s", logs)
			}
		})
	}
}

func TestSpi503Resends(t *testing.T) {
	h := newHarness(t)
	h.spi.setOnSend(func(string, int) int { return http.StatusServiceUnavailable })
	h.start()
	id := h.pay("k-1", 1500)
	r := h.waitStatus(id, "UNKNOWN")
	h.eventually("reenvio", func() bool { return h.spi.sent(r.e2e) >= 2 })
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: r.e2e, Status: "ACSC"})
	h.waitStatus(id, "SETTLED")
}

func TestResendStopsWhenEndToEndIdLeavesWindow(t *testing.T) {
	h := newHarness(t)
	logs := captureLogs(t)
	now := time.Now()
	old := newEndToEndID(now.Add(-12*time.Hour - 2*time.Minute))
	fresh := newEndToEndID(now.Add(-11*time.Hour - 58*time.Minute))
	oldID := h.insertPayment("k-1", old, "UNKNOWN", "await")
	h.insertPayment("k-2", fresh, "UNKNOWN", "await")
	h.spi.setOnSend(func(string, int) int { return http.StatusCreated })
	h.start()
	h.eventually("reenvio dentro da janela", func() bool { return h.spi.sent(fresh) >= 1 })
	h.eventually("parou fora da janela", func() bool { return h.row(oldID).step == "stalled" })
	if h.spi.sent(old) != 0 || h.ledger.count(oldID+":release") != 0 || h.row(oldID).status != "UNKNOWN" {
		t.Fatal("ordem fora da janela foi reenviada, liberada ou recusada")
	}
	if a := alerts(logs, "alerta: saga parada"); len(a) != 1 || !strings.Contains(a[0], "alert=true") {
		t.Fatalf("alertas: %q", a)
	}
}

func TestMalformedMessageIsQuarantined(t *testing.T) {
	h := newHarness(t)
	logs := captureLogs(t)
	h.spi.setOnSend(func(string, int) int { return http.StatusCreated })
	h.start()
	id := h.pay("k-1", 1500)
	r := h.waitStatus(id, "SENT")
	for _, m := range []pacs{
		{Type: "pacs.002", EndToEndID: r.e2e, Status: "PDNG"},
		{Type: "pacs.004", EndToEndID: r.e2e, ReturnID: "D1", AmountCents: 0},
		{Type: "pacs.004", EndToEndID: r.e2e, ReturnID: "", AmountCents: 10},
		{Type: "pacs.999", EndToEndID: r.e2e},
		{Type: "pacs.002", EndToEndID: r.e2e, Status: "ACSC"},
		{Type: "pacs.004", EndToEndID: r.e2e, ReturnID: "D2", AmountCents: 1}, // limite: 1 centavo vale
	} {
		h.spi.emit(m)
	}
	h.waitStatus(id, "SETTLED")
	h.eventually("devolução de 1 centavo publicada", func() bool {
		return h.count("SELECT count(*) FROM outbox WHERE subject = 'return.received' AND payload->>'return_id' = 'D2'") == 1
	})
	if n := h.count("SELECT count(*) FROM spi_quarantine"); n != 4 {
		t.Fatalf("quarentena: %d", n)
	}
	if n := h.count("SELECT count(*) FROM returns"); n != 1 {
		t.Fatalf("devoluções gravadas: %d", n)
	}
	a := alerts(logs, "alerta: mensagem do SPI em quarentena")
	for _, line := range a {
		if !strings.Contains(line, "alert=true") {
			t.Fatalf("alerta sem alert=true: %s", line)
		}
	}
	if len(a) != 4 {
		t.Fatalf("alertas: %q", a)
	}
}

func TestSendWithBadURLIsUnknownNotRefused(t *testing.T) {
	c := &spiClient{base: "http://\x7f", http: http.DefaultClient}
	if refused, err := c.send(t.Context(), "E1", 1); refused || err == nil {
		t.Fatalf("recusado %v, erro %v", refused, err)
	}
}

func TestSendNetworkErrorIsUnknownNotRefused(t *testing.T) {
	h := newHarness(t)
	h.spi.setOnSend(func(string, int) int { return 0 }) // derruba a conexão
	c := &spiClient{base: h.cfg.spiURL, http: http.DefaultClient}
	if refused, err := c.send(t.Context(), newEndToEndID(time.Now()), 1); refused || err == nil {
		t.Fatalf("recusado %v, erro %v", refused, err)
	}
}

func TestSettleRefusedStallsAndAlerts(t *testing.T) {
	h := newHarness(t)
	logs := captureLogs(t)
	h.ledger.set(func(req *ledgerv1.ExecuteRequest) ledgerv1.Outcome {
		if req.GetSettle() != nil {
			return ledgerv1.Outcome_OUTCOME_CONFLICT
		}
		return ledgerv1.Outcome_OUTCOME_APPLIED
	})
	h.start()
	id := h.pay("k-1", 1500)
	h.eventually("saga parada", func() bool { return h.row(id).step == "stalled" })
	if r := h.row(id); r.status != "SENT" {
		t.Fatalf("estado %s: parada não mexe no dinheiro", r.status)
	}
	if a := alerts(logs, "ledger recusou settle"); len(a) != 1 || !strings.Contains(a[0], "alert=true") {
		t.Fatalf("alertas: %q", a)
	}
}

func TestHeldReturnOfRejectedOrStalledAlerts(t *testing.T) {
	h := newHarness(t)
	logs := captureLogs(t)
	rejected, stalled := newEndToEndID(time.Now()), newEndToEndID(time.Now())
	h.insertPayment("k-1", rejected, "REJECTED", "done")
	h.insertPayment("k-2", stalled, "UNKNOWN", "stalled")
	h.start()
	h.spi.emit(pacs{Type: "pacs.004", EndToEndID: rejected, ReturnID: "D1", AmountCents: 10})
	h.spi.emit(pacs{Type: "pacs.004", EndToEndID: stalled, ReturnID: "D2", AmountCents: 10})
	h.eventually("duas devoluções guardadas", func() bool { return h.count("SELECT count(*) FROM returns WHERE NOT published") == 2 })
	if a := alerts(logs, "alerta: devolução de pagamento não efetivado"); len(a) != 2 || !strings.Contains(a[0], "alert=true") {
		t.Fatalf("alertas: %q", a)
	}
}

// proxy encaminha conexões de addr para o banco a partir do momento em que é chamado.
func proxy(t *testing.T, addr, target string) {
	t.Helper()
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	go func() {
		for {
			in, err := lis.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				_ = in.Close()
				continue
			}
			go func() { _, _ = io.Copy(out, in); _ = out.Close() }()
			go func() { _, _ = io.Copy(in, out); _ = in.Close() }()
		}
	}()
}

func TestStartWaitsForDatabase(t *testing.T) {
	h := newHarness(t)
	u, err := url.Parse(databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	target := u.Host
	// As duas portas estão soltas até o serviço subir: o banco falso nunca pode ficar com a do serviço.
	for u.Host = freeAddr(t); u.Host == h.cfg.addr; u.Host = freeAddr(t) {
	}
	h.cfg.databaseURL = u.String()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, h.cfg) }()
	// Banco fora: o serviço não abre a porta e não desiste. As tentativas são de 1 em 1 s.
	time.Sleep(1500 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("desistiu do banco: %v", err)
	default:
	}
	if conn, err := net.Dial("tcp", h.cfg.addr); err == nil {
		_ = conn.Close()
		t.Fatal("porta aberta com o banco fora")
	}
	// O banco volta: o serviço sobe e atende.
	proxy(t, u.Host, target)
	h.eventually("serviço no ar", func() bool {
		conn, err := net.Dial("tcp", h.cfg.addr)
		if err == nil {
			_ = conn.Close()
		}
		return err == nil
	})
	h.waitStatus(h.pay("k-1", 1500), "SETTLED")
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
