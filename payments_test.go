package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	ledgerv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/ledger/v1"
	riskv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/risk/v1"
)

func TestRepeatedKeySameBodyReturnsSamePayment(t *testing.T) {
	h := newHarness(t)
	h.start()
	code1, loc1 := h.post("k-1", `{"account_id":"acc-1","amount_cents":1500}`)
	code2, loc2 := h.post("k-1", `{ "amount_cents": 1500, "account_id": "acc-1" }`)
	if code1 != http.StatusAccepted || code2 != http.StatusAccepted || loc1 == "" || loc1 != loc2 {
		t.Fatalf("respostas: %d %q e %d %q", code1, loc1, code2, loc2)
	}
	if n := h.payments(); n != 1 {
		t.Fatalf("pagamentos: %d", n)
	}
}

func TestRepeatedKeyOtherBodyIs409(t *testing.T) {
	h := newHarness(t)
	h.start()
	h.pay("k-1", 1500)
	if code, _ := h.post("k-1", `{"account_id":"acc-1","amount_cents":1501}`); code != http.StatusConflict {
		t.Fatalf("código %d", code)
	}
	if code, _ := h.post("k-1", `{"account_id":"acc-2","amount_cents":1500}`); code != http.StatusConflict {
		t.Fatalf("código %d", code)
	}
	if n := h.payments(); n != 1 {
		t.Fatalf("pagamentos: %d", n)
	}
}

func TestNonPositiveAmountIs400(t *testing.T) {
	h := newHarness(t)
	h.start()
	if code, _ := h.post("k-min", `{"account_id":"acc-1","amount_cents":1}`); code != http.StatusAccepted {
		t.Fatalf("valor 1: código %d", code)
	}
	for i, amount := range []string{"0", "-1", "9223372036854775808", "1.5", `"10"`} {
		if code, _ := h.post(fmt.Sprint("k-", i), `{"account_id":"acc-1","amount_cents":`+amount+`}`); code != http.StatusBadRequest {
			t.Fatalf("valor %s: código %d", amount, code)
		}
	}
	if n := h.payments(); n != 1 {
		t.Fatalf("pagamentos: %d", n)
	}
}

func TestUnknownFieldIs400(t *testing.T) {
	h := newHarness(t)
	h.start()
	for _, c := range []struct{ key, body string }{
		{"k-1", `{"account_id":"acc-1","amount_cents":100,"status":"SETTLED"}`},
		{"k-2", `{"account_id":"acc-1","amount_cents":100,"end_to_end_id":"E000"}`},
		{"k-3", `{"account_id":"acc-1","amount_cents":100} {}`},
		{"k-4", `{"amount_cents":100}`},
		{"k-5", `{"account_id":"acc 1","amount_cents":100}`},
		{"", `{"account_id":"acc-1","amount_cents":100}`},
		{"k 6", `{"account_id":"acc-1","amount_cents":100}`},
	} {
		if code, _ := h.post(c.key, c.body); code != http.StatusBadRequest {
			t.Fatalf("%q %s: código %d", c.key, c.body, code)
		}
	}
	if n := h.payments(); n != 0 {
		t.Fatalf("pagamentos: %d", n)
	}
}

func TestHappyPathSettlesWithEndToEndIdOfContract(t *testing.T) {
	h := newHarness(t)
	// O ACSC acorda a saga: sem o sinal, a efetivação esperaria o reenvio de 1 min e o teste estouraria.
	h.cfg.resendAfter = time.Minute
	h.spi.setOnSend(func(string, int) int { return http.StatusCreated })
	h.start()
	// Primeiro pagamento fora da medida: abre as conexões gRPC e HTTP.
	warm := h.pay("k-0", 100)
	h.waitStatus(warm, "SENT")
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: h.row(warm).e2e, Status: "ACSC"})
	h.waitStatus(warm, "SETTLED")
	began := time.Now()
	id := h.pay("k-1", 1500)
	h.waitStatus(id, "SENT")
	// Risco, reserva e envio sem espera entre eles: com uma espera de repetição (500 ms) por passo, passaria de 1,5 s.
	if took := time.Since(began); took > 2*ledgerRetryAfter {
		t.Fatalf("risco, reserva e envio levaram %v", took)
	}
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: h.row(id).e2e, Status: "ACSC"})
	r := h.waitStatus(id, "SETTLED")
	// Saga terminada sai de cena: nada fica consultando o banco em volta.
	if n := h.commitsDuring(2 * time.Second); n > 200 {
		t.Fatalf("%d transações em 2 s depois da saga terminar", n)
	}
	if !endToEndID.MatchString(r.e2e) || r.e2e[1:9] != ispb || r.version != 4 || r.step != "done" {
		t.Fatalf("linha: %+v", r)
	}
	if n := h.ledger.count(id + ":reserve"); n != 1 {
		t.Fatalf("reservas: %d", n)
	}
	// RECEIVED, RESERVED, SENT e SETTLED, cada um com a sua versão.
	if got := h.statuses(id); fmt.Sprint(got) != "[RECEIVED RESERVED SENT SETTLED]" {
		t.Fatalf("eventos: %v", got)
	}
}

func TestRjctReleasesAndRejects(t *testing.T) {
	h := newHarness(t)
	h.spi.setOnSend(func(e2e string, n int) int {
		h.spi.emit(pacs{Type: "pacs.002", EndToEndID: e2e, Status: "RJCT", Reason: "AM04"})
		return http.StatusCreated
	})
	h.start()
	id := h.pay("k-1", 1500)
	h.waitStatus(id, "REJECTED")
	if h.ledger.count(id+":release") != 1 || h.ledger.count(id+":settle") != 0 {
		t.Fatal("comandos fora do esperado")
	}
}

func TestInsufficientFundsRejectsWithoutSending(t *testing.T) {
	h := newHarness(t)
	h.ledger.set(func(*ledgerv1.ExecuteRequest) ledgerv1.Outcome { return ledgerv1.Outcome_OUTCOME_INSUFFICIENT_FUNDS })
	h.start()
	id := h.pay("k-1", 1500)
	r := h.waitStatus(id, "REJECTED")
	if h.spi.sent(r.e2e) != 0 || h.ledger.count(id+":release") != 0 {
		t.Fatal("pagamento recusado foi enviado ou liberado")
	}
}

func score(n int32, degraded bool) scoreFunc {
	return func(*riskv1.ScoreRequest) (*riskv1.ScoreResponse, error) {
		return &riskv1.ScoreResponse{Score: n, Degraded: degraded}, nil
	}
}

func TestRiskDecision(t *testing.T) {
	slow := func(*riskv1.ScoreRequest) (*riskv1.ScoreResponse, error) {
		time.Sleep(200 * time.Millisecond)
		return &riskv1.ScoreResponse{Score: 10}, nil
	}
	zero := func(*riskv1.ScoreRequest) (*riskv1.ScoreResponse, error) { return &riskv1.ScoreResponse{}, nil }
	high := func(*riskv1.ScoreRequest) (*riskv1.ScoreResponse, error) {
		return &riskv1.ScoreResponse{Score: 950}, nil
	}
	failing := func(*riskv1.ScoreRequest) (*riskv1.ScoreResponse, error) { return nil, errors.New("fora") }
	for _, c := range []struct {
		name     string
		score    scoreFunc
		amount   int64
		status   string
		degraded bool
	}{
		{"lento e valor baixo segue degradado", slow, riskLowAmountCents, "SETTLED", true},
		{"lento e valor alto é recusado", slow, riskLowAmountCents + 1, "REJECTED", false},
		{"nota zero é falha", zero, riskLowAmountCents + 1, "REJECTED", false},
		{"erro e valor baixo segue degradado", failing, 100, "SETTLED", true},
		{"nota alta é recusada", high, 100, "REJECTED", false},
		{"nota 1 é válida", score(1, false), riskLowAmountCents + 1, "SETTLED", false},
		{"nota 899 passa", score(riskRefuseScore-1, false), 100, "SETTLED", false},
		{"nota 900 é recusada", score(riskRefuseScore, false), 100, "REJECTED", false},
		{"nota 1000 é recusada", score(1000, false), 100, "REJECTED", false},
		{"nota 1001 é falha", score(1001, false), riskLowAmountCents + 1, "REJECTED", false},
		{"nota degradada do risco é registrada", score(10, true), riskLowAmountCents + 1, "SETTLED", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			h.start()
			// Primeiro pagamento com a nota padrão: a conexão gRPC abre fora do prazo de 50 ms.
			h.waitStatus(h.pay("k-0", 100), "SETTLED")
			h.risk.score.Store(&c.score)
			id := h.pay("k-1", c.amount)
			r := h.waitStatus(id, c.status)
			if r.degraded != c.degraded {
				t.Fatalf("degradado: %v", r.degraded)
			}
			if c.status == "REJECTED" && h.ledger.count(id+":reserve") != 0 {
				t.Fatal("recusado pelo risco chegou a reservar")
			}
		})
	}
}

func TestSpiSilenceKeepsHoldAndResendsSameEndToEndId(t *testing.T) {
	h := newHarness(t)
	h.cfg.giveUpAfter = 2 * time.Second
	logs := captureLogs(t)
	// Primeiro envio: conexão derrubada; segundo: 500. Os dois são resultado desconhecido. Depois, silêncio.
	h.spi.setOnSend(func(_ string, n int) int {
		switch n {
		case 1:
			return 0
		case 2:
			return http.StatusInternalServerError
		}
		return http.StatusCreated
	})
	h.start()
	id := h.pay("k-1", 1500)
	r := h.waitStatus(id, "UNKNOWN")
	h.eventually("três envios do mesmo EndToEndId", func() bool { return h.spi.sent(r.e2e) >= 3 })
	// Perto do limite: para de reenviar, mantém a reserva e não recusa.
	h.eventually("parou de reenviar", func() bool { return h.row(id).step == "stalled" })
	if !strings.Contains(logs.String(), "alert=true") {
		t.Fatalf("sem alerta: %s", logs)
	}
	sent := h.spi.sent(r.e2e)
	time.Sleep(3 * h.cfg.resendAfter)
	r = h.row(id)
	if r.status != "UNKNOWN" || h.spi.sent(r.e2e) != sent || h.spi.sent(r.e2e) > 9 {
		t.Fatalf("depois do limite: %+v, %d envios", r, h.spi.sent(r.e2e))
	}
	if h.ledger.count(id+":release") != 0 || h.ledger.count(id+":settle") != 0 || h.ledger.count(id+":reserve") != 1 {
		t.Fatal("reserva mexida")
	}
	h.spi.mu.Lock()
	ids := len(h.spi.sends)
	h.spi.mu.Unlock()
	if ids != 1 {
		t.Fatalf("EndToEndIds enviados: %d", ids)
	}
	// A resposta que chega depois do limite ainda vale.
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: r.e2e, Status: "ACSC"})
	h.waitStatus(id, "SETTLED")
}

func TestLateAcscAfterResendSettlesOnce(t *testing.T) {
	h := newHarness(t)
	logs := captureLogs(t)
	h.spi.setOnSend(func(string, int) int { return http.StatusCreated })
	h.start()
	id := h.pay("k-1", 1500)
	r := h.waitStatus(id, "UNKNOWN")
	h.eventually("reenvio", func() bool { return h.spi.sent(r.e2e) >= 2 })
	// O ACSC do primeiro envio chega atrasado, e o do reenvio chega de novo.
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: r.e2e, Status: "ACSC"})
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: r.e2e, Status: "ACSC"})
	h.waitStatus(id, "SETTLED")
	// Resposta em conflito depois da final: alerta, nada muda.
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: r.e2e, Status: "RJCT", Reason: "AB03"})
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: "E" + ispb + "202612141200unknownE2E01", Status: "ACSC"})
	h.eventually("cursor no fim", func() bool {
		return h.count("SELECT count(*) FROM spi_cursor WHERE next LIKE '%/c4'") == 1
	})
	if h.ledger.count(id+":settle") != 1 || h.ledger.count(id+":release") != 0 {
		t.Fatal("comandos fora do esperado")
	}
	// O ACSC repetido não alerta; o RJCT depois da resposta final alerta uma vez.
	var alerts []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, "alerta: resposta do SPI") {
			alerts = append(alerts, line)
		}
	}
	if len(alerts) != 1 || !strings.Contains(alerts[0], "alert=true") || !strings.Contains(alerts[0], "status=RJCT") {
		t.Fatalf("alertas: %q", alerts)
	}
	// A leitura segue o PI-Pull-Next de cada resposta.
	h.eventually("leitura com o último cursor", func() bool { return h.spi.pulled("c4") })
	if n := h.count("SELECT count(*) FROM outbox WHERE payload->>'status' = 'SETTLED'"); n != 1 {
		t.Fatalf("eventos SETTLED: %d", n)
	}
}

func TestReturnWaitsForSettlement(t *testing.T) {
	h := newHarness(t)
	h.spi.setOnSend(func(e2e string, n int) int {
		if n == 1 {
			// A devolução chega antes da efetivação.
			h.spi.emit(pacs{Type: "pacs.004", EndToEndID: e2e, ReturnID: "D1", AmountCents: 500})
			h.spi.emit(pacs{Type: "pacs.004", EndToEndID: e2e, ReturnID: "D1", AmountCents: 500})
		}
		return http.StatusCreated
	})
	h.start()
	id := h.pay("k-1", 1500)
	r := h.waitStatus(id, "SENT")
	h.eventually("devolução guardada", func() bool { return h.count("SELECT count(*) FROM returns") == 1 })
	if n := h.count("SELECT count(*) FROM outbox WHERE subject = 'return.received'"); n != 0 {
		t.Fatalf("devolução publicada antes da efetivação: %d", n)
	}
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: r.e2e, Status: "ACSC"})
	h.waitStatus(id, "SETTLED")
	// A guardada sai na mesma transação da efetivação.
	if n := h.count("SELECT count(*) FROM outbox WHERE subject = 'return.received' AND payload->>'return_id' = 'D1'"); n != 1 {
		t.Fatalf("devolução guardada publicada %d vezes", n)
	}
	h.spi.emit(pacs{Type: "pacs.004", EndToEndID: r.e2e, ReturnID: "D2", AmountCents: 100})
	h.eventually("duas devoluções publicadas", func() bool {
		return h.count("SELECT count(*) FROM outbox WHERE subject = 'return.received' AND payload->>'account_id' = 'acc-1' AND payload->>'payment_id' = $1 AND published_at IS NOT NULL", id) == 2
	})
	msg := lastMessage(t, "return.received")
	validate(t, "return.received", msg.Data)
	validateHeaders(t, msg)
}

func TestRestartResumesNonFinalPayments(t *testing.T) {
	h := newHarness(t)
	h.ledger.set(func(*ledgerv1.ExecuteRequest) ledgerv1.Outcome { return ledgerv1.Outcome_OUTCOME_RETRY })
	h.start()
	stuckReserve := h.pay("k-1", 1500)
	h.eventually("reserva repetida", func() bool { return h.ledger.count(stuckReserve+":reserve") >= 2 })
	h.stop()
	// Reinício 1: a reserva repetida volta a andar e fica à espera do SPI, com outro pagamento.
	h.ledger.set(nil)
	h.spi.setOnSend(func(string, int) int { return http.StatusCreated })
	h.start()
	waiting := h.pay("k-2", 1600)
	h.waitStatus(stuckReserve, "SENT")
	h.waitStatus(waiting, "SENT")
	h.stop()
	// Com o serviço parado, um pagamento recém-gravado. Reinício 2: os três terminam.
	if _, err := h.pool.Exec(context.Background(), `INSERT INTO payments (idempotency_key, request_hash, account_id, amount_cents, end_to_end_id, status, step)
		VALUES ('k-3', '\x00', 'acc-1', 1700, $1, 'RECEIVED', 'risk')`, newEndToEndID(time.Now())); err != nil {
		t.Fatal(err)
	}
	h.spi.setOnSend(nil)
	h.start()
	for _, id := range []string{stuckReserve, waiting} {
		h.spi.emit(pacs{Type: "pacs.002", EndToEndID: h.row(id).e2e, Status: "ACSC"})
		h.waitStatus(id, "SETTLED")
	}
	h.eventually("pagamento gravado com o serviço parado", func() bool {
		return h.count("SELECT count(*) FROM payments WHERE idempotency_key = 'k-3' AND status = 'SETTLED'") == 1
	})
}

func TestWindowReleasedOnEveryError(t *testing.T) {
	const total = 10 * ledgerWindow
	// O falso só responde com a janela cheia (ou no fim): o máximo em voo é exatamente 32.
	fake := &fakeLedger{holdUntil: ledgerWindow, expect: total}
	errorsCycle := []ledgerv1.Outcome{
		ledgerv1.Outcome_OUTCOME_INSUFFICIENT_FUNDS, ledgerv1.Outcome_OUTCOME_ACCOUNT_CLOSED,
		ledgerv1.Outcome_OUTCOME_CONFLICT, ledgerv1.Outcome_OUTCOME_RETRY, ledgerv1.Outcome_OUTCOME_UNSPECIFIED,
	}
	var n int
	fake.set(func(*ledgerv1.ExecuteRequest) ledgerv1.Outcome {
		n++
		return errorsCycle[n%len(errorsCycle)]
	})
	addr := serveGRPC(t, func(s *grpc.Server) { ledgerv1.RegisterLedgerServiceServer(s, fake) })
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	l := newLedger(t.Context(), ledgerv1.NewLedgerServiceClient(conn), 10*time.Second) // prazo longe: aqui todo comando tem resposta
	var wg sync.WaitGroup
	results := make(chan error, total)
	for i := range total {
		wg.Go(func() {
			out, err := l.execute(t.Context(), &ledgerv1.ExecuteRequest{CommandId: fmt.Sprintf("p%d:reserve", i), PaymentId: fmt.Sprint("p", i)})
			if err == nil && out == ledgerv1.Outcome_OUTCOME_APPLIED {
				err = errors.New("APPLIED inesperado")
			}
			results <- err
		})
	}
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	if fake.maxInflight != ledgerWindow || len(l.slots) != 0 {
		t.Fatalf("em voo: máximo %d, vagas presas %d", fake.maxInflight, len(l.slots))
	}
}

func TestWindowReleasedWhenStreamFails(t *testing.T) {
	fake := &fakeLedger{delay: time.Hour}
	addr := serveGRPC(t, func(s *grpc.Server) { ledgerv1.RegisterLedgerServiceServer(s, fake) })
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	// Prazo de 1 s: só precisa estourar com o falso calado e sobrar para a ida e volta local depois.
	l := newLedger(t.Context(), ledgerv1.NewLedgerServiceClient(conn), time.Second)
	var wg sync.WaitGroup
	for i := range 2 * ledgerWindow {
		wg.Go(func() {
			if _, err := l.execute(t.Context(), &ledgerv1.ExecuteRequest{CommandId: fmt.Sprint(i)}); err == nil {
				t.Error("comando sem resposta não deu erro")
			}
		})
	}
	wg.Wait()
	if len(l.slots) != 0 {
		t.Fatalf("vagas presas: %d", len(l.slots))
	}
	// O próximo comando abre outro stream.
	fake.mu.Lock()
	fake.delay = 0
	fake.mu.Unlock()
	if out, err := l.execute(t.Context(), &ledgerv1.ExecuteRequest{CommandId: "depois"}); err != nil || out != ledgerv1.Outcome_OUTCOME_APPLIED {
		t.Fatalf("depois da queda: %v %v", out, err)
	}
}

func TestOutboxPublishesRowCommittedLate(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	// Transação aberta pega o id menor e só confirma depois de outras publicadas.
	late, err := h.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var lateID int64
	if err := late.QueryRow(ctx, `INSERT INTO outbox (subject, payload, traceparent)
		VALUES ('payment.updated', '{"n":"late"}', '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01') RETURNING id`).Scan(&lateID); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if _, err := h.pool.Exec(ctx, `INSERT INTO outbox (subject, payload, traceparent)
			VALUES ('payment.updated', '{}', '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01')`); err != nil {
			t.Fatal(err)
		}
	}
	h.start()
	h.eventually("as 20 publicadas", func() bool {
		return h.count("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL") == 20
	})
	if err := late.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	h.eventually("a atrasada publicada", func() bool {
		return h.count("SELECT count(*) FROM outbox WHERE id = $1 AND published_at IS NOT NULL", lateID) == 1
	})
	msg := lastMessage(t, "payment.updated")
	if msg.Header.Get("ce-id") != fmt.Sprint(lateID) || string(msg.Data) != `{"n": "late"}` ||
		msg.Header.Get("ce-source") != "pay-command-ms" || msg.Header.Get("ce-type") != "payment.updated" ||
		msg.Header.Get("traceparent") != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatalf("mensagem: %v %s", msg.Header, msg.Data)
	}
	if _, err := time.Parse(time.RFC3339Nano, msg.Header.Get("ce-time")); err != nil || msg.Header.Get("ce-time")[len(msg.Header.Get("ce-time"))-1] != 'Z' {
		t.Fatalf("ce-time: %q", msg.Header.Get("ce-time"))
	}
}

func lastMessage(t *testing.T, subject string) *nats.Msg {
	t.Helper()
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := js.Stream(t.Context(), "PAY")
	if err != nil {
		t.Fatal(err)
	}
	m, err := stream.GetLastMsgForSubject(t.Context(), subject)
	if err != nil {
		t.Fatal(err)
	}
	return &nats.Msg{Header: m.Header, Data: m.Data}
}

func TestPaymentUpdatedMatchesContract(t *testing.T) {
	h := newHarness(t)
	h.spi.setOnSend(func(string, int) int { return http.StatusCreated })
	h.start()
	id := h.pay("k-1", 1500)
	h.waitStatus(id, "SENT")
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: h.row(id).e2e, Status: "ACSC"})
	h.waitStatus(id, "SETTLED")
	h.eventually("tudo publicado", func() bool { return h.count("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0 })
	msg := lastMessage(t, "payment.updated")
	validate(t, "payment.updated", msg.Data)
	validateHeaders(t, msg)
	var body map[string]any
	if err := json.Unmarshal(msg.Data, &body); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"payment_id": id, "account_id": "acc-1", "version": 4.0, "status": "SETTLED", "amount_cents": 1500.0, "end_to_end_id": h.row(id).e2e}
	if fmt.Sprint(body) != fmt.Sprint(want) {
		t.Fatalf("corpo: %v", body)
	}
}

func TestSettleRetriesUntilApplied(t *testing.T) {
	h := newHarness(t)
	var settles atomic.Int32
	h.ledger.set(func(req *ledgerv1.ExecuteRequest) ledgerv1.Outcome {
		if req.GetSettle() != nil && settles.Add(1) <= 2 {
			return ledgerv1.Outcome_OUTCOME_RETRY
		}
		return ledgerv1.Outcome_OUTCOME_APPLIED
	})
	h.start()
	id := h.pay("k-1", 1500)
	h.waitStatus(id, "SETTLED")
	if n := h.ledger.count(id + ":settle"); n != 3 {
		t.Fatalf("efetivações: %d", n)
	}
}

func TestOutboxWaitsWhileNatsRejects(t *testing.T) {
	h := newHarness(t)
	logs := captureLogs(t)
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	// Sem o stream, o JetStream recusa a publicação.
	if err := js.DeleteStream(t.Context(), "PAY"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = createStream(context.Background()) })
	for range 2 {
		if _, err := h.pool.Exec(context.Background(), `INSERT INTO outbox (subject, payload, traceparent)
			VALUES ('payment.updated', '{}', '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01')`); err != nil {
			t.Fatal(err)
		}
	}
	h.start()
	h.eventually("falha registrada", func() bool { return strings.Contains(logs.String(), "publicação do outbox falhou") })
	if n := h.count("SELECT count(*) FROM outbox WHERE published_at IS NOT NULL"); n != 0 {
		t.Fatalf("marcadas sem publicar: %d", n)
	}
	if err := createStream(t.Context()); err != nil {
		t.Fatal(err)
	}
	h.eventually("publicadas depois da volta", func() bool {
		return h.count("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0
	})
}

func TestUpdatedAtFollowsEveryChange(t *testing.T) {
	h := newHarness(t)
	h.start()
	id := h.pay("k-1", 1500)
	h.waitStatus(id, "SETTLED")
	// O evento sai na transação da mudança: now() é o mesmo nos dois.
	if n := h.count(`SELECT count(*) FROM payments p WHERE id = $1 AND updated_at = (SELECT max(created_at) FROM outbox
		WHERE subject = 'payment.updated' AND payload->>'payment_id' = $1::text) AND updated_at > created_at`, id); n != 1 {
		t.Fatal("updated_at não é a hora da efetivação")
	}
	// A resposta do SPI muda o step sem evento: updated_at também anda.
	e2e := newEndToEndID(time.Now())
	other := h.insertPayment("k-2", e2e, "SENT", "await")
	before := h.count("SELECT extract(epoch FROM updated_at)::int FROM payments WHERE id = $1", other)
	h.ledger.set(func(*ledgerv1.ExecuteRequest) ledgerv1.Outcome { return ledgerv1.Outcome_OUTCOME_RETRY })
	if _, err := h.pool.Exec(context.Background(), "UPDATE payments SET updated_at = updated_at - interval '1 hour' WHERE id = $1", other); err != nil {
		t.Fatal(err)
	}
	h.spi.emit(pacs{Type: "pacs.002", EndToEndID: e2e, Status: "ACSC"})
	h.eventually("step settle com updated_at novo", func() bool {
		return h.count("SELECT count(*) FROM payments WHERE id = $1 AND step = 'settle' AND extract(epoch FROM updated_at)::int >= $2", other, before) == 1
	})
}
