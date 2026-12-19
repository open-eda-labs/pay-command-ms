package main

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	ledgerv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/ledger/v1"
)

// replica sobe outra instância do serviço no mesmo banco, com os mesmos falsos e outra porta.
func (h *harness) replica() *harness {
	h.t.Helper()
	r := *h
	r.cfg.addr = freeAddr(h.t)
	r.start()
	return &r
}

// published conta quantas vezes cada id do outbox está no stream PAY (ce-id).
func published(t *testing.T, ids map[string]int) {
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
	c, err := js.OrderedConsumer(t.Context(), "PAY", jetstream.OrderedConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	info, err := c.Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for pending := info.NumPending; pending > 0; pending-- {
		m, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := ids[m.Headers().Get("ce-id")]; ok {
			ids[m.Headers().Get("ce-id")]++
		}
	}
}

func TestTwoReplicasRunEachStepOnce(t *testing.T) {
	h := newHarness(t)
	h.cfg.resendAfter = time.Minute // aqui nenhum reenvio é esperado: o ACSC sai no primeiro envio
	// Gravados com o serviço parado: as duas réplicas os encontram ao subir.
	var ids []string
	for i := range 10 {
		ids = append(ids, h.insertPayment(fmt.Sprint("parado-", i), newEndToEndID(time.Now()), "RECEIVED", "risk"))
	}
	h.start()
	b := h.replica()
	for i := range 20 {
		ids = append(ids, []*harness{h, b}[i%2].pay(fmt.Sprint("k-", i), 1500))
	}
	for _, id := range ids {
		h.waitStatus(id, "SETTLED")
	}
	h.eventually("outbox publicado", func() bool { return h.count("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0 })
	for _, id := range ids {
		e2e := h.row(id).e2e
		if r, s, sent := h.ledger.count(id+":reserve"), h.ledger.count(id+":settle"), h.spi.sent(e2e); r != 1 || s != 1 || sent != 1 {
			t.Errorf("%s: reservas %d, efetivações %d, envios ao SPI %d", id, r, s, sent)
		}
		got := slices.DeleteFunc(h.statuses(id), func(s string) bool { return s == "RECEIVED" })
		if !slices.Equal(got, []string{"RESERVED", "SENT", "SETTLED"}) {
			t.Errorf("%s: eventos %v", id, got)
		}
	}
	h.spi.mu.Lock()
	reading, delivered := h.spi.maxReading, len(h.spi.delivered)
	for i, n := range h.spi.delivered {
		if n != 1 {
			t.Errorf("mensagem %d do SPI entregue %d vezes", i, n)
		}
	}
	h.spi.mu.Unlock()
	if reading != 1 || delivered != len(ids) {
		t.Errorf("leituras do SPI ao mesmo tempo: %d; mensagens entregues: %d de %d", reading, delivered, len(ids))
	}
	rows, err := h.pool.Query(t.Context(), "SELECT id FROM outbox")
	if err != nil {
		t.Fatal(err)
	}
	outbox := map[string]int{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		outbox[strconv.FormatInt(id, 10)] = 0
	}
	published(t, outbox)
	for id, n := range outbox {
		if n != 1 {
			t.Errorf("linha %s do outbox no stream %d vezes", id, n)
		}
	}
}

func TestStoppedReplicaWorkIsTakenOver(t *testing.T) {
	h := newHarness(t)
	h.ledger.set(func(*ledgerv1.ExecuteRequest) ledgerv1.Outcome { return ledgerv1.Outcome_OUTCOME_RETRY })
	h.start()
	h.eventually("a primeira réplica lê o SPI", func() bool { return h.spi.pulled("start") })
	b := h.replica()
	id := h.pay("k-1", 1500)
	h.eventually("reserva repetida", func() bool { return h.ledger.count(id+":reserve") >= 2 })
	// A réplica que criou o pagamento e lia o SPI para; a outra termina o pagamento.
	h.stop()
	h.ledger.set(nil)
	b.waitStatus(id, "SETTLED")
}

func TestScanSurvivesDatabaseError(t *testing.T) {
	h := newHarness(t)
	logs := captureLogs(t)
	h.start()
	// Sem a tabela, a varredura falha, avisa e continua.
	if _, err := h.pool.Exec(t.Context(), "ALTER TABLE payments RENAME TO payments_fora"); err != nil {
		t.Fatal(err)
	}
	h.eventually("aviso da varredura", func() bool { return len(alerts(logs, "varredura das sagas abertas falhou")) > 0 })
	for _, line := range alerts(logs, "varredura das sagas abertas falhou") {
		if !strings.Contains(line, "42P01") { // tabela inexistente: só a falha avisa
			t.Fatalf("aviso sem a falha: %s", line)
		}
	}
	if _, err := h.pool.Exec(t.Context(), "ALTER TABLE payments_fora RENAME TO payments"); err != nil {
		t.Fatal(err)
	}
	// Gravado sem POST: só a varredura o encontra.
	id := h.insertPayment("k-1", newEndToEndID(time.Now()), "RECEIVED", "risk")
	h.waitStatus(id, "SETTLED")
}

func TestSpiReadWarnsOnFailureNotOnShutdown(t *testing.T) {
	h := newHarness(t)
	logs := captureLogs(t)
	h.start()
	h.eventually("leitura em long-poll", func() bool { return h.spi.pulled("start") })
	h.stop() // desliga no meio do long-poll: o contexto cancelado não é falha
	if got := alerts(logs, "leitura do SPI falhou"); len(got) > 0 {
		t.Fatalf("aviso no desligamento: %v", got)
	}
	h.cfg.spiURL = "http://" + freeAddr(t) // ninguém escuta: a leitura falha e avisa
	h.start()
	h.eventually("aviso da leitura", func() bool { return len(alerts(logs, "leitura do SPI falhou")) > 0 })
	for _, line := range alerts(logs, "leitura do SPI falhou") {
		if !strings.Contains(line, "connection refused") {
			t.Fatalf("aviso sem a falha: %s", line)
		}
	}
}
