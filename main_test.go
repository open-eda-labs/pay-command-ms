package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"

	ledgerv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/ledger/v1"
	riskv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/risk/v1"
)

var (
	databaseURL = os.Getenv("DATABASE_URL")
	natsURL     = os.Getenv("NATS_URL")
)

// Sem DATABASE_URL ou NATS_URL, sobe os contêineres do compose do pay-platform. O banco ganha o
// papel e o esquema do serviço como no db/roles.sql; o NATS, o stream do contrato.
func TestMain(m *testing.M) {
	ctx := context.Background()
	var cleanup []func()
	if databaseURL == "" {
		c, err := postgres.Run(ctx, "postgres:18.7@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328", // a mesma do compose.yaml do pay-platform
			testcontainers.WithEnv(map[string]string{"POSTGRES_HOST_AUTH_METHOD": "trust"}),
			postgres.BasicWaitStrategies())
		must(err)
		cleanup = append(cleanup, func() { _ = c.Terminate(ctx) })
		admin, err := c.ConnectionString(ctx)
		must(err)
		pool, err := pgxpool.New(ctx, admin)
		must(err)
		_, err = pool.Exec(ctx, `CREATE ROLE pay_command LOGIN;
			CREATE SCHEMA command AUTHORIZATION pay_command;
			ALTER ROLE pay_command SET search_path = command`)
		must(err)
		pool.Close()
		databaseURL = strings.Replace(admin, "postgres:postgres@", "pay_command@", 1)
	}
	if natsURL == "" {
		c, err := tcnats.Run(ctx, "nats:2.11.17-alpine@sha256:e4bf19f15fd3218814a4e3c9e0064e1334bd8aa20d5984b9f1a0afd084f8cc00")
		must(err)
		cleanup = append(cleanup, func() { _ = c.Terminate(ctx) })
		natsURL, err = c.ConnectionString(ctx)
		must(err)
	}
	must(createStream(ctx))
	// Depois da subida dos contêineres, que avisa pelo log.Fatal. Log do serviço só onde o teste o lê (captureLogs): um laço sem espera não enche a memória do go test.
	slog.SetDefault(slog.New(slog.DiscardHandler))
	code := m.Run()
	for _, f := range cleanup {
		f()
	}
	os.Exit(code)
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func createStream(ctx context.Context) error {
	raw, err := os.ReadFile("contract/events/stream.json")
	if err != nil {
		return err
	}
	var cfg jetstream.StreamConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	nc, err := nats.Connect(natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	_, err = js.CreateOrUpdateStream(ctx, cfg)
	return err
}

// fakeLedger responde cada comando com outcome (APPLIED por padrão) e conta o que está em voo.
type fakeLedger struct {
	ledgerv1.UnimplementedLedgerServiceServer
	mu          sync.Mutex
	outcome     func(*ledgerv1.ExecuteRequest) ledgerv1.Outcome
	delay       time.Duration
	seen        []string
	inflight    int
	maxInflight int
	// holdUntil > 0: as respostas esperam o máximo em voo chegar a holdUntil, ou expect comandos.
	holdUntil, expect int
}

func (f *fakeLedger) held() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.holdUntil > 0 && f.maxInflight < f.holdUntil && len(f.seen) < f.expect
}

func (f *fakeLedger) Execute(stream grpc.BidiStreamingServer[ledgerv1.ExecuteRequest, ledgerv1.ExecuteResponse]) error {
	var wg sync.WaitGroup
	var send sync.Mutex
	defer wg.Wait()
	for {
		req, err := stream.Recv()
		if err != nil {
			return nil
		}
		f.mu.Lock()
		f.inflight++
		f.maxInflight = max(f.maxInflight, f.inflight)
		f.seen = append(f.seen, req.GetCommandId())
		out := ledgerv1.Outcome_OUTCOME_APPLIED
		if f.outcome != nil {
			out = f.outcome(req)
		}
		delay := f.delay
		f.mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(delay)
			for f.held() {
				time.Sleep(time.Millisecond)
			}
			f.mu.Lock()
			f.inflight--
			f.mu.Unlock()
			send.Lock()
			defer send.Unlock()
			_ = stream.Send(&ledgerv1.ExecuteResponse{CommandId: req.GetCommandId(), Outcome: out})
		}()
	}
}

func (f *fakeLedger) count(commandID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, s := range f.seen {
		if s == commandID {
			n++
		}
	}
	return n
}

func (f *fakeLedger) set(outcome func(*ledgerv1.ExecuteRequest) ledgerv1.Outcome) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.outcome = outcome
}

type scoreFunc func(*riskv1.ScoreRequest) (*riskv1.ScoreResponse, error)

// fakeRisk dá nota 100, ou o que score mandar.
type fakeRisk struct {
	riskv1.UnimplementedRiskServiceServer
	score atomic.Pointer[scoreFunc]
}

func (f *fakeRisk) Score(_ context.Context, req *riskv1.ScoreRequest) (*riskv1.ScoreResponse, error) {
	if score := f.score.Load(); score != nil {
		return (*score)(req)
	}
	return &riskv1.ScoreResponse{Score: 100}, nil
}

// fakeSPI fala o mesmo HTTP do pay-spi-sim, em memória. onSend escolhe o código do envio e,
// por padrão, o ACSC sai na primeira vez.
type fakeSPI struct {
	mu     sync.Mutex
	sends  map[string]int
	msgs   []pacs
	pulls  []string
	onSend func(e2e string, n int) int
	// Leituras em curso agora e no máximo, e quantas vezes cada mensagem saiu numa leitura.
	reading, maxReading int
	delivered           map[int]int
}

func (f *fakeSPI) pulled(cursor string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Contains(f.pulls, cursor)
}

func (f *fakeSPI) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/in/{ispb}/msgs", func(w http.ResponseWriter, r *http.Request) {
		var o struct {
			EndToEndID  string `json:"end_to_end_id"`
			AmountCents int64  `json:"amount_cents"`
		}
		_ = json.NewDecoder(r.Body).Decode(&o)
		f.mu.Lock()
		f.sends[o.EndToEndID]++
		n, onSend := f.sends[o.EndToEndID], f.onSend
		f.mu.Unlock()
		if onSend != nil {
			code := onSend(o.EndToEndID, n)
			if code == 0 {
				panic(http.ErrAbortHandler) // derruba a conexão: erro de rede para quem envia
			}
			w.WriteHeader(code)
			return
		}
		// Ordem real: o 201 sai antes de o ACSC ficar disponível na leitura.
		w.WriteHeader(http.StatusCreated)
		w.(http.Flusher).Flush()
		if n == 1 {
			f.emit(pacs{Type: "pacs.002", EndToEndID: o.EndToEndID, Status: "ACSC"})
		}
	})
	mux.HandleFunc("GET /api/v1/out/{ispb}/stream/{cursor}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.pulls = append(f.pulls, r.PathValue("cursor"))
		f.reading++
		f.maxReading = max(f.maxReading, f.reading)
		f.mu.Unlock()
		defer func() {
			f.mu.Lock()
			f.reading--
			f.mu.Unlock()
		}()
		from, _ := strconv.Atoi(strings.TrimPrefix(r.PathValue("cursor"), "c"))
		for range 20 {
			f.mu.Lock()
			batch := f.msgs[min(from, len(f.msgs)):min(from+10, len(f.msgs))]
			f.mu.Unlock()
			if len(batch) > 0 {
				out := make([]map[string]any, len(batch))
				f.mu.Lock()
				for i, m := range batch {
					out[i] = map[string]any{"resource_id": from + i, "message": m}
					f.delivered[from+i]++
				}
				f.mu.Unlock()
				w.Header().Set("PI-Pull-Next", fmt.Sprintf("/api/v1/out/%s/stream/c%d", r.PathValue("ispb"), from+len(batch)))
				_ = json.NewEncoder(w).Encode(out)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		w.Header().Set("PI-Pull-Next", fmt.Sprintf("/api/v1/out/%s/stream/c%d", r.PathValue("ispb"), from))
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func (f *fakeSPI) emit(m pacs) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgs = append(f.msgs, m)
}

func (f *fakeSPI) sent(e2e string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sends[e2e]
}

func (f *fakeSPI) setOnSend(on func(e2e string, n int) int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onSend = on
}

type harness struct {
	t      *testing.T
	pool   *pgxpool.Pool
	cfg    config
	ledger *fakeLedger
	risk   *fakeRisk
	spi    *fakeSPI
	stop   func()
}

func serveGRPC(t *testing.T, register func(*grpc.Server)) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	register(s)
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)
	return lis.Addr().String()
}

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lis.Close() }()
	return lis.Addr().String()
}

// newHarness limpa o banco, sobe os falsos e o serviço com prazos curtos.
func newHarness(t *testing.T) *harness {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := migrate(t.Context(), pool); err != nil {
		t.Fatal(err)
	}
	// Sem RESTART IDENTITY: o ce-id não se repete entre testes no mesmo stream.
	if _, err := pool.Exec(t.Context(), "TRUNCATE spi_quarantine, returns, outbox, spi_cursor, payments"); err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, pool: pool, ledger: &fakeLedger{}, risk: &fakeRisk{}, spi: &fakeSPI{sends: map[string]int{}, delivered: map[int]int{}}}
	spi := httptest.NewServer(h.spi.routes())
	t.Cleanup(spi.Close)
	riskAddr := serveGRPC(t, func(s *grpc.Server) { riskv1.RegisterRiskServiceServer(s, h.risk) })
	ledgerAddr := serveGRPC(t, func(s *grpc.Server) { ledgerv1.RegisterLedgerServiceServer(s, h.ledger) })
	h.cfg = config{
		// Depois dos falsos: um Listen(":0") deles podia pegar a porta que freeAddr acabou de soltar.
		addr:        freeAddr(t),
		databaseURL: databaseURL,
		natsURL:     natsURL,
		riskAddr:    riskAddr,
		ledgerAddr:  ledgerAddr,
		spiURL:      spi.URL,
		resendAfter: 300 * time.Millisecond,
		giveUpAfter: time.Hour,
	}
	return h
}

func (h *harness) start() {
	h.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, h.cfg) }()
	var once sync.Once
	h.stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				h.t.Errorf("run: %v", err)
			}
		})
	}
	h.t.Cleanup(h.stop)
	h.eventually("serviço no ar", func() bool {
		conn, err := net.Dial("tcp", h.cfg.addr)
		if err == nil {
			_ = conn.Close()
		}
		return err == nil
	})
}

func (h *harness) eventually(what string, cond func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatalf("não aconteceu: %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (h *harness) post(key, body string) (int, string) {
	h.t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+h.cfg.addr+"/v1/payments", strings.NewReader(body))
	if err != nil {
		h.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode, resp.Header.Get("Location")
}

// pay cria um pagamento e devolve o id.
func (h *harness) pay(key string, amount int64) string {
	h.t.Helper()
	code, loc := h.post(key, fmt.Sprintf(`{"account_id":"acc-1","amount_cents":%d}`, amount))
	if code != http.StatusAccepted {
		h.t.Fatalf("POST: %d", code)
	}
	return strings.TrimPrefix(loc, "/v1/payments/")
}

type row struct {
	status, step, e2e string
	version           int64
	degraded          bool
}

func (h *harness) row(id string) row {
	h.t.Helper()
	var r row
	if err := h.pool.QueryRow(context.Background(), "SELECT status, step, end_to_end_id, version, risk_degraded FROM payments WHERE id = $1", id).
		Scan(&r.status, &r.step, &r.e2e, &r.version, &r.degraded); err != nil {
		h.t.Fatal(err)
	}
	return r
}

func (h *harness) waitStatus(id, status string) row {
	h.t.Helper()
	h.eventually(id+" em "+status, func() bool { return h.row(id).status == status })
	return h.row(id)
}

func (h *harness) count(query string, args ...any) int {
	h.t.Helper()
	var n int
	if err := h.pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

func (h *harness) payments() int { return h.count("SELECT count(*) FROM payments") }

// syncBuffer junta o log do serviço, escrito por várias goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// captureLogs troca o log padrão por um buffer até o fim do teste.
func captureLogs(t *testing.T) *syncBuffer {
	b := &syncBuffer{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(b, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return b
}

// commitsDuring conta as transações confirmadas no banco durante d (estatística do PostgreSQL).
func (h *harness) commitsDuring(d time.Duration) int {
	h.t.Helper()
	const q = "SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()"
	before := h.count(q)
	time.Sleep(d)
	if _, err := h.pool.Exec(context.Background(), "SELECT pg_stat_clear_snapshot()"); err != nil {
		h.t.Fatal(err)
	}
	return h.count(q) - before
}

// statuses devolve os estados publicados em payment.updated, na ordem do outbox, e confere que
// a versão sempre cresce.
func (h *harness) statuses(id string) []string {
	h.t.Helper()
	rows, err := h.pool.Query(context.Background(), `SELECT payload->>'status', (payload->>'version')::bigint FROM outbox
		WHERE subject = 'payment.updated' AND payload->>'payment_id' = $1 ORDER BY id`, id)
	if err != nil {
		h.t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	var last int64
	for rows.Next() {
		var status string
		var version int64
		if err := rows.Scan(&status, &version); err != nil {
			h.t.Fatal(err)
		}
		if version <= last {
			h.t.Fatalf("versão %d depois de %d", version, last)
		}
		got, last = append(got, status), version
	}
	return got
}

// schema compila contract/events/<nome>/schema.yaml.
func schema(t *testing.T, name string) *jsonschema.Schema {
	t.Helper()
	raw, err := os.ReadFile("contract/events/" + name + "/schema.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource(name+".json", toJSON(t, doc)); err != nil {
		t.Fatal(err)
	}
	s, err := c.Compile(name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// toJSON passa o valor pelo encoding/json: o validador quer números como os do JSON.
func toJSON(t *testing.T, v any) any {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func validate(t *testing.T, name string, body []byte) {
	t.Helper()
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if err := schema(t, name).Validate(doc); err != nil {
		t.Fatalf("%s fora do contrato: %v", name, err)
	}
}

func validateHeaders(t *testing.T, msg *nats.Msg) {
	t.Helper()
	headers := map[string]any{}
	for k := range msg.Header {
		headers[k] = msg.Header.Get(k)
	}
	if err := schema(t, "headers").Validate(toJSON(t, headers)); err != nil {
		t.Fatalf("cabeçalhos fora do contrato: %v", err)
	}
}
