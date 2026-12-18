// pay-command-ms recebe POST /v1/payments, orquestra a saga do pagamento (risco, reserva no
// ledger, ordem ao SPI, efetivação ou liberação) e publica os eventos pelo outbox.
package main

//go:generate go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.30.0 generate
//go:generate go run github.com/bufbuild/buf/cmd/buf@v1.76.0 generate

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/pressly/goose/v3"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/open-eda-labs/pay-command-ms/internal/db"
	ledgerv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/ledger/v1"
	riskv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/risk/v1"
)

// Prazos e limites explícitos (ADR-0017, item 6). O padrão do net/http e do gRPC é sem prazo.
const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 10 * time.Second       // corpo do POST é pequeno; cliente lento não segura conexão
	writeTimeout      = 10 * time.Second       // nenhuma resposta da API espera saga: só banco local
	idleTimeout       = 60 * time.Second       // sem ele, herda o ReadTimeout
	shutdownTimeout   = 10 * time.Second       // cabe no terminationGracePeriodSeconds padrão do Kubernetes, 30 s
	maxConns          = 6                      // HTTP, outbox e varredura; a leitura do SPI tem conexão própria
	sagaConns         = 10                     // passos em curso: cada um segura a conexão com a linha travada; pool à parte para não tomar a do HTTP
	riskTimeout       = 50 * time.Millisecond  // contrato do RiskService
	ledgerTimeout     = 5 * time.Second        // por comando; estourou, o stream recomeça e o comando se repete
	ledgerRetryAfter  = 500 * time.Millisecond // OUTCOME_RETRY ou sem resposta: repete com o mesmo command_id
	spiSendTimeout    = 5 * time.Second        // estourou, vira UNKNOWN e o reenvio de 10 s cobre; nunca recusa
	spiPullTimeout    = 30 * time.Second       // cobre o long-poll do SPI, 5 s, com folga
	spiRetryAfter     = time.Second            // leitura do SPI falhou: tenta de novo
	publishTimeout    = 5 * time.Second        // espera da confirmação (PubAck) do JetStream
	publishEvery      = 100 * time.Millisecond // atraso máximo do evento sem lote cheio; varre o outbox 10 vezes/s
	resendAfter       = 10 * time.Second       // SPI sem resposta: reenvia a mesma ordem
	giveUpAfter       = 23 * time.Hour         // perto de 24 h: para de reenviar, mantém a reserva e alerta
)

type config struct {
	addr, databaseURL, natsURL, riskAddr, ledgerAddr, spiURL string
	resendAfter, giveUpAfter                                 time.Duration
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(ctx, config{
		addr:        ":8080",
		databaseURL: os.Getenv("DATABASE_URL"),
		natsURL:     os.Getenv("NATS_URL"),
		riskAddr:    os.Getenv("RISK_ADDR"),
		ledgerAddr:  os.Getenv("LEDGER_ADDR"),
		spiURL:      os.Getenv("SPI_URL"),
		resendAfter: resendAfter,
		giveUpAfter: giveUpAfter,
	})
	if err != nil {
		slog.Error("pay-command-ms parou", "err", err)
		os.Exit(1)
	}
}

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer func() { _ = sqlDB.Close() }()
	dir, err := fs.Sub(db.Migrations, "migrations")
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, sqlDB, dir)
	if err != nil {
		return err
	}
	_, err = p.Up(ctx)
	return err
}

// connect abre o banco e migra. Banco fora do ar ao subir: não escuta a porta (não fica pronto)
// e tenta de novo a cada segundo.
func connect(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	for err = migrate(ctx, pool); err != nil && ctx.Err() == nil; err = migrate(ctx, pool) {
		slog.Warn("migração falhou; nova tentativa em 1 s", "err", err)
		sleepCtx(ctx, time.Second)
	}
	if err != nil {
		pool.Close()
	}
	return pool, err
}

func run(ctx context.Context, cfg config) error {
	// shortcut: spans sem exportador; o OTLP entra com o deploy da onda 2.
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.TraceContext{})
	pool, err := connect(ctx, cfg.databaseURL)
	if err != nil {
		return ignoreCanceled(err)
	}
	defer pool.Close()
	sagaCfg := pool.Config()
	sagaCfg.MaxConns = sagaConns
	saga, err := pgxpool.NewWithConfig(ctx, sagaCfg)
	if err != nil {
		return err
	}
	defer saga.Close()
	nc, err := nats.Connect(cfg.natsURL)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	// Sem TLS no lab: tráfego dentro do cluster; TLS e autenticação entram com o deploy da onda 2.
	dial := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithStatsHandler(otelgrpc.NewClientHandler())}
	riskConn, err := grpc.NewClient(cfg.riskAddr, dial...)
	if err != nil {
		return err
	}
	defer func() { _ = riskConn.Close() }()
	ledgerConn, err := grpc.NewClient(cfg.ledgerAddr, dial...)
	if err != nil {
		return err
	}
	defer func() { _ = ledgerConn.Close() }()

	g, gctx := errgroup.WithContext(ctx)
	a := &app{
		cfg:     cfg,
		pool:    pool,
		saga:    saga,
		q:       db.New(pool),
		js:      js,
		risk:    riskv1.NewRiskServiceClient(riskConn),
		ledger:  newLedger(gctx, ledgerv1.NewLedgerServiceClient(ledgerConn), ledgerTimeout),
		spi:     &spiClient{base: cfg.spiURL, http: &http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport)}},
		base:    gctx,
		running: map[string]chan struct{}{},
	}
	srv := &http.Server{
		Addr:              cfg.addr,
		Handler:           otelhttp.NewHandler(a.routes(), "pay-command-ms"),
		BaseContext:       func(net.Listener) context.Context { return gctx },
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}
	g.Go(srv.ListenAndServe)
	g.Go(func() error {
		<-gctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		return srv.Shutdown(shutdown)
	})
	g.Go(func() error { return a.resume(gctx) })
	g.Go(func() error { return a.readSPI(gctx) })
	g.Go(func() error { return a.publish(gctx) })
	err = g.Wait()
	a.drivers.Wait()
	return ignoreCanceled(err)
}

func ignoreCanceled(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

type app struct {
	cfg    config
	pool   *pgxpool.Pool
	saga   *pgxpool.Pool // só os passos da saga
	q      *db.Queries
	js     jetstream.JetStream
	risk   riskv1.RiskServiceClient
	ledger *ledger
	spi    *spiClient
	// base é o contexto da vida do serviço: a saga não morre com a requisição que a criou.
	base    context.Context
	mu      sync.Mutex
	running map[string]chan struct{} // pagamento com saga em execução e o canal que a acorda
	drivers sync.WaitGroup
}
