package main

import (
	"context"
	"errors"
	"sync"
	"time"

	ledgerv1 "github.com/open-eda-labs/pay-command-ms/internal/gen/ledger/v1"
)

// Janela fixa do stream do ledger (contrato): no máximo 32 comandos em voo.
const ledgerWindow = 32

var errNoAnswer = errors.New("ledger sem resposta")

// ledger fala com o LedgerService por um stream bidirecional. A vaga da janela volta quando o
// comando tem resposta, qualquer que seja, ou quando o stream cai: nunca fica presa.
type ledger struct {
	base    context.Context
	client  ledgerv1.LedgerServiceClient
	timeout time.Duration
	slots   chan struct{}
	mu      sync.Mutex
	stream  *ledgerStream
}

type ledgerStream struct {
	l       *ledger
	cancel  context.CancelFunc
	send    func(*ledgerv1.ExecuteRequest) error
	mu      sync.Mutex
	pending map[string]*call // por command_id; um comando por pagamento em voo
}

// call fecha done quando o comando tem resposta (ok) ou fica sem ela (stream caiu).
type call struct {
	done chan struct{}
	out  ledgerv1.Outcome
	ok   bool
}

func newLedger(base context.Context, client ledgerv1.LedgerServiceClient, timeout time.Duration) *ledger {
	return &ledger{base: base, client: client, timeout: timeout, slots: make(chan struct{}, ledgerWindow)}
}

// execute manda o comando e espera o resultado. Erro quer dizer "sem resposta": o chamador repete
// com o mesmo command_id, nunca trata como recusa.
func (l *ledger) execute(ctx context.Context, req *ledgerv1.ExecuteRequest) (ledgerv1.Outcome, error) {
	select {
	case l.slots <- struct{}{}:
	case <-ctx.Done():
		return ledgerv1.Outcome_OUTCOME_UNSPECIFIED, ctx.Err()
	}
	s, err := l.open()
	if err != nil {
		<-l.slots
		return ledgerv1.Outcome_OUTCOME_UNSPECIFIED, err
	}
	c := s.register(req.GetCommandId())
	if err := s.send(req); err != nil {
		s.fail()
	}
	timer := time.NewTimer(l.timeout)
	defer timer.Stop()
	select {
	case <-c.done:
		if c.ok {
			return c.out, nil
		}
	case <-timer.C:
		// shortcut: um comando lento derruba os 31 em voo, que repetem com o mesmo command_id; separar por comando quando a carga da onda 2 mostrar o custo.
		// Sem resposta no prazo: o stream recomeça e devolve todas as vagas dele. No desligamento,
		// o stream cai com o contexto base e a resposta fecha.
		s.fail()
	}
	return ledgerv1.Outcome_OUTCOME_UNSPECIFIED, errNoAnswer
}

// open devolve o stream vivo ou abre outro. O stream vive com o serviço; o prazo é por comando.
func (l *ledger) open() (*ledgerStream, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stream != nil {
		return l.stream, nil
	}
	ctx, cancel := context.WithCancel(l.base)
	stream, err := l.client.Execute(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	s := &ledgerStream{l: l, cancel: cancel, pending: map[string]*call{}}
	var sendMu sync.Mutex
	s.send = func(req *ledgerv1.ExecuteRequest) error {
		sendMu.Lock() // o gRPC não aceita Send concorrente no mesmo stream
		defer sendMu.Unlock()
		return stream.Send(req)
	}
	l.stream = s
	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				s.fail()
				return
			}
			s.deliver(resp)
		}
	}()
	return s, nil
}

// register guarda o comando antes do envio. Num stream que já caiu, o envio falha e fail devolve a vaga.
func (s *ledgerStream) register(commandID string) *call {
	c := &call{done: make(chan struct{})}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pending[commandID] = c
	return c
}

func (s *ledgerStream) deliver(resp *ledgerv1.ExecuteResponse) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.pending[resp.GetCommandId()]; ok {
		delete(s.pending, resp.GetCommandId())
		c.out, c.ok = resp.GetOutcome(), true
		close(c.done)
		<-s.l.slots
	}
}

// fail encerra o stream: cada comando pendente fica sem resposta e devolve a vaga. Repetir não faz nada.
func (s *ledgerStream) fail() {
	s.l.mu.Lock()
	if s.l.stream == s {
		s.l.stream = nil
	}
	s.l.mu.Unlock()
	s.cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, c := range s.pending {
		delete(s.pending, id)
		close(c.done)
		<-s.l.slots
	}
}
