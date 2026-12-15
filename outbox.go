package main

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"
)

// publish manda ao NATS as linhas do outbox ainda sem marca, até o serviço parar. Seleciona por
// "sem marca", nunca por id > último: uma transação que confirma tarde ainda sai.
func (a *app) publish(ctx context.Context) error {
	for ctx.Err() == nil {
		if err := a.publishBatch(ctx); err != nil {
			slog.Warn("publicação do outbox falhou", "err", err)
		}
		// shortcut: um lote de até 500 linhas a cada 100 ms (5 mil eventos por segundo); acima disso, repetir sem pausa quando o lote vier cheio.
		sleepCtx(ctx, publishEvery)
	}
	return nil
}

func (a *app) publishBatch(ctx context.Context) error {
	rows, err := a.q.Unpublished(ctx)
	if err != nil {
		return err
	}
	for _, r := range rows {
		id := strconv.FormatInt(r.ID, 10)
		msg := &nats.Msg{Subject: r.Subject, Data: r.Payload, Header: nats.Header{
			"ce-id":       {id},
			"ce-source":   {"pay-command-ms"},
			"ce-type":     {r.Subject},
			"ce-time":     {r.CreatedAt.UTC().Format(time.RFC3339Nano)},
			"traceparent": {r.Traceparent},
			// Deduplicação do JetStream: reenvio depois de queda entre publicar e marcar não duplica.
			nats.MsgIdHdr: {"pay-command-ms:" + id},
		}}
		pctx, cancel := context.WithTimeout(ctx, publishTimeout)
		_, err := a.js.PublishMsg(pctx, msg)
		cancel()
		if err == nil {
			err = a.q.MarkPublished(ctx, r.ID)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
