package main

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"

	"github.com/open-eda-labs/pay-command-ms/internal/db"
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

// publishBatch publica e marca numa transação: as linhas ficam travadas até a marca e a outra réplica
// as pula. Falha no meio desfaz as marcas do lote; o Nats-Msg-Id segura a repetição no stream.
func (a *app) publishBatch(ctx context.Context) error {
	return pgx.BeginFunc(ctx, a.pool, func(tx pgx.Tx) error {
		q := db.New(tx)
		rows, err := q.Unpublished(ctx)
		for _, r := range rows {
			if err == nil {
				err = a.publishRow(ctx, q, r)
			}
		}
		return err
	})
}

func (a *app) publishRow(ctx context.Context, q *db.Queries, r db.Outbox) error {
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
	defer cancel()
	if _, err := a.js.PublishMsg(pctx, msg); err != nil {
		return err
	}
	return q.MarkPublished(ctx, r.ID)
}
