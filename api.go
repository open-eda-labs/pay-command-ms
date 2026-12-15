package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/open-eda-labs/pay-command-ms/internal/db"
)

// ISPB sintético deste banco. O pattern do contrato é [0-9A-Z]{8}.
const ispb = "LAB00001"

// Pattern do id do contrato (contract/events/payment.updated/schema.yaml), também usado na chave.
var validID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)

// Pattern do EndToEndIdType do pacs.008.spi.1.16.xsd (contract/events/payment.updated/schema.yaml).
var endToEndID = regexp.MustCompile(`^E[0-9A-Z]{8}[0-9]{4}[0-1][0-9][0-3][0-9][0-2][0-9][0-5][0-9][a-zA-Z0-9]{11}$`)

// paymentRequest é o tipo próprio da entrada: nada do corpo vai direto para a linha do banco.
type paymentRequest struct {
	AccountID   string `json:"account_id"`
	AmountCents int64  `json:"amount_cents"`
}

func (a *app) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/payments", a.createPayment)
	return mux
}

// decodeRequest aceita só o objeto do contrato, uma vez. Valor fora do int64 falha na decodificação.
func decodeRequest(r io.Reader) (paymentRequest, bool) {
	var req paymentRequest
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(&struct{}{}) != io.EOF {
		return req, false
	}
	return req, req.AmountCents > 0 && validID.MatchString(req.AccountID)
}

func (a *app) createPayment(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	req, ok := decodeRequest(http.MaxBytesReader(w, r.Body, 4096))
	if !ok || !validID.MatchString(key) {
		http.Error(w, "pedido inválido", http.StatusBadRequest)
		return
	}
	canonical, _ := json.Marshal(req) // corpo canônico: espaço e ordem dos campos não mudam a chave
	hash := sha256.Sum256(canonical)
	p, created, err := a.insertPayment(r.Context(), key, hash[:], req)
	switch {
	case err != nil:
		slog.Error("gravar pagamento falhou", "err", err)
		http.Error(w, "tente de novo", http.StatusServiceUnavailable)
		return
	case !bytes.Equal(p.RequestHash, hash[:]):
		http.Error(w, "chave de idempotência usada com outro corpo", http.StatusConflict)
		return
	case created:
		a.start(r.Context(), p.ID)
	}
	w.Header().Set("Location", "/v1/payments/"+p.ID)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"payment_id": p.ID, "status": p.Status})
}

// insertPayment grava o pedido, o EndToEndId e o evento RECEIVED, ou devolve o pagamento da chave.
func (a *app) insertPayment(ctx context.Context, key string, hash []byte, req paymentRequest) (p db.Payment, created bool, err error) {
	err = pgx.BeginFunc(ctx, a.pool, func(tx pgx.Tx) error {
		q := db.New(tx)
		p, err = q.InsertPayment(ctx, db.InsertPaymentParams{
			IdempotencyKey: key, RequestHash: hash, AccountID: req.AccountID,
			AmountCents: req.AmountCents, EndToEndID: newEndToEndID(time.Now()),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			p, err = q.PaymentByKey(ctx, key)
			return err
		}
		created = err == nil
		if created {
			err = paymentUpdated(ctx, q, p)
		}
		return err
	})
	return p, created, err
}

// newEndToEndID: E + ISPB + data e hora UTC + 11 caracteres aleatórios (55 bits; a coluna é UNIQUE).
func newEndToEndID(now time.Time) string {
	return "E" + ispb + now.UTC().Format("200601021504") + rand.Text()[:11]
}
