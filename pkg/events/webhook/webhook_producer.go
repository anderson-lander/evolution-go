package webhook_producer

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	"github.com/evolution-foundation/evolution-go/pkg/events/outbox"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
)

// Lander patch (tarefa 03, etapa 2, 03/12/2026): TENTATIVAS PROGRESSIVAS.
//
// Antes: 5 tentativas com 30 s entre elas (~2,5 min) e o evento era descartado. Em 03/12 um
// deploy do CRM ficou 10,5 min sem servidor e 13 eventos (5 mensagens) se perderam.
//
// Agora: 12 tentativas com espera crescente (5 s, 10 s, 20 s, 40 s, 80 s, 160 s, 5 min, 10 min, 10 min,
// 15 min e 15 min: ~1 h no total), com ±10 % de variação para o CRM não receber tudo no mesmo segundo quando volta.
//   - Resposta 4xx definitiva (400, 401, 403, 404, 413...) não melhora com o tempo: para na hora.
//     408, 425 e 429 são passageiras e continuam tentando.
//   - Ainda é em memória (a fila persistente é a etapa 4). Para não trocar perda de mensagem por
//     falta de memória, as entregas em espera longa somam no máximo WEBHOOK_RETRY_MAX_MB (padrão
//     64 MB). Acima disso o evento segue o esquema antigo (5 × 30 s) e o log avisa.
//   - Cada tentativa leva os cabeçalhos X-Webhook-Attempt (1, 2...) e X-Webhook-First-Attempt-At
//     (RFC 3339, UTC): o CRM sabe que o atraso foi do caminho, não do lead.
//   - Cada POST tem prazo (WEBHOOK_TIMEOUT_SEC, padrão 90 s). Antes não tinha nenhum.

const (
	headerAttempt      = "X-Webhook-Attempt"
	headerFirstAttempt = "X-Webhook-First-Attempt-At"

	defaultRetryBudgetMB = 64
	defaultTimeoutSec    = 90
)

// RetrySchedule são as esperas ENTRE tentativas (11 esperas = 12 tentativas, ~60 min).
var RetrySchedule = []time.Duration{
	5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second,
	160 * time.Second, 5 * time.Minute, 10 * time.Minute, 10 * time.Minute, 15 * time.Minute, 15 * time.Minute,
}

// LegacySchedule é o esquema de antes (5 tentativas, 30 s entre elas), usado acima do teto de memória.
var LegacySchedule = []time.Duration{30 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second}

type webhookProducer struct {
	url           string
	loggerWrapper *logger_wrapper.LoggerManager

	client   *http.Client
	schedule []time.Duration
	legacy   []time.Duration
	budget   int64 // bytes; 0 = sem espera longa
	inRetry  atomic.Int64
	sleep    func(time.Duration)
	now      func() time.Time
	jitter   func(time.Duration) time.Duration

	// Lander patch (tarefa 03, etapa 4): com a fila de saída ligada, Produce só grava.
	outbox  atomic.Pointer[outbox.Outbox]
	syncAck bool
}

// EnableOutbox liga a fila de saída persistente no produtor de webhook. syncAck diz se o
// WhatsApp só é confirmado depois de gravar (aí a falha de gravação volta como erro, e o
// WhatsApp entrega de novo); sem isso, a falha de gravação cai no caminho em memória.
func EnableOutbox(p producer_interfaces.Producer, o *outbox.Outbox, syncAck bool) bool {
	wp, ok := p.(*webhookProducer)
	if !ok || o == nil {
		return false
	}
	wp.syncAck = syncAck
	wp.outbox.Store(o)
	return true
}

func NewWebhookProducer(
	url string,
	loggerWrapper *logger_wrapper.LoggerManager,
) producer_interfaces.Producer {
	return newWebhookProducer(url, loggerWrapper)
}

func newWebhookProducer(url string, loggerWrapper *logger_wrapper.LoggerManager) *webhookProducer {
	return &webhookProducer{
		url:           url,
		loggerWrapper: loggerWrapper,
		client:        &http.Client{Timeout: time.Duration(envInt("WEBHOOK_TIMEOUT_SEC", defaultTimeoutSec)) * time.Second},
		schedule:      RetrySchedule,
		legacy:        LegacySchedule,
		budget:        int64(envInt("WEBHOOK_RETRY_MAX_MB", defaultRetryBudgetMB)) * 1024 * 1024,
		sleep:         time.Sleep,
		now:           time.Now,
		jitter:        withJitter,
	}
}

// envInt lê um inteiro >= 0 do ambiente; vazio ou inválido usa o padrão.
func envInt(name string, def int) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return def
	}
	return v
}

func withJitter(d time.Duration) time.Duration {
	if d <= 0 {
		return d
	}
	delta := time.Duration(float64(d) * 0.1 * (rand.Float64()*2 - 1))
	return d + delta
}

func (p *webhookProducer) Produce(
	queueName string,
	payload []byte,
	webhookUrl string,
	userID string,
) error {
	splitQueue := strings.Split(queueName, ".")

	if len(splitQueue) < 2 {
		return nil
	}

	if o := p.outbox.Load(); o != nil {
		return p.produceToOutbox(o, payload, webhookUrl, userID)
	}

	if p.url != "" {
		go p.sendWebhookWithRetry(p.url, payload, userID)
	}
	if webhookUrl != "" {
		go p.sendWebhookWithRetry(webhookUrl, payload, userID)
	}

	return nil
}

// produceToOutbox grava o evento na fila de saída, um por alvo (o WEBHOOK_URL global e o
// webhook da instância). Erro só volta com confirmação síncrona ao WhatsApp.
func (p *webhookProducer) produceToOutbox(o *outbox.Outbox, payload []byte, webhookUrl, userID string) error {
	var failed []string
	var firstErr error
	if p.url != "" {
		if _, err := o.Enqueue(userID, outbox.TargetGlobal, payload); err != nil {
			failed, firstErr = append(failed, p.url), err
		}
	}
	if webhookUrl != "" {
		if _, err := o.Enqueue(userID, outbox.TargetInstance, payload); err != nil {
			failed = append(failed, webhookUrl)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if firstErr == nil {
		return nil
	}
	if p.syncAck {
		return fmt.Errorf("outbox: %w", firstErr)
	}
	p.loggerWrapper.GetLogger(userID).LogError("[%s] outbox write failed (%v): falling back to in-memory retries", userID, firstErr)
	for _, url := range failed {
		go p.sendWebhookWithRetry(url, payload, userID)
	}
	return nil
}

// permanentStatus: 4xx que não muda tentando de novo.
func permanentStatus(code int) bool {
	if code < 400 || code >= 500 {
		return false
	}
	switch code {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		return false
	}
	return true
}

// reserve tenta separar memória para a espera longa; devolve false acima do teto.
func (p *webhookProducer) reserve(n int64) bool {
	if p.budget <= 0 {
		return false
	}
	for {
		cur := p.inRetry.Load()
		if cur+n > p.budget {
			return false
		}
		if p.inRetry.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

// sendWebhookWithRetry devolve quantas tentativas fez e se entregou (para os testes).
func (p *webhookProducer) sendWebhookWithRetry(url string, body []byte, userID string) (attempts int, delivered bool) {
	first := p.now().UTC()
	schedule := p.schedule
	reserved := false
	var pendingID uint64
	defer func() {
		if reserved {
			p.inRetry.Add(-int64(len(body)))
		}
		untrackPending(pendingID)
	}()

	for attempt := 1; ; attempt++ {
		err, responseBody, statusCode := p.sendWebhook(url, body, userID, attempt, first)
		if err == nil {
			if attempt > 1 {
				deliveredAfterRetry.Add(1)
				p.loggerWrapper.GetLogger(userID).LogInfo("[%s] webhook sent successfully after %d attempts (%s) - url: %s, status: %d", userID, attempt, p.now().UTC().Sub(first).Round(time.Second), url, statusCode)
			} else {
				p.loggerWrapper.GetLogger(userID).LogInfo("[%s] webhook sent successfully - url: %s, status: %d, response: %s", userID, url, statusCode, string(responseBody))
			}
			return attempt, true
		}
		p.loggerWrapper.GetLogger(userID).LogWarn("[%s] webhook failed - url: %s, attempt: %d, error: %v", userID, url, attempt, err)

		if permanentStatus(statusCode) {
			discardedPermanent.Add(1)
			p.loggerWrapper.GetLogger(userID).LogError("[%s] webhook discarded: permanent response %d - url: %s", userID, statusCode, url)
			return attempt, false
		}

		if attempt == 1 {
			pendingID = trackPending(first)
			// Primeira falha: decide entre a espera longa e o esquema antigo, pelo teto de memória.
			if p.reserve(int64(len(body))) {
				reserved = true
			} else {
				schedule = p.legacy
				p.loggerWrapper.GetLogger(userID).LogWarn("[%s] webhook retry memory budget full (%d bytes pending): using short retry schedule", userID, p.inRetry.Load())
			}
		}
		if attempt > len(schedule) {
			discardedExhausted.Add(1)
			p.loggerWrapper.GetLogger(userID).LogError("[%s] webhook failed after maximum retries (%d attempts, %s) - url: %s", userID, attempt, p.now().UTC().Sub(first).Round(time.Second), url)
			return attempt, false
		}
		p.sleep(p.jitter(schedule[attempt-1]))
	}
}

func (p *webhookProducer) sendWebhook(url string, body []byte, userID string, attempt int, first time.Time) (error, []byte, int) {
	req, err := http.NewRequest("POST", url, bytes.NewBuffer(body))
	if err != nil {
		return err, nil, 0
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(headerAttempt, strconv.Itoa(attempt))
	req.Header.Set(headerFirstAttempt, first.Format(time.RFC3339))

	resp, err := p.client.Do(req)
	if err != nil {
		return err, nil, 0
	}
	defer resp.Body.Close()

	responseBody, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return fmt.Errorf("erro ao ler resposta: %v", err), nil, 0
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return errors.New("received non-2xx response: " + resp.Status), responseBody, resp.StatusCode
	}

	return nil, responseBody, resp.StatusCode
}

// CreateGlobalQueues não faz nada para webhook producer
func (p *webhookProducer) CreateGlobalQueues() error {
	return nil
}
