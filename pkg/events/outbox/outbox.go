// Package outbox é a FILA DE SAÍDA PERSISTENTE da Evolution para o webhook do CRM.
//
// Lander patch (tarefa 03, etapa 4, 03/12/2026). Até aqui a entrega ao CRM era em memória: com o
// CRM fora por mais tempo que as tentativas, ou com a Evolution caindo no meio delas, o evento se
// perdia (03/12: 5 mensagens num deploy de 10,5 min; 27 quedas por memória desde 25/09).
//
// Agora, com WEBHOOK_OUTBOX_ENABLED=true:
//   - GRAVA PRIMEIRO. O evento vai para a tabela lander_webhook_outbox antes de o tratador
//     devolver. Com WHATSAPP_SYNCHRONOUS_ACK=true o WhatsApp só recebe a confirmação depois disso;
//     se a gravação falhar, não confirma, e o WhatsApp entrega de novo.
//   - ENTREGA DEPOIS, EM ORDEM. Um despachante manda ao CRM o mais antigo pendente de cada
//     número (instância), um de cada vez: com o CRM fora, a fila do número espera inteira, e a
//     ordem das mensagens de cada conversa se mantém. Números diferentes não se seguram.
//   - TENTA POR 72 h, com espera crescente (5 s ... 15 min). Resposta 4xx definitiva (o CRM
//     recusou: 400, 401, 403, 404, 413) não melhora com o tempo e vai direto para "dead".
//   - ENTREGUE = APAGADO na hora. Só fica o que ainda não chegou e os descartes (dead), que
//     ficam 7 dias para reprocessar pela rota /server/outbox e depois são apagados.
//   - SEM DUPLICAR: a mesma mensagem (instância + evento + id + estado) entra uma vez enquanto
//     pendente. O CRM ainda tem a trava por id dele (sdr_msg_processada).
//   - A MÍDIA NUNCA VAI PARA O BANCO. A linha guarda o evento sem o base64 (media_refetch).
//     Na entrega imediata (o caso normal), o evento completo vem de um cache em memória pequeno
//     (OUTBOX_MEDIA_CACHE_MB, padrão 32); depois de queda ou reinício, o despachante BAIXA DE NOVO
//     do WhatsApp na hora de enviar (MediaFetcher). Se o WhatsApp não tiver mais o arquivo, ou o
//     número seguir desconectado por OUTBOX_MEDIA_WAIT_MIN (padrão 30), a mensagem vai sem ele
//     (mediaOmitted: true) para não segurar a conversa. O banco é compartilhado; a fila não pode
//     enchê-lo, e o WAL não pode carregar fotos e áudios.
//
// Nada do conteúdo vai para o log: só id da linha, instância, tipo e status.
package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	StatusPending = "pending"
	StatusDead    = "dead"

	TargetInstance = "instance"
	TargetGlobal   = "global"

	HeaderAttempt      = "X-Webhook-Attempt"
	HeaderFirstAttempt = "X-Webhook-First-Attempt-At"
)

// Item é uma linha da fila.
type Item struct {
	ID            int64      `gorm:"primaryKey;autoIncrement"`
	InstanceID    string     `gorm:"size:64;not null;index:idx_lander_outbox_head,priority:2"`
	Target        string     `gorm:"size:16;not null;index:idx_lander_outbox_head,priority:3"`
	EventType     string     `gorm:"size:40"`
	MessageID     string     `gorm:"size:128"`
	DedupeKey     *string    `gorm:"size:300;uniqueIndex:idx_lander_outbox_dedupe"`
	Payload       []byte     `gorm:"type:bytea"`
	PayloadBytes  int        `gorm:"not null;default:0"`
	MediaStripped bool       `gorm:"not null;default:false"` // foi (ou vai) sem o arquivo, de vez
	MediaRefetch  bool       `gorm:"not null;default:false"` // o arquivo é posto de volta na entrega
	Status        string     `gorm:"size:12;not null;default:pending;index:idx_lander_outbox_head,priority:1"`
	Attempts      int        `gorm:"not null;default:0"`
	CreatedAt     time.Time  `gorm:"not null;index"`
	NextAttemptAt time.Time  `gorm:"not null"`
	LockedUntil   *time.Time `gorm:""`
	LastStatus    int        `gorm:"not null;default:0"`
	LastError     string     `gorm:"size:300"`
	DeadAt        *time.Time `gorm:"index"`
}

func (Item) TableName() string { return "lander_webhook_outbox" }

// Config da fila. Zeros viram os padrões em New.
type Config struct {
	MediaCacheBytes int64         // eventos completos em memória para a entrega imediata (32 MB)
	MediaWait       time.Duration // quanto esperar o número voltar para baixar a mídia de novo (30 min)
	// MaxPendingBytes é o teto do que a fila guarda no banco (pendentes + descartados): acima
	// dele, evento novo entra sem a mídia; e os descartados nunca passam de metade dele (a
	// limpeza tira os mais antigos). O banco é compartilhado: a fila não pode enchê-lo.
	MaxPendingBytes int64
	MaxAge          time.Duration // pendente há mais que isto vira dead (72 h)
	DeadRetention   time.Duration // dead fica isto para reprocessar (7 dias)
	Lock            time.Duration // quanto uma linha fica reservada durante a entrega
	HTTPTimeout     time.Duration
	Batch           int
	Idle            time.Duration // espera do despachante sem nada a fazer
}

// Backoff são as esperas depois de cada falha; depois do fim, o último valor se repete.
var Backoff = []time.Duration{
	5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second,
	160 * time.Second, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute,
}

// Resolver devolve o endereço atual do webhook do alvo (a URL não fica gravada na fila:
// ela leva o segredo do CRM no caminho, e já mora na tabela das instâncias).
type Resolver func(instanceID, target string) (string, error)

// MediaFetcher baixa de novo a mídia do evento e devolve o evento com o base64 de volta.
// Erro com ErrMediaGone: o WhatsApp não tem mais o arquivo (vai sem ele); outro erro: tentar depois.
type MediaFetcher func(ctx context.Context, instanceID string, payload []byte) ([]byte, error)

// ErrMediaGone: a mídia não existe mais no WhatsApp (ou a mensagem não dá para baixar).
var ErrMediaGone = errors.New("media no longer available")

// Logger mínimo (o LoggerManager da Evolution, ou um falso nos testes).
type Logger func(level, instanceID, format string, args ...any)

type Outbox struct {
	db      *gorm.DB
	cfg     Config
	resolve Resolver
	log     Logger
	client  *http.Client
	now     func() time.Time
	jitter  func(time.Duration) time.Duration
	wake    chan struct{}

	fetch atomic.Pointer[MediaFetcher]

	mu          sync.Mutex
	storedBytes int64 // pendentes + descartados; estimativa, recalculada a cada purga
	cache       map[int64][]byte
	cacheOrder  []int64
	cacheBytes  int64
}

// SetMediaFetcher liga o "baixar de novo" (a Evolution passa o dela depois de subir os clientes).
func (o *Outbox) SetMediaFetcher(f MediaFetcher) {
	if f == nil {
		o.fetch.Store(nil)
		return
	}
	o.fetch.Store(&f)
}

func (o *Outbox) cachePut(id int64, full []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := int64(len(full))
	if n > o.cfg.MediaCacheBytes {
		return
	}
	for o.cacheBytes+n > o.cfg.MediaCacheBytes && len(o.cacheOrder) > 0 {
		old := o.cacheOrder[0]
		o.cacheOrder = o.cacheOrder[1:]
		if b, ok := o.cache[old]; ok {
			o.cacheBytes -= int64(len(b))
			delete(o.cache, old)
		}
	}
	o.cache[id] = full
	o.cacheOrder = append(o.cacheOrder, id)
	o.cacheBytes += n
}

func (o *Outbox) cacheGet(id int64) []byte {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.cache[id]
}

func (o *Outbox) cacheDrop(id int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if b, ok := o.cache[id]; ok {
		o.cacheBytes -= int64(len(b))
		delete(o.cache, id)
	}
}

func New(db *gorm.DB, cfg Config, resolve Resolver, log Logger) *Outbox {
	if cfg.MediaCacheBytes <= 0 {
		cfg.MediaCacheBytes = 32 << 20
	}
	if cfg.MediaWait <= 0 {
		cfg.MediaWait = 30 * time.Minute
	}
	if cfg.MaxPendingBytes <= 0 {
		cfg.MaxPendingBytes = 128 << 20
	}
	if cfg.MaxAge <= 0 {
		cfg.MaxAge = 72 * time.Hour
	}
	if cfg.DeadRetention <= 0 {
		cfg.DeadRetention = 7 * 24 * time.Hour
	}
	if cfg.Lock <= 0 {
		cfg.Lock = 3 * time.Minute
	}
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 90 * time.Second
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 50
	}
	if cfg.Idle <= 0 {
		cfg.Idle = 2 * time.Second
	}
	if log == nil {
		log = func(string, string, string, ...any) {}
	}
	return &Outbox{
		db: db, cfg: cfg, resolve: resolve, log: log,
		client: &http.Client{Timeout: cfg.HTTPTimeout},
		now:    time.Now,
		jitter: func(d time.Duration) time.Duration {
			return d + time.Duration(float64(d)*0.1*(rand.Float64()*2-1))
		},
		wake:  make(chan struct{}, 1),
		cache: map[int64][]byte{},
	}
}

// Migrate cria/atualiza a tabela (só ADD: o AutoMigrate do gorm não apaga coluna).
func (o *Outbox) Migrate() error { return o.db.AutoMigrate(&Item{}) }

// ---------------------------------------------------------------------------
// Gravar
// ---------------------------------------------------------------------------

type meta struct {
	Event string `json:"event"`
	State string `json:"state"`
	Data  struct {
		Info struct {
			ID string `json:"ID"`
		} `json:"Info"`
		MessageIDs []string `json:"MessageIDs"`
	} `json:"data"`
}

func readMeta(payload []byte) (event, messageID, state string) {
	var m meta
	_ = json.Unmarshal(payload, &m)
	id := m.Data.Info.ID
	if id == "" && len(m.Data.MessageIDs) > 0 {
		id = m.Data.MessageIDs[0]
	}
	return m.Event, id, m.State
}

// StripMedia tira todo campo "base64" de dentro de "data" (a mídia que a Evolution anexa).
func StripMedia(payload []byte) ([]byte, bool) {
	var root map[string]any
	if err := json.Unmarshal(payload, &root); err != nil {
		return payload, false
	}
	stripped := false
	var walk func(v any)
	walk = func(v any) {
		switch t := v.(type) {
		case map[string]any:
			for k, val := range t {
				if k == "base64" {
					if s, ok := val.(string); ok && s != "" {
						delete(t, k)
						stripped = true
						continue
					}
				}
				walk(val)
			}
		case []any:
			for _, val := range t {
				walk(val)
			}
		}
	}
	walk(root["data"])
	if !stripped {
		return payload, false
	}
	root["mediaOmitted"] = true
	out, err := json.Marshal(root)
	if err != nil {
		return payload, false
	}
	return out, true
}

// Enqueue grava o evento. Devolve erro só quando não gravou (o chamador decide: sem
// confirmação ao WhatsApp, ou o caminho em memória).
func (o *Outbox) Enqueue(instanceID, target string, payload []byte) (int64, error) {
	event, messageID, state := readMeta(payload)
	full := payload
	light, hasMedia := StripMedia(payload) // o arquivo nunca vai para o banco
	now := o.now().UTC()
	it := Item{
		InstanceID: instanceID, Target: target, EventType: event, MessageID: messageID,
		Payload: light, PayloadBytes: len(light), MediaRefetch: hasMedia,
		Status: StatusPending, CreatedAt: now, NextAttemptAt: now,
	}
	if messageID != "" {
		k := strings.Join([]string{instanceID, target, event, messageID, state}, "|")
		it.DedupeKey = &k
	}
	res := o.db.Clauses(clause.OnConflict{DoNothing: true}).Create(&it)
	if res.Error != nil {
		return 0, res.Error
	}
	if res.RowsAffected == 0 {
		return 0, nil // já pendente (reentrega do WhatsApp)
	}
	o.mu.Lock()
	o.storedBytes += int64(len(light))
	over := o.storedBytes > o.cfg.MaxPendingBytes
	o.mu.Unlock()
	if hasMedia {
		o.cachePut(it.ID, full)
	}
	if over {
		o.log("warn", instanceID, "[%s] outbox: stored events above OUTBOX_MAX_PENDING_MB", instanceID)
	}
	o.Wake()
	return it.ID, nil
}

// Wake acorda o despachante (sem bloquear).
func (o *Outbox) Wake() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

// ---------------------------------------------------------------------------
// Entregar
// ---------------------------------------------------------------------------

// claim reserva a CABEÇA de cada fila (instância + alvo) que já pode tentar.
func (o *Outbox) claim(now time.Time) ([]Item, error) {
	var items []Item
	err := o.db.Transaction(func(tx *gorm.DB) error {
		q := `SELECT o.* FROM lander_webhook_outbox o
		WHERE o.status = ? AND o.next_attempt_at <= ?
		  AND (o.locked_until IS NULL OR o.locked_until < ?)
		  AND NOT EXISTS (SELECT 1 FROM lander_webhook_outbox p
		                  WHERE p.status = ? AND p.instance_id = o.instance_id
		                    AND p.target = o.target AND p.id < o.id)
		ORDER BY o.id LIMIT ? FOR UPDATE SKIP LOCKED`
		if err := tx.Raw(q, StatusPending, now, now, StatusPending, o.cfg.Batch).Scan(&items).Error; err != nil {
			return err
		}
		if len(items) == 0 {
			return nil
		}
		ids := make([]int64, len(items))
		for i := range items {
			ids[i] = items[i].ID
		}
		until := now.Add(o.cfg.Lock)
		return tx.Model(&Item{}).Where("id IN ?", ids).Update("locked_until", until).Error
	})
	return items, err
}

func permanent(code int) bool {
	if code < 400 || code >= 500 {
		return false
	}
	switch code {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		return false
	}
	return true
}

// body devolve o que mandar: o evento com a mídia de volta, quando ela existia. Erro = ainda
// não dá para baixar a mídia (número desconectado): tentar depois, até MediaWait.
func (o *Outbox) body(ctx context.Context, it *Item) ([]byte, error) {
	if !it.MediaRefetch {
		return it.Payload, nil
	}
	if full := o.cacheGet(it.ID); full != nil {
		return full, nil
	}
	giveUp := func(why string) ([]byte, error) { return o.withoutMedia(it, why) }
	var full []byte
	err := errors.New("media fetcher not ready") // no boot, antes de os clientes subirem
	if fp := o.fetch.Load(); fp != nil {
		full, err = (*fp)(ctx, it.InstanceID, it.Payload)
	}
	if err == nil {
		return full, nil
	}
	if errors.Is(err, ErrMediaGone) {
		return giveUp(truncate(err.Error(), 120))
	}
	if o.now().UTC().Sub(it.CreatedAt) >= o.cfg.MediaWait {
		return giveUp("media still unavailable after wait: " + truncate(err.Error(), 100))
	}
	return nil, fmt.Errorf("media refetch: %w", err)
}

// withoutMedia: o evento vai sem o arquivo, de vez (marca no banco para não tentar de novo).
func (o *Outbox) withoutMedia(it *Item, why string) ([]byte, error) {
	it.MediaRefetch, it.MediaStripped = false, true
	if err := o.db.Model(&Item{}).Where("id = ?", it.ID).
		Updates(map[string]any{"media_refetch": false, "media_stripped": true}).Error; err != nil {
		o.log("error", it.InstanceID, "[%s] outbox: could not flag %d without media: %v", it.InstanceID, it.ID, err)
	}
	o.log("warn", it.InstanceID, "[%s] outbox: event %d goes without media: %s", it.InstanceID, it.ID, why)
	return it.Payload, nil
}

// safeBody é o body protegido contra pânico (Lander patch, 04/12/2026). O despachante roda numa
// goroutine sem recover: um pânico ao baixar a mídia de novo (arquivo corrompido, defeito da
// biblioteca) derrubaria a Evolution inteira, e no reinício a mesma linha seria tentada de novo,
// derrubando-a em laço, com todos os números. Assim, o evento vai sem o arquivo e a fila segue.
func (o *Outbox) safeBody(ctx context.Context, it *Item) (b []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			b, err = o.withoutMedia(it, truncate(fmt.Sprintf("media refetch panicked: %v", r), 120))
		}
	}()
	return o.body(ctx, it)
}

// runOnceSafe: um pânico em qualquer outro ponto da rodada vira erro de rodada (o laço segue; a
// linha reservada é solta quando a trava vence), nunca a queda do processo.
func (o *Outbox) runOnceSafe(ctx context.Context) (n int, err error) {
	defer func() {
		if r := recover(); r != nil {
			n, err = 0, fmt.Errorf("dispatch round panicked: %v", r)
		}
	}()
	return o.RunOnce(ctx)
}

func (o *Outbox) post(url string, it Item, body []byte) (int, error) {
	req, err := http.NewRequest("POST", url, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderAttempt, strconv.Itoa(it.Attempts+1))
	req.Header.Set(HeaderFirstAttempt, it.CreatedAt.UTC().Format(time.RFC3339))
	resp, err := o.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("non-2xx response: %s", resp.Status)
	}
	return resp.StatusCode, nil
}

func backoff(failures int) time.Duration {
	if failures < 1 {
		failures = 1
	}
	if failures > len(Backoff) {
		return Backoff[len(Backoff)-1]
	}
	return Backoff[failures-1]
}

// RunOnce entrega uma rodada. Devolve quantos foram entregues (0 = nada a fazer agora).
func (o *Outbox) RunOnce(ctx context.Context) (delivered int, err error) {
	now := o.now().UTC()
	items, err := o.claim(now)
	if err != nil || len(items) == 0 {
		return 0, err
	}
	for _, it := range items {
		if ctx.Err() != nil {
			break
		}
		url, rerr := o.resolve(it.InstanceID, it.Target)
		if rerr != nil || url == "" || url == "disabled" {
			o.markDead(it, 0, fmt.Sprintf("no webhook for target: %v", rerr))
			continue
		}
		code := 0
		payload, perr := o.safeBody(ctx, &it)
		if perr == nil {
			code, perr = o.post(url, it, payload)
		}
		if perr == nil {
			o.cacheDrop(it.ID)
			if derr := o.db.Delete(&Item{}, it.ID).Error; derr != nil {
				o.log("error", it.InstanceID, "[%s] outbox: delivered %d but could not delete: %v", it.InstanceID, it.ID, derr)
			}
			o.mu.Lock()
			o.storedBytes -= int64(it.PayloadBytes)
			o.mu.Unlock()
			if it.Attempts > 0 {
				o.log("info", it.InstanceID, "[%s] outbox: event %d (%s) delivered after %d attempts, %s late", it.InstanceID, it.ID, it.EventType, it.Attempts+1, o.now().UTC().Sub(it.CreatedAt).Round(time.Second))
			}
			delivered++
			continue
		}
		if permanent(code) {
			o.markDead(it, code, perr.Error())
			continue
		}
		failures := it.Attempts + 1
		if o.now().UTC().Sub(it.CreatedAt) >= o.cfg.MaxAge {
			o.markDead(it, code, "max age reached: "+perr.Error())
			continue
		}
		next := o.now().UTC().Add(o.jitter(backoff(failures)))
		upd := map[string]any{"attempts": failures, "next_attempt_at": next, "locked_until": nil,
			"last_status": code, "last_error": truncate(perr.Error(), 300)}
		if uerr := o.db.Model(&Item{}).Where("id = ?", it.ID).Updates(upd).Error; uerr != nil {
			o.log("error", it.InstanceID, "[%s] outbox: could not reschedule %d: %v", it.InstanceID, it.ID, uerr)
		}
		o.log("warn", it.InstanceID, "[%s] outbox: event %d (%s) attempt %d failed (%d): next at %s", it.InstanceID, it.ID, it.EventType, failures, code, next.Format(time.RFC3339))
	}
	return delivered, nil
}

func (o *Outbox) markDead(it Item, code int, reason string) {
	now := o.now().UTC()
	upd := map[string]any{"status": StatusDead, "dead_at": now, "locked_until": nil, "attempts": it.Attempts + 1,
		"last_status": code, "last_error": truncate(reason, 300)}
	// O descartado guarda o texto para reprocessar, não o arquivo: é o que mais ocupa o banco.
	freed := int64(0)
	if !it.MediaStripped {
		if light, ok := StripMedia(it.Payload); ok {
			upd["payload"], upd["payload_bytes"], upd["media_stripped"] = light, len(light), true
			freed = int64(it.PayloadBytes - len(light))
		}
	}
	if err := o.db.Model(&Item{}).Where("id = ?", it.ID).Updates(upd).Error; err != nil {
		o.log("error", it.InstanceID, "[%s] outbox: could not mark %d dead: %v", it.InstanceID, it.ID, err)
		return
	}
	o.cacheDrop(it.ID)
	o.mu.Lock()
	o.storedBytes -= freed
	o.mu.Unlock()
	o.log("error", it.InstanceID, "[%s] outbox: event %d (%s) discarded (dead): %s", it.InstanceID, it.ID, it.EventType, truncate(reason, 120))
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// Run é o laço do despachante. Para quando ctx termina.
func (o *Outbox) Run(ctx context.Context) {
	lastPurge := time.Time{}
	for {
		for ctx.Err() == nil {
			n, err := o.runOnceSafe(ctx)
			if err != nil {
				o.log("error", "", "outbox: dispatch round failed: %v", err)
				break
			}
			if n == 0 {
				break
			}
		}
		if o.now().Sub(lastPurge) > time.Hour {
			lastPurge = o.now()
			if n, err := o.Purge(); err != nil {
				o.log("error", "", "outbox: purge failed: %v", err)
			} else if n > 0 {
				o.log("info", "", "outbox: purged %d dead events older than retention", n)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-o.wake:
		case <-time.After(o.cfg.Idle):
		}
	}
}

// ---------------------------------------------------------------------------
// Manutenção e números
// ---------------------------------------------------------------------------

// Purge apaga os dead que passaram da retenção e recalcula o tamanho pendente.
func (o *Outbox) Purge() (int64, error) {
	cut := o.now().UTC().Add(-o.cfg.DeadRetention)
	res := o.db.Where("status = ? AND dead_at < ?", StatusDead, cut).Delete(&Item{})
	if res.Error != nil {
		return 0, res.Error
	}
	removed := res.RowsAffected
	// Descartados acima de metade do teto: sai o mais antigo primeiro (já deram alerta).
	var deadBytes int64
	_ = o.db.Model(&Item{}).Where("status = ?", StatusDead).Select("COALESCE(SUM(payload_bytes),0)").Scan(&deadBytes).Error
	if over := deadBytes - o.cfg.MaxPendingBytes/2; over > 0 {
		trim := o.db.Exec(`DELETE FROM lander_webhook_outbox WHERE id IN (
			SELECT id FROM (SELECT id, payload_bytes,
					SUM(payload_bytes) OVER (ORDER BY dead_at, id) AS acc
				FROM lander_webhook_outbox WHERE status = ?) d
			WHERE acc - payload_bytes < ?)`, StatusDead, over)
		if trim.Error != nil {
			return removed, trim.Error
		}
		removed += trim.RowsAffected
		o.log("warn", "", "outbox: dead events above half the storage cap: removed %d oldest", trim.RowsAffected)
	}
	var total int64
	_ = o.db.Model(&Item{}).Select("COALESCE(SUM(payload_bytes),0)").Scan(&total).Error
	o.mu.Lock()
	o.storedBytes = total
	o.mu.Unlock()
	return removed, nil
}

// Requeue devolve dead para a fila (todos, ou só os ids dados). Devolve quantos.
func (o *Outbox) Requeue(ids []int64) (int64, error) {
	q := o.db.Model(&Item{}).Where("status = ?", StatusDead)
	if len(ids) > 0 {
		q = q.Where("id IN ?", ids)
	}
	now := o.now().UTC()
	res := q.Updates(map[string]any{"status": StatusPending, "dead_at": nil, "next_attempt_at": now,
		"locked_until": nil, "created_at": now})
	if res.Error == nil && res.RowsAffected > 0 {
		o.Wake()
	}
	return res.RowsAffected, res.Error
}

// Stats para /server/health e /server/outbox.
type Stats struct {
	Enabled          bool   `json:"enabled"`
	Pending          int64  `json:"pending"`
	PendingBytes     int64  `json:"pendingBytes"`
	OldestPendingSec int64  `json:"oldestPendingSec"`
	Dead             int64  `json:"dead"`
	DeadBytes        int64  `json:"deadBytes"`
	Error            string `json:"error,omitempty"`
}

func (o *Outbox) Stats() Stats {
	s := Stats{Enabled: true}
	var row struct {
		Pending int64
		Bytes   int64
		Oldest  *time.Time
		Dead    int64
		DBytes  int64
	}
	err := o.db.Raw(`SELECT
		COUNT(*) FILTER (WHERE status = ?) AS pending,
		COALESCE(SUM(payload_bytes) FILTER (WHERE status = ?), 0) AS bytes,
		MIN(created_at) FILTER (WHERE status = ?) AS oldest,
		COUNT(*) FILTER (WHERE status = ?) AS dead,
		COALESCE(SUM(payload_bytes) FILTER (WHERE status = ?), 0) AS d_bytes
		FROM lander_webhook_outbox`, StatusPending, StatusPending, StatusPending, StatusDead, StatusDead).Scan(&row).Error
	if err != nil {
		s.Error = truncate(err.Error(), 200)
		return s
	}
	s.Pending, s.PendingBytes, s.Dead, s.DeadBytes = row.Pending, row.Bytes, row.Dead, row.DBytes
	if row.Oldest != nil {
		s.OldestPendingSec = int64(o.now().UTC().Sub(row.Oldest.UTC()).Seconds())
	}
	return s
}

// ErrDisabled é devolvido quando a fila não está ligada.
var ErrDisabled = errors.New("outbox disabled")

// A fila em uso no processo (para /server/health e /server/outbox). nil = desligada.
var current atomic.Pointer[Outbox]

func SetCurrent(o *Outbox) { current.Store(o) }
func Current() *Outbox     { return current.Load() }
