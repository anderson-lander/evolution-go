package server_handler

import (
	"runtime"
	"runtime/debug"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/evolution-foundation/evolution-go/pkg/events/outbox"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
)

// Lander patch (tarefa 03, etapa 3, 03/12/2026): /server/health para o monitoramento do CRM.
//
// O CRM consulta a cada minuto (com a chave global, como /instance/all) e avisa quando:
//   - o processo reiniciou (uptime voltou a zero: queda por memória, deploy, crash);
//   - a memória passou do limite de alerta;
//   - há entregas ao CRM esperando nova tentativa há muito tempo, ou descartadas.
// Nada aqui é dado de cliente: só números do próprio processo.

var startedAt = time.Now()

const mb = 1024 * 1024

type HealthMemory struct {
	HeapAllocMB float64 `json:"heapAllocMB"`
	HeapInuseMB float64 `json:"heapInuseMB"`
	SysMB       float64 `json:"sysMB"`
	LimitMB     float64 `json:"limitMB,omitempty"`
	NumGC       uint32  `json:"numGC"`
}

type HealthResponse struct {
	Status     string                         `json:"status"`
	StartedAt  string                         `json:"startedAt"`
	UptimeSec  int64                          `json:"uptimeSec"`
	Goroutines int                            `json:"goroutines"`
	Memory     HealthMemory                   `json:"memory"`
	Webhook    webhook_producer.DeliveryStats `json:"webhook"`
	Outbox     *outbox.Stats                  `json:"outbox,omitempty"`
}

// BuildHealth monta a resposta (separado do handler para os testes).
func BuildHealth(now time.Time) HealthResponse {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	limit := debug.SetMemoryLimit(-1) // só lê; math.MaxInt64 quando GOMEMLIMIT não está definido
	h := HealthResponse{
		Status:     "ok",
		StartedAt:  startedAt.UTC().Format(time.RFC3339),
		UptimeSec:  int64(now.Sub(startedAt).Seconds()),
		Goroutines: runtime.NumGoroutine(),
		Memory: HealthMemory{
			HeapAllocMB: round1(float64(m.HeapAlloc) / mb),
			HeapInuseMB: round1(float64(m.HeapInuse) / mb),
			SysMB:       round1(float64(m.Sys-m.HeapReleased) / mb),
			NumGC:       m.NumGC,
		},
		Webhook: webhook_producer.Stats(now),
	}
	if o := outbox.Current(); o != nil {
		s := o.Stats()
		h.Outbox = &s
	}
	if limit > 0 && limit < 1<<62 {
		h.Memory.LimitMB = round1(float64(limit) / mb)
	}
	return h
}

func round1(v float64) float64 {
	return float64(int64(v*10+0.5)) / 10
}

// Health implements ServerHandler.
func (s *serverHandler) Health(ctx *gin.Context) {
	ctx.JSON(200, BuildHealth(time.Now()))
}
