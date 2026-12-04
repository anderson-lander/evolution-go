package webhook_producer

import (
	"sync"
	"sync/atomic"
	"time"
)

// Lander patch (tarefa 03, etapa 3): números das entregas ao CRM para o monitoramento
// (/server/health). Só contagens e horas; nada do conteúdo dos eventos.

var (
	statsMu      sync.Mutex
	pendingSince = map[uint64]time.Time{} // entregas que falharam e ainda vão tentar de novo
	nextPending  atomic.Uint64

	deliveredAfterRetry atomic.Int64
	discardedPermanent  atomic.Int64
	discardedExhausted  atomic.Int64
)

func trackPending(first time.Time) uint64 {
	id := nextPending.Add(1)
	statsMu.Lock()
	pendingSince[id] = first
	statsMu.Unlock()
	return id
}

func untrackPending(id uint64) {
	if id == 0 {
		return
	}
	statsMu.Lock()
	delete(pendingSince, id)
	statsMu.Unlock()
}

// DeliveryStats é o retrato das entregas desde que o processo subiu.
type DeliveryStats struct {
	Pending             int    `json:"pending"`
	OldestPendingSec    int64  `json:"oldestPendingSec"`
	OldestPendingSince  string `json:"oldestPendingSince,omitempty"`
	DeliveredAfterRetry int64  `json:"deliveredAfterRetry"`
	DiscardedPermanent  int64  `json:"discardedPermanent"`
	DiscardedExhausted  int64  `json:"discardedExhausted"`
}

// Stats devolve as contagens agora.
func Stats(now time.Time) DeliveryStats {
	statsMu.Lock()
	s := DeliveryStats{Pending: len(pendingSince)}
	var oldest time.Time
	for _, t := range pendingSince {
		if oldest.IsZero() || t.Before(oldest) {
			oldest = t
		}
	}
	statsMu.Unlock()
	if !oldest.IsZero() {
		s.OldestPendingSec = int64(now.Sub(oldest).Seconds())
		s.OldestPendingSince = oldest.UTC().Format(time.RFC3339)
	}
	s.DeliveredAfterRetry = deliveredAfterRetry.Load()
	s.DiscardedPermanent = discardedPermanent.Load()
	s.DiscardedExhausted = discardedExhausted.Load()
	return s
}
