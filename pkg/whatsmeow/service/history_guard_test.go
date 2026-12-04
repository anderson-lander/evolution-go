package whatsmeow_service

import (
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
)

func TestHistorySyncReachesSubscriber(t *testing.T) {
	cases := []struct {
		name   string
		cfg    *config.Config
		events string
		want   bool
	}{
		{"CRM da Lander (MESSAGE,SEND_MESSAGE,READ_RECEIPT,CONNECTION)", &config.Config{}, "MESSAGE,SEND_MESSAGE,READ_RECEIPT,CONNECTION", false},
		{"assina HISTORY_SYNC", &config.Config{}, "MESSAGE,HISTORY_SYNC", true},
		{"assina ALL", &config.Config{}, "ALL", true},
		{"events vazio", &config.Config{}, "", false},
		{"fila global AMQP recebe tudo", &config.Config{AmqpGlobalEnabled: true}, "MESSAGE", true},
		{"fila global NATS recebe tudo", &config.Config{NatsGlobalEnabled: true}, "MESSAGE", true},
		{"sem config: mesmas regras", nil, "MESSAGE", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := HistorySyncReachesSubscriber(c.cfg, &instance_model.Instance{Events: c.events})
			if got != c.want {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
	// Sem instância (não acontece no handler) fica do lado seguro: monta como antes.
	if !HistorySyncReachesSubscriber(&config.Config{}, nil) {
		t.Fatal("instância nil deve manter o comportamento antigo")
	}
}

func TestParseRequireFullSync(t *testing.T) {
	for raw, want := range map[string]bool{"": true, "true": true, "TRUE": true, "lixo": true,
		"false": false, " False ": false, "0": false, "no": false, "não": false} {
		if got := config.ParseRequireFullSync(raw); got != want {
			t.Fatalf("ParseRequireFullSync(%q) = %v, want %v", raw, got, want)
		}
	}
}

// historicoFicticio monta um bloco de histórico com dados inventados (nenhum número real).
func historicoFicticio(conversas, msgs int) *events.HistorySync {
	texto := strings.Repeat("mensagem ficticia de teste ", 6)
	h := &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum()}
	for c := 0; c < conversas; c++ {
		jid := fmt.Sprintf("5500000%06d@s.whatsapp.net", c)
		conv := &waHistorySync.Conversation{ID: proto.String(jid)}
		for m := 0; m < msgs; m++ {
			conv.Messages = append(conv.Messages, &waHistorySync.HistorySyncMsg{
				MsgOrderID: proto.Uint64(uint64(m)),
				Message: &waWeb.WebMessageInfo{
					Key:              &waCommon.MessageKey{RemoteJID: proto.String(jid), FromMe: proto.Bool(m%2 == 0), ID: proto.String(fmt.Sprintf("FICT%08d%04d", c, m))},
					Message:          &waE2E.Message{Conversation: proto.String(texto)},
					MessageTimestamp: proto.Uint64(uint64(1700000000 + m)),
				},
			})
		}
		h.Conversations = append(h.Conversations, conv)
	}
	return &events.HistorySync{Data: h}
}

// caminhoAntigo repete o que o handler e o CallWebhook faziam com todo bloco de histórico,
// mesmo sem assinante: json.Marshal do evento inteiro e json.Unmarshal de volta num map.
func caminhoAntigo(evt *events.HistorySync) int {
	postMap := map[string]interface{}{"data": evt, "event": "HistorySync", "instanceToken": "x", "instanceId": "x", "instanceName": "x"}
	values, err := json.Marshal(postMap)
	if err != nil {
		panic(err)
	}
	var data map[string]interface{}
	if err := json.Unmarshal(values, &data); err != nil {
		panic(err)
	}
	return len(values)
}

// TestMedicaoMemoriaHistorico mede, com dados fictícios, quanto o caminho antigo aloca por bloco
// e o pico de heap com vários blocos ao mesmo tempo (o pareamento manda vários em sequência rápida,
// e cada CallWebhook roda numa goroutine). O caminho novo, sem assinante, não aloca nada disso.
func TestMedicaoMemoriaHistorico(t *testing.T) {
	if testing.Short() {
		t.Skip("medição")
	}
	evt := historicoFicticio(400, 60) // 24 mil mensagens fictícias
	protoBytes := proto.Size(evt.Data)

	runtime.GC()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	jsonBytes := caminhoAntigo(evt)
	runtime.ReadMemStats(&b)
	alocado := b.TotalAlloc - a.TotalAlloc
	t.Logf("bloco: %.1f MB em protobuf, %.1f MB em JSON; caminho antigo alocou %.1f MB (%.1fx o bloco)",
		float64(protoBytes)/1e6, float64(jsonBytes)/1e6, float64(alocado)/1e6, float64(alocado)/float64(protoBytes))

	// Pico com 6 blocos em paralelo (goroutines do CallWebhook).
	pico := func(antigo bool) uint64 {
		runtime.GC()
		var base runtime.MemStats
		runtime.ReadMemStats(&base)
		var max uint64
		done := make(chan struct{})
		go func() {
			var m runtime.MemStats
			for {
				select {
				case <-done:
					return
				default:
				}
				runtime.ReadMemStats(&m)
				if m.HeapAlloc > max {
					max = m.HeapAlloc
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
		var wg sync.WaitGroup
		for i := 0; i < 6; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if antigo {
					caminhoAntigo(evt)
				} else if HistorySyncReachesSubscriber(&config.Config{}, &instance_model.Instance{Events: "MESSAGE,SEND_MESSAGE,READ_RECEIPT,CONNECTION"}) {
					caminhoAntigo(evt)
				}
			}()
		}
		wg.Wait()
		close(done)
		if max < base.HeapAlloc {
			return 0
		}
		return max - base.HeapAlloc
	}
	antigo, novo := pico(true), pico(false)
	t.Logf("pico de heap acima da base com 6 blocos em paralelo: antigo %.1f MB, novo %.1f MB", float64(antigo)/1e6, float64(novo)/1e6)
	if novo >= antigo {
		t.Fatalf("o caminho novo deveria ficar abaixo do antigo (antigo %d, novo %d)", antigo, novo)
	}
}

func BenchmarkHistoricoCaminhoAntigo(b *testing.B) {
	evt := historicoFicticio(400, 60)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		caminhoAntigo(evt)
	}
}

// TestMedicaoSequencialGOMEMLIMIT: 10 blocos em sequência pelo caminho antigo; registra o pico de
// memória pedida ao sistema (HeapSys). Rodar com e sem GOMEMLIMIT para comparar.
func TestMedicaoSequencialGOMEMLIMIT(t *testing.T) {
	if testing.Short() {
		t.Skip("medição")
	}
	evt := historicoFicticio(200, 60)
	var maxSys, maxHeap uint64
	var m runtime.MemStats
	for i := 0; i < 10; i++ {
		caminhoAntigo(evt)
		runtime.ReadMemStats(&m)
		if m.HeapSys-m.HeapReleased > maxSys {
			maxSys = m.HeapSys - m.HeapReleased
		}
		if m.HeapAlloc > maxHeap {
			maxHeap = m.HeapAlloc
		}
	}
	t.Logf("10 blocos em sequência: pico HeapAlloc %.1f MB, memória retida do SO %.1f MB, ciclos de GC %d",
		float64(maxHeap)/1e6, float64(maxSys)/1e6, m.NumGC)
}
