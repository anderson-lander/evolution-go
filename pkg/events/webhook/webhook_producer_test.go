package webhook_producer

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
)

func novoProdutor(t *testing.T) *webhookProducer {
	t.Helper()
	dir, err := os.MkdirTemp("", "webhook-test-")
	if err != nil {
		t.Fatal(err)
	}
	// Sem t.TempDir: no Windows o arquivo de log fica aberto e a limpeza falharia o teste.
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	lm := logger_wrapper.NewLoggerManager(&config.Config{LogDirectory: dir, LogMaxSize: 1, LogMaxBackups: 1, LogMaxAge: 1})
	p := newWebhookProducer("", lm)
	p.client = &http.Client{Timeout: 2 * time.Second}
	p.jitter = func(d time.Duration) time.Duration { return d }
	return p
}

// servidor responde com os códigos da lista, na ordem; depois, 200.
type servidor struct {
	*httptest.Server
	mu        sync.Mutex
	codigos   []int
	tentativa []string
	primeira  []string
}

func novoServidor(codigos ...int) *servidor {
	s := &servidor{codigos: codigos}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.tentativa = append(s.tentativa, r.Header.Get(headerAttempt))
		s.primeira = append(s.primeira, r.Header.Get(headerFirstAttempt))
		code := 200
		if len(s.codigos) > 0 {
			code, s.codigos = s.codigos[0], s.codigos[1:]
		}
		w.WriteHeader(code)
	}))
	return s
}

func TestEsquemaNovoCobreUmaHora(t *testing.T) {
	var total time.Duration
	for _, d := range RetrySchedule {
		total += d
	}
	if len(RetrySchedule)+1 != 12 {
		t.Fatalf("tentativas = %d, want 12", len(RetrySchedule)+1)
	}
	if total < 55*time.Minute || total > 65*time.Minute {
		t.Fatalf("janela total = %s, want ~1h", total)
	}
	// Cobre a queda de 10,5 min de 03/12 com folga (o antigo cobria ~2 min).
	var ate10 time.Duration
	for _, d := range RetrySchedule[:7] {
		ate10 += d
	}
	if ate10 < 10*time.Minute {
		t.Fatalf("as 8 primeiras tentativas cobrem só %s", ate10)
	}
}

func TestCRMForaPorUmTempoEntregaQuandoVolta(t *testing.T) {
	s := novoServidor(502, 502, 503, 502, 502, 502, 502) // 7 falhas: o antigo (5) teria descartado
	defer s.Close()
	p := novoProdutor(t)
	var dormiu []time.Duration
	p.sleep = func(d time.Duration) { dormiu = append(dormiu, d) }
	agora := time.Date(2026, 12, 3, 11, 42, 51, 0, time.UTC)
	p.now = func() time.Time { return agora }

	n, ok := p.sendWebhookWithRetry(s.URL, []byte(`{"event":"Message"}`), "inst")
	if !ok || n != 8 {
		t.Fatalf("entregou=%v tentativas=%d, want true 8", ok, n)
	}
	if want := RetrySchedule[:7]; len(dormiu) != 7 || dormiu[6] != want[6] {
		t.Fatalf("esperas = %v, want %v", dormiu, want)
	}
	for i, v := range s.tentativa {
		if v != strconv.Itoa(i+1) {
			t.Fatalf("X-Webhook-Attempt[%d] = %q", i, v)
		}
		if s.primeira[i] != "2026-12-03T11:42:51Z" {
			t.Fatalf("X-Webhook-First-Attempt-At[%d] = %q", i, s.primeira[i])
		}
	}
	if p.inRetry.Load() != 0 {
		t.Fatalf("memória reservada não foi devolvida: %d", p.inRetry.Load())
	}
}

func TestDesisteDepoisDeDozeTentativas(t *testing.T) {
	codigos := make([]int, 20)
	for i := range codigos {
		codigos[i] = 503
	}
	s := novoServidor(codigos...)
	defer s.Close()
	p := novoProdutor(t)
	p.sleep = func(time.Duration) {}
	n, ok := p.sendWebhookWithRetry(s.URL, []byte(`{}`), "inst")
	if ok || n != 12 {
		t.Fatalf("entregou=%v tentativas=%d, want false 12", ok, n)
	}
}

func TestRespostaDefinitivaNaoInsiste(t *testing.T) {
	for _, code := range []int{400, 401, 403, 404, 413} {
		s := novoServidor(code, code, code)
		p := novoProdutor(t)
		p.sleep = func(time.Duration) { t.Fatalf("não devia esperar depois de %d", code) }
		n, ok := p.sendWebhookWithRetry(s.URL, []byte(`{}`), "inst")
		s.Close()
		if ok || n != 1 {
			t.Fatalf("%d: entregou=%v tentativas=%d, want false 1", code, ok, n)
		}
	}
	// 429 e 408 são passageiras: tenta de novo.
	for _, code := range []int{408, 429} {
		s := novoServidor(code)
		p := novoProdutor(t)
		p.sleep = func(time.Duration) {}
		n, ok := p.sendWebhookWithRetry(s.URL, []byte(`{}`), "inst")
		s.Close()
		if !ok || n != 2 {
			t.Fatalf("%d: entregou=%v tentativas=%d, want true 2", code, ok, n)
		}
	}
}

func TestCRMSemRespostaNaoTravaParaSempre(t *testing.T) {
	var chamadas atomic.Int32
	trava := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if chamadas.Add(1) == 1 {
			<-trava // a primeira fica pendurada
		}
		w.WriteHeader(200)
	}))
	defer func() { close(trava); s.Close() }()
	p := novoProdutor(t)
	p.client = &http.Client{Timeout: 200 * time.Millisecond}
	p.sleep = func(time.Duration) {}
	n, ok := p.sendWebhookWithRetry(s.URL, []byte(`{}`), "inst")
	if !ok || n != 2 {
		t.Fatalf("entregou=%v tentativas=%d, want true 2", ok, n)
	}
}

func TestTetoDeMemoriaVoltaAoEsquemaCurto(t *testing.T) {
	s := novoServidor(503, 503, 503, 503, 503, 503, 503, 503)
	defer s.Close()
	p := novoProdutor(t)
	p.budget = 1000
	p.inRetry.Store(900) // outras entregas já ocupam quase todo o teto
	var dormiu []time.Duration
	p.sleep = func(d time.Duration) { dormiu = append(dormiu, d) }
	n, ok := p.sendWebhookWithRetry(s.URL, make([]byte, 200), "inst")
	if ok || n != 5 {
		t.Fatalf("entregou=%v tentativas=%d, want false 5 (esquema antigo)", ok, n)
	}
	for _, d := range dormiu {
		if d != 30*time.Second {
			t.Fatalf("esperas = %v, want 4 × 30s", dormiu)
		}
	}
	if p.inRetry.Load() != 900 {
		t.Fatalf("não reservou, não devia devolver: %d", p.inRetry.Load())
	}
}

func TestEntregaDeCaraNaoReservaMemoria(t *testing.T) {
	s := novoServidor()
	defer s.Close()
	p := novoProdutor(t)
	p.sleep = func(time.Duration) { t.Fatal("não devia esperar") }
	if n, ok := p.sendWebhookWithRetry(s.URL, []byte(`{}`), "inst"); !ok || n != 1 {
		t.Fatalf("entregou=%v tentativas=%d", ok, n)
	}
	if s.tentativa[0] != "1" {
		t.Fatalf("X-Webhook-Attempt = %q", s.tentativa[0])
	}
}

func TestJitterFicaEmDezPorCento(t *testing.T) {
	for i := 0; i < 1000; i++ {
		d := withJitter(10 * time.Minute)
		if d < 9*time.Minute || d > 11*time.Minute {
			t.Fatalf("jitter fora: %s", d)
		}
	}
}

func TestEnvInt(t *testing.T) {
	t.Setenv("X_TESTE_ENV", "")
	if envInt("X_TESTE_ENV", 7) != 7 {
		t.Fatal("vazio")
	}
	t.Setenv("X_TESTE_ENV", "-3")
	if envInt("X_TESTE_ENV", 7) != 7 {
		t.Fatal("negativo")
	}
	t.Setenv("X_TESTE_ENV", "12")
	if envInt("X_TESTE_ENV", 7) != 12 {
		t.Fatal("válido")
	}
}

func TestStatsContaEsperaEntregaEDescarte(t *testing.T) {
	antes := Stats(time.Now())
	s := novoServidor(503, 503)
	defer s.Close()
	p := novoProdutor(t)
	agora := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	p.now = func() time.Time { return agora }
	visto := make(chan DeliveryStats, 4)
	p.sleep = func(time.Duration) { visto <- Stats(agora.Add(90 * time.Second)) }
	if _, ok := p.sendWebhookWithRetry(s.URL, []byte(`{}`), "inst"); !ok {
		t.Fatal("devia entregar")
	}
	durante := <-visto
	if durante.Pending < 1 || durante.OldestPendingSec < 90 {
		t.Fatalf("durante a espera: %+v", durante)
	}
	depois := Stats(time.Now())
	if depois.Pending != antes.Pending {
		t.Fatalf("a espera não foi baixada: antes %d depois %d", antes.Pending, depois.Pending)
	}
	if depois.DeliveredAfterRetry != antes.DeliveredAfterRetry+1 {
		t.Fatalf("entregues após nova tentativa: %d -> %d", antes.DeliveredAfterRetry, depois.DeliveredAfterRetry)
	}

	s2 := novoServidor(413)
	defer s2.Close()
	p.sendWebhookWithRetry(s2.URL, []byte(`{}`), "inst")
	if Stats(time.Now()).DiscardedPermanent != antes.DiscardedPermanent+1 {
		t.Fatal("descarte definitivo não contou")
	}
}
