package outbox

// Testes da fila persistente contra um PostgreSQL LOCAL de teste (EVO_TEST_PG_DSN).
// Sem a variável, os testes que precisam do banco são pulados. Todos os dados são fictícios:
// instâncias "inst-01"..., ids "FICT...", números 55000000xxxx.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func pg(t testing.TB) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("EVO_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("EVO_TEST_PG_DSN não definido (Postgres local de teste)")
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("DROP TABLE IF EXISTS lander_webhook_outbox").Error; err != nil {
		t.Fatal(err)
	}
	return db
}

// relogio é um relógio de teste que só anda quando mandam.
type relogio struct {
	mu sync.Mutex
	t  time.Time
}

func (r *relogio) now() time.Time { r.mu.Lock(); defer r.mu.Unlock(); return r.t }
func (r *relogio) anda(d time.Duration) {
	r.mu.Lock()
	r.t = r.t.Add(d)
	r.mu.Unlock()
}

// crm é um CRM falso: liga/desliga, anota o que recebeu (id da mensagem + cabeçalhos).
type crm struct {
	*httptest.Server
	fora      atomic.Bool
	codigo    atomic.Int32 // resposta quando fora (padrão 502)
	mu        sync.Mutex
	recebidos []recebido
}

type recebido struct {
	instancia, id, tentativa, primeira string
	semMidia, comArquivo               bool
}

func novoCRM() *crm {
	c := &crm{}
	c.codigo.Store(502)
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.fora.Load() {
			w.WriteHeader(int(c.codigo.Load()))
			return
		}
		var corpo struct {
			Instance     string `json:"instanceId"`
			MediaOmitted bool   `json:"mediaOmitted"`
			Data         struct {
				Info    struct{ ID string }
				Message struct {
					Base64 string `json:"base64"`
				}
			} `json:"data"`
		}
		_ = json.NewDecoder(r.Body).Decode(&corpo)
		c.mu.Lock()
		c.recebidos = append(c.recebidos, recebido{corpo.Instance, corpo.Data.Info.ID,
			r.Header.Get(HeaderAttempt), r.Header.Get(HeaderFirstAttempt), corpo.MediaOmitted,
			corpo.Data.Message.Base64 != ""})
		c.mu.Unlock()
		w.WriteHeader(200)
	}))
	return c
}

func (c *crm) ultimo() recebido {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.recebidos) == 0 {
		return recebido{}
	}
	return c.recebidos[len(c.recebidos)-1]
}

func (c *crm) ids(instancia string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, r := range c.recebidos {
		if instancia == "" || r.instancia == instancia {
			out = append(out, r.id)
		}
	}
	return out
}

func evento(instancia, id string, extra map[string]any) []byte {
	msg := map[string]any{"conversation": "mensagem ficticia " + id}
	for k, v := range extra {
		msg[k] = v
	}
	b, _ := json.Marshal(map[string]any{
		"event": "Message", "instanceId": instancia, "instanceName": instancia,
		"data": map[string]any{
			"Info":    map[string]any{"ID": id, "Chat": "550000000001@s.whatsapp.net", "Timestamp": "2026-12-03T11:42:51Z"},
			"Message": msg,
		},
	})
	return b
}

func nova(t testing.TB, db *gorm.DB, c *crm, r *relogio, cfg Config) *Outbox {
	t.Helper()
	o := New(db, cfg, func(inst, target string) (string, error) { return c.URL + "/webhook/" + inst, nil }, nil)
	o.now = r.now
	o.jitter = func(d time.Duration) time.Duration { return d }
	if err := o.Migrate(); err != nil {
		t.Fatal(err)
	}
	return o
}

// esvazia roda rodadas até não sobrar nada pronto agora.
func esvazia(t testing.TB, o *Outbox) int {
	t.Helper()
	total := 0
	for i := 0; i < 1000; i++ {
		n, err := o.RunOnce(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return total
		}
		total += n
	}
	t.Fatal("não esvaziou")
	return total
}

// passa o tempo em passos, tentando a cada passo (como o laço faz).
func passa(t testing.TB, o *Outbox, r *relogio, total, passo time.Duration) {
	t.Helper()
	for d := time.Duration(0); d < total; d += passo {
		r.anda(passo)
		esvazia(t, o)
	}
}

func contar(t testing.TB, db *gorm.DB, status string) int64 {
	var n int64
	db.Model(&Item{}).Where("status = ?", status).Count(&n)
	return n
}

var t0 = time.Date(2026, 12, 3, 11, 35, 33, 0, time.UTC)

// 0. Caminho normal: grava, entrega, apaga.
func TestEntregaNormalApagaNaHora(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	if _, err := o.Enqueue("inst-01", TargetInstance, evento("inst-01", "FICT1", nil)); err != nil {
		t.Fatal(err)
	}
	if n := esvazia(t, o); n != 1 {
		t.Fatalf("entregou %d", n)
	}
	if got := c.ids(""); fmt.Sprint(got) != "[FICT1]" {
		t.Fatalf("CRM recebeu %v", got)
	}
	if c.recebidos[0].tentativa != "1" {
		t.Fatalf("tentativa %q", c.recebidos[0].tentativa)
	}
	var total int64
	db.Model(&Item{}).Count(&total)
	if total != 0 {
		t.Fatalf("sobraram %d linhas", total)
	}
}

// 1 e 2. CRM fora por 10 min e por 1 h: nada se perde, a ordem se mantém.
func TestCRMForaDezMinutosEUmaHora(t *testing.T) {
	for _, fora := range []time.Duration{10 * time.Minute, time.Hour} {
		t.Run(fora.String(), func(t *testing.T) {
			db, c, r := pg(t), novoCRM(), &relogio{t: t0}
			defer c.Close()
			o := nova(t, db, c, r, Config{})
			c.fora.Store(true)
			for i := 1; i <= 5; i++ {
				if _, err := o.Enqueue("inst-01", TargetInstance, evento("inst-01", fmt.Sprintf("FICT%d", i), nil)); err != nil {
					t.Fatal(err)
				}
				esvazia(t, o)
				r.anda(10 * time.Second)
			}
			passa(t, o, r, fora, 30*time.Second)
			if contar(t, db, StatusPending) != 5 {
				t.Fatalf("com o CRM fora devia ter 5 pendentes, tem %d", contar(t, db, StatusPending))
			}
			c.fora.Store(false)
			passa(t, o, r, 16*time.Minute, 30*time.Second) // a maior espera é 15 min
			if got := fmt.Sprint(c.ids("inst-01")); got != "[FICT1 FICT2 FICT3 FICT4 FICT5]" {
				t.Fatalf("ordem/entrega: %s", got)
			}
			if c.recebidos[0].tentativa == "1" {
				t.Fatal("a primeira entregue devia vir com tentativa > 1")
			}
			if c.recebidos[0].primeira != t0.Format(time.RFC3339) {
				t.Fatalf("primeira tentativa = %s", c.recebidos[0].primeira)
			}
			if contar(t, db, StatusDead) != 0 {
				t.Fatal("nada devia ir para dead")
			}
		})
	}
}

// 3. A Evolution reinicia no meio da entrega: o que ficou reservado volta depois do prazo.
func TestEvolutionReiniciaNoMeioDaEntrega(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	for i := 1; i <= 3; i++ {
		_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", fmt.Sprintf("FICT%d", i), nil))
	}
	// o processo reservou a cabeça e morreu antes de entregar
	if items, err := o.claim(r.now()); err != nil || len(items) != 1 {
		t.Fatalf("claim %v %v", items, err)
	}
	// processo novo, mesma tabela
	o2 := nova(t, db, c, r, Config{})
	if n := esvazia(t, o2); n != 0 {
		t.Fatalf("a linha reservada não podia sair antes do prazo (saíram %d)", n)
	}
	r.anda(3*time.Minute + time.Second)
	if n := esvazia(t, o2); n != 3 {
		t.Fatalf("depois do prazo devia entregar as 3, entregou %d", n)
	}
	if got := fmt.Sprint(c.ids("")); got != "[FICT1 FICT2 FICT3]" {
		t.Fatalf("ordem %s", got)
	}
}

// 4. Postgres indisponível: Enqueue devolve erro (o tratador não confirma ao WhatsApp).
func TestPostgresForaEnqueueDevolveErro(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	sqlDB, _ := db.DB()
	_ = sqlDB.Close()
	if _, err := o.Enqueue("inst-01", TargetInstance, evento("inst-01", "FICT1", nil)); err == nil {
		t.Fatal("com o banco fora o Enqueue tinha de devolver erro")
	}
	if _, err := o.RunOnce(context.Background()); err == nil {
		t.Fatal("RunOnce com banco fora devia devolver erro (e o laço segue)")
	}
}

// 5. Duplicidade: a mesma mensagem reentregue pelo WhatsApp entra uma vez.
func TestMesmaMensagemDuasVezesEntraUma(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	c.fora.Store(true)
	id1, _ := o.Enqueue("inst-01", TargetInstance, evento("inst-01", "FICT1", nil))
	id2, err := o.Enqueue("inst-01", TargetInstance, evento("inst-01", "FICT1", nil))
	if err != nil || id1 == 0 || id2 != 0 {
		t.Fatalf("ids %d %d err %v", id1, id2, err)
	}
	// recibo do mesmo id com outro estado é outro evento
	b, _ := json.Marshal(map[string]any{"event": "Receipt", "state": "Read", "data": map[string]any{"MessageIDs": []string{"FICT1"}}})
	if id3, _ := o.Enqueue("inst-01", TargetInstance, b); id3 == 0 {
		t.Fatal("recibo devia entrar")
	}
	c.fora.Store(false)
	r.anda(time.Minute)
	esvazia(t, o)
	if got := c.ids(""); len(got) != 2 || got[0] != "FICT1" {
		t.Fatalf("CRM recebeu %v", got)
	}
}

// 6. Fora de ordem: um número com o CRM recusando não segura o outro, e dentro do número a
// segunda mensagem não passa na frente da primeira.
func TestUmNumeroPresoNaoSeguraOOutroNemFuraAFila(t *testing.T) {
	db, r := pg(t), &relogio{t: t0}
	var bloqueado atomic.Bool
	bloqueado.Store(true)
	var mu sync.Mutex
	var ordem []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if strings.HasSuffix(req.URL.Path, "/inst-A") && bloqueado.Load() {
			w.WriteHeader(503)
			return
		}
		var corpo struct {
			Data struct{ Info struct{ ID string } } `json:"data"`
		}
		_ = json.NewDecoder(req.Body).Decode(&corpo)
		mu.Lock()
		ordem = append(ordem, corpo.Data.Info.ID)
		mu.Unlock()
	}))
	defer srv.Close()
	o := New(db, Config{}, func(inst, _ string) (string, error) { return srv.URL + "/" + inst, nil }, nil)
	o.now, o.jitter = r.now, func(d time.Duration) time.Duration { return d }
	_ = o.Migrate()
	_, _ = o.Enqueue("inst-A", TargetInstance, evento("inst-A", "A1", nil))
	_, _ = o.Enqueue("inst-B", TargetInstance, evento("inst-B", "B1", nil))
	_, _ = o.Enqueue("inst-A", TargetInstance, evento("inst-A", "A2", nil))
	_, _ = o.Enqueue("inst-B", TargetInstance, evento("inst-B", "B2", nil))
	passa(t, o, r, 2*time.Minute, 5*time.Second)
	mu.Lock()
	if got := fmt.Sprint(ordem); got != "[B1 B2]" {
		mu.Unlock()
		t.Fatalf("com A preso, só B devia passar: %s", got)
	}
	mu.Unlock()
	bloqueado.Store(false)
	passa(t, o, r, 6*time.Minute, 10*time.Second)
	mu.Lock()
	defer mu.Unlock()
	if got := fmt.Sprint(ordem); got != "[B1 B2 A1 A2]" {
		t.Fatalf("ordem final %s", got)
	}
}

// 7. Mídia: o arquivo NUNCA vai para o banco. Entrega imediata usa o cache em memória; depois de
// queda/reinício, baixa de novo; sem o arquivo no WhatsApp, ou o número fora por muito tempo,
// vai sem ele (e o CRM sabe).
func TestMidiaNuncaVaiParaOBanco(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{MediaWait: 30 * time.Minute})
	foto := strings.Repeat("A", 100<<10)

	// a) caminho normal: grava sem o arquivo, entrega com ele (cache)
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "NORMAL", map[string]any{"base64": foto}))
	var it Item
	db.First(&it)
	if !it.MediaRefetch || it.PayloadBytes > 2000 || strings.Contains(string(it.Payload), foto[:100]) {
		t.Fatalf("o banco não pode ter o arquivo: %d bytes", it.PayloadBytes)
	}
	esvazia(t, o)
	if got := c.ultimo(); got.id != "NORMAL" || !got.comArquivo || got.semMidia {
		t.Fatalf("entrega imediata devia levar o arquivo: %+v", got)
	}

	// b) CRM fora e Evolution reinicia (cache vazio): baixa de novo na hora de enviar
	c.fora.Store(true)
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "REINICIO", map[string]any{"base64": foto}))
	esvazia(t, o)
	o2 := nova(t, db, c, r, Config{MediaWait: 30 * time.Minute}) // "reinício": outro processo, cache vazio
	var baixou atomic.Int32
	o2.SetMediaFetcher(func(_ context.Context, inst string, payload []byte) ([]byte, error) {
		baixou.Add(1)
		var m map[string]any
		_ = json.Unmarshal(payload, &m)
		m["data"].(map[string]any)["Message"].(map[string]any)["base64"] = "QkFJWE9VLURFLU5PVk8="
		delete(m, "mediaOmitted")
		return json.Marshal(m)
	})
	c.fora.Store(false)
	r.anda(time.Minute)
	esvazia(t, o2)
	if got := c.ultimo(); got.id != "REINICIO" || !got.comArquivo || baixou.Load() != 1 {
		t.Fatalf("devia baixar de novo e entregar com o arquivo: %+v (baixou %d)", got, baixou.Load())
	}

	// c) o WhatsApp não tem mais o arquivo: vai sem ele, na hora, sem segurar a conversa
	o2.SetMediaFetcher(func(context.Context, string, []byte) ([]byte, error) {
		return nil, fmt.Errorf("404 do CDN: %w", ErrMediaGone)
	})
	c.fora.Store(true)
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "SUMIU", map[string]any{"base64": foto}))
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "TEXTO-DEPOIS", nil))
	o.mu.Lock()
	o.cache, o.cacheOrder, o.cacheBytes = map[int64][]byte{}, nil, 0 // o processo que gravou caiu
	o.mu.Unlock()
	c.fora.Store(false)
	r.anda(time.Minute)
	esvazia(t, o2)
	ids := c.ids("inst-01")
	if ids[len(ids)-2] != "SUMIU" || ids[len(ids)-1] != "TEXTO-DEPOIS" || !c.recebidos[len(c.recebidos)-2].semMidia {
		t.Fatalf("sem o arquivo no WhatsApp: vai sem ele, em ordem: %v", ids)
	}

	// d) número desconectado: espera (sem segurar outros números) até MediaWait, depois vai sem
	o2.SetMediaFetcher(func(context.Context, string, []byte) ([]byte, error) {
		return nil, errors.New("instance not connected")
	})
	o.mu.Lock()
	o.cache, o.cacheOrder, o.cacheBytes = map[int64][]byte{}, nil, 0
	o.mu.Unlock()
	c.fora.Store(true)
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "DESCONECTADO", map[string]any{"base64": foto}))
	_, _ = o.Enqueue("inst-02", TargetInstance, evento("inst-02", "OUTRO-NUMERO", nil))
	o.mu.Lock()
	o.cache, o.cacheOrder, o.cacheBytes = map[int64][]byte{}, nil, 0
	o.mu.Unlock()
	c.fora.Store(false)
	r.anda(time.Second)
	esvazia(t, o2)
	if got := c.ids("inst-02"); len(got) != 1 || contar(t, db, StatusPending) != 1 {
		t.Fatalf("o outro número não espera; este espera o arquivo: %v, pendentes %d", got, contar(t, db, StatusPending))
	}
	passa(t, o2, r, 40*time.Minute, time.Minute) // a próxima tentativa depois dos 30 min (esperas crescentes)
	if got := c.ultimo(); got.id != "DESCONECTADO" || !got.semMidia || contar(t, db, StatusPending) != 0 {
		t.Fatalf("depois de MediaWait vai sem o arquivo: %+v", got)
	}
	var comArquivoNoBanco int64
	db.Raw("SELECT count(*) FROM lander_webhook_outbox WHERE position('AAAAAAAAAA' in encode(payload,'escape')) > 0").Scan(&comArquivoNoBanco)
	if comArquivoNoBanco != 0 {
		t.Fatal("arquivo no banco")
	}
}

// 8. Deploy do CRM enquanto chegam mensagens: o CRM cai e volta no meio do recebimento.
func TestDeployDoCRMNoMeioDoRecebimento(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	for i := 1; i <= 30; i++ {
		switch i {
		case 10:
			c.fora.Store(true) // deploy começa
		case 22:
			c.fora.Store(false) // deploy termina
		}
		_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", fmt.Sprintf("M%02d", i), nil))
		esvazia(t, o)
		r.anda(5 * time.Second)
	}
	passa(t, o, r, 5*time.Minute, 5*time.Second)
	got := c.ids("inst-01")
	if len(got) != 30 {
		t.Fatalf("entregou %d de 30", len(got))
	}
	for i, id := range got {
		if id != fmt.Sprintf("M%02d", i+1) {
			t.Fatalf("fora de ordem em %d: %v", i, got)
		}
	}
}

// 9. Vários clientes ao mesmo tempo: 20 números × 50 mensagens gravados em paralelo.
func TestVariosClientesAoMesmoTempo(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	var wg sync.WaitGroup
	for n := 1; n <= 20; n++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			inst := fmt.Sprintf("inst-%02d", n)
			for i := 1; i <= 50; i++ {
				if _, err := o.Enqueue(inst, TargetInstance, evento(inst, fmt.Sprintf("%s-%03d", inst, i), nil)); err != nil {
					t.Error(err)
				}
			}
		}(n)
	}
	wg.Wait()
	if n := esvazia(t, o); n != 1000 {
		t.Fatalf("entregou %d de 1000", n)
	}
	for n := 1; n <= 20; n++ {
		inst := fmt.Sprintf("inst-%02d", n)
		got := c.ids(inst)
		for i, id := range got {
			if id != fmt.Sprintf("%s-%03d", inst, i+1) {
				t.Fatalf("%s fora de ordem: %v", inst, got)
			}
		}
	}
}

// 10. Recuperação automática pelo laço (sem ninguém chamar nada), descarte depois de 72 h,
// reprocessamento manual e limpeza depois de 7 dias.
func TestRecuperacaoAutomaticaEDescarteDe72Horas(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{Idle: 10 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go o.Run(ctx)
	c.fora.Store(true)
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "AUTO1", nil))
	time.Sleep(100 * time.Millisecond)
	c.fora.Store(false)
	r.anda(6 * time.Second)
	prazo := time.Now().Add(5 * time.Second)
	for len(c.ids("")) == 0 && time.Now().Before(prazo) {
		time.Sleep(20 * time.Millisecond)
	}
	if fmt.Sprint(c.ids("")) != "[AUTO1]" {
		t.Fatalf("o laço não entregou sozinho: %v", c.ids(""))
	}
	cancel()

	// 72 h fora: vira dead; o reprocessamento manual devolve; 7 dias depois some.
	c.fora.Store(true)
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "VELHA", nil))
	passa(t, o, r, 73*time.Hour, 15*time.Minute)
	if contar(t, db, StatusDead) != 1 {
		t.Fatalf("depois de 72 h devia estar em dead (pending=%d)", contar(t, db, StatusPending))
	}
	c.fora.Store(false)
	if n, err := o.Requeue(nil); err != nil || n != 1 {
		t.Fatalf("requeue %d %v", n, err)
	}
	esvazia(t, o)
	if got := c.ids(""); got[len(got)-1] != "VELHA" {
		t.Fatalf("reprocessada não chegou: %v", got)
	}
	c.codigo.Store(413)
	c.fora.Store(true)
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "RECUSADA", nil))
	esvazia(t, o)
	if contar(t, db, StatusDead) != 1 {
		t.Fatal("413 é definitivo: dead na primeira")
	}
	r.anda(8 * 24 * time.Hour)
	if n, _ := o.Purge(); n != 1 {
		t.Fatalf("a limpeza de 7 dias devia apagar 1, apagou %d", n)
	}
	s := o.Stats()
	if s.Pending != 0 || s.Dead != 0 || s.Error != "" {
		t.Fatalf("stats %+v", s)
	}
}

func TestStripMediaSoTiraOBase64(t *testing.T) {
	b := evento("inst-01", "X", map[string]any{"base64": "QUJD", "mimetype": "image/jpeg"})
	out, ok := StripMedia(b)
	if !ok || strings.Contains(string(out), "QUJD") || !strings.Contains(string(out), "image/jpeg") || !strings.Contains(string(out), `"mediaOmitted":true`) {
		t.Fatalf("strip: %v %s", ok, out)
	}
	if _, ok := StripMedia(evento("inst-01", "Y", nil)); ok {
		t.Fatal("sem mídia não muda nada")
	}
}

// Medição: espaço por evento e vazão de gravação no Postgres local.
func TestMedicaoEspacoEVazao(t *testing.T) {
	if testing.Short() {
		t.Skip("medição")
	}
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	const n = 3000
	ini := time.Now()
	for i := 0; i < n; i++ {
		inst := fmt.Sprintf("inst-%02d", i%10)
		if _, err := o.Enqueue(inst, TargetInstance, evento(inst, fmt.Sprintf("MED%05d", i), nil)); err != nil {
			t.Fatal(err)
		}
	}
	grava := time.Since(ini)
	var tamanho int64
	db.Raw("SELECT pg_total_relation_size('lander_webhook_outbox')").Scan(&tamanho)
	var media float64
	db.Raw("SELECT avg(payload_bytes) FROM lander_webhook_outbox").Scan(&media)
	ini = time.Now()
	entregues := esvazia(t, o)
	entrega := time.Since(ini)
	db.Exec("VACUUM lander_webhook_outbox")
	var depois int64
	db.Raw("SELECT pg_total_relation_size('lander_webhook_outbox')").Scan(&depois)
	t.Logf("%d eventos de texto (%.0f bytes de payload em média): gravação %.0f/s (%.2f ms cada); tabela com tudo pendente %.1f MB (%.0f bytes/evento); entrega local %.0f/s; tabela depois de entregar e VACUUM %.2f MB",
		n, media, float64(n)/grava.Seconds(), grava.Seconds()*1000/n, float64(tamanho)/1e6, float64(tamanho)/n,
		float64(entregues)/entrega.Seconds(), float64(depois)/1e6)
}

// eventoRealista imita o tamanho dos eventos reais da Evolution (dados fictícios):
// "texto" ~2,5 KB (Info completo, contextInfo), "recibo" ~0,5 KB, "midia" com base64 de kb KB.
func eventoRealista(instancia, id, tipo string, kb int) (string, []byte) {
	info := map[string]any{
		"ID": id, "Chat": "550000000001@s.whatsapp.net", "Sender": "550000000001@s.whatsapp.net",
		"SenderAlt": "000000000000001@lid", "IsFromMe": false, "IsGroup": false, "PushName": "Contato Ficticio",
		"Timestamp": "2026-12-03T11:42:51Z", "Type": "text", "Category": "", "Multicast": false,
		"MediaType": "", "Edit": "", "VerifiedName": nil, "DeviceSentMeta": nil, "ServerID": 0,
		"AddressingMode": "lid", "RecipientAlt": "", "BroadcastListOwner": "", "MsgBotInfo": map[string]any{},
		"MsgMetaInfo": map[string]any{"TargetID": "", "TargetSender": "", "ThreadMessageID": ""},
	}
	switch tipo {
	case "recibo":
		b, _ := json.Marshal(map[string]any{"event": "Receipt", "instanceId": instancia, "instanceName": instancia,
			"data": map[string]any{"MessageIDs": []string{id}, "Chat": "550000000001@s.whatsapp.net",
				"Sender": "550000000001@s.whatsapp.net", "IsFromMe": false, "IsGroup": false,
				"Timestamp": "2026-12-03T11:42:52Z", "Type": "read", "MessageSender": ""},
			"state": "Read"})
		return "Receipt", b
	case "midia":
		raw := make([]byte, kb*1024)
		rng := mrand.New(mrand.NewPCG(uint64(len(id)), 42)) // bytes aleatórios: JPEG real quase não comprime
		for i := range raw {
			raw[i] = byte(rng.Uint32())
		}
		info["Type"], info["MediaType"] = "media", "image"
		b, _ := json.Marshal(map[string]any{"event": "Message", "instanceId": instancia, "instanceName": instancia,
			"data": map[string]any{"Info": info, "Message": map[string]any{
				"imageMessage": map[string]any{"mimetype": "image/jpeg", "fileLength": kb * 1024, "height": 1280, "width": 960,
					"mediaKey": "ZmljdGljaW8tbWVkaWEta2V5LTAwMDAwMDAwMDAwMDAwMDA=", "directPath": "/v/t62.7118-24/ficticio",
					"jpegThumbnail": strings.Repeat("A", 1400)},
				"base64": base64Of(raw)}}})
		return "Message", b
	}
	b, _ := json.Marshal(map[string]any{"event": "Message", "instanceId": instancia, "instanceName": instancia,
		"data": map[string]any{"Info": info, "Message": map[string]any{
			"conversation": "Ola, gostaria de saber como funciona o atendimento e quais horarios estao disponiveis na proxima semana. Mensagem ficticia " + id,
			"messageContextInfo": map[string]any{"deviceListMetadata": map[string]any{
				"senderKeyHash": "ZmljdGljaW8=", "senderTimestamp": 1764762171, "recipientKeyHash": "ZmljdGljaW8=",
				"recipientTimestamp": 1764762100}, "deviceListMetadataVersion": 2,
				"messageSecret": "ZmljdGljaW8tc2VjcmV0LTAwMDAwMDAwMDAwMDAwMDAwMDAwMDA="}},
			"isEdit": false, "rawMessage": map[string]any{"extendedTextMessage": map[string]any{
				"text": strings.Repeat("texto ficticio ", 40), "contextInfo": map[string]any{
					"expiration": 0, "ephemeralSettingTimestamp": 0, "disappearingMode": map[string]any{"initiator": 0}}}}}})
	return "Message", b
}

func base64Of(b []byte) string {
	const tab = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	var sb strings.Builder
	for i := 0; i+2 < len(b); i += 3 {
		v := int(b[i])<<16 | int(b[i+1])<<8 | int(b[i+2])
		sb.WriteByte(tab[v>>18&63])
		sb.WriteByte(tab[v>>12&63])
		sb.WriteByte(tab[v>>6&63])
		sb.WriteByte(tab[v&63])
	}
	return sb.String()
}

// Medição realista: mistura de eventos com tamanho de produção, espaço com o CRM fora,
// WAL gerado no caminho normal (grava e apaga) e o que sobra depois do autovacuum.
func TestMedicaoRealista(t *testing.T) {
	if testing.Short() {
		t.Skip("medição")
	}
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	tam := func() int64 {
		var n int64
		db.Raw("SELECT pg_total_relation_size('lander_webhook_outbox')").Scan(&n)
		return n
	}
	wal := func() int64 {
		var n int64
		db.Raw("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint").Scan(&n)
		return n
	}
	// Mistura por 100 eventos: 55 textos, 40 recibos, 5 mídias de 150 KB (foto do WhatsApp).
	gera := func(i int) (string, []byte) {
		inst := fmt.Sprintf("inst-%02d", i%10)
		switch k := i % 100; {
		case k < 55:
			_, b := eventoRealista(inst, fmt.Sprintf("REAL%06d", i), "texto", 0)
			return inst, b
		case k < 95:
			_, b := eventoRealista(inst, fmt.Sprintf("REAL%06d", i-1), "recibo", 0)
			return inst, b
		default:
			_, b := eventoRealista(inst, fmt.Sprintf("REAL%06d", i), "midia", 150)
			return inst, b
		}
	}
	for _, k := range []string{"texto", "recibo"} {
		_, b := eventoRealista("inst-00", "X", k, 0)
		t.Logf("evento %s: %d bytes", k, len(b))
	}
	_, bm := eventoRealista("inst-00", "X", "midia", 150)
	t.Logf("evento midia (foto 150 KB): %d bytes", len(bm))

	// A) CRM fora: 2.000 eventos acumulam.
	const n = 2000
	var bytesPayload int64
	ini := time.Now()
	for i := 0; i < n; i++ {
		inst, b := gera(i)
		bytesPayload += int64(len(b))
		if _, err := o.Enqueue(inst, TargetInstance, b); err != nil {
			t.Fatal(err)
		}
	}
	grava := time.Since(ini)
	pend := tam()
	var semMidia int64
	db.Raw("SELECT count(*) FROM lander_webhook_outbox WHERE media_stripped").Scan(&semMidia)
	t.Logf("A) CRM fora, %d eventos (%.1f MB de JSON): gravação %.0f/s; tabela %.1f MB (%.0f bytes/evento; TOAST comprime o texto); %d sem mídia pelo teto",
		n, float64(bytesPayload)/1e6, float64(n)/grava.Seconds(), float64(pend)/1e6, float64(pend)/n, semMidia)
	ini = time.Now()
	entregues := esvazia(t, o)
	t.Logf("A) CRM volta: %d entregues em %.1f s (%.0f/s, CRM falso local)", entregues, time.Since(ini).Seconds(), float64(entregues)/time.Since(ini).Seconds())
	db.Exec("VACUUM lander_webhook_outbox")
	t.Logf("A) depois de entregar + VACUUM (o autovacuum faz o mesmo sozinho): %.2f MB (o espaço fica reservado na tabela para a próxima vez; VACUUM FULL devolve ao disco)", float64(tam())/1e6)

	// B) Caminho normal: cada evento grava e é apagado logo (CRM no ar). Mede o WAL.
	w0 := wal()
	bytesPayload = 0
	for lote := 0; lote < 20; lote++ {
		for i := 0; i < 100; i++ {
			inst, b := gera(lote*100 + i)
			bytesPayload += int64(len(b))
			if _, err := o.Enqueue(inst, TargetInstance, b); err != nil {
				t.Fatal(err)
			}
		}
		esvazia(t, o)
	}
	w1 := wal()
	db.Exec("VACUUM lander_webhook_outbox")
	t.Logf("B) caminho normal, 2.000 eventos (%.1f MB de JSON): WAL gerado %.1f MB (%.1f KB/evento); tabela depois do VACUUM %.2f MB",
		float64(bytesPayload)/1e6, float64(w1-w0)/1e6, float64(w1-w0)/2000/1024, float64(tam())/1e6)
	db.Exec("VACUUM FULL lander_webhook_outbox")
	t.Logf("B) depois de VACUUM FULL: %.2f MB", float64(tam())/1e6)
}

// O banco é compartilhado: descartado guarda só o texto, e os descartados não passam de
// metade do teto (sai o mais antigo). Cenário: o CRM recusa tudo de vez (403, token trocado).
func TestDescartadosNaoEnchemOBanco(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	c.fora.Store(true)
	c.codigo.Store(403)
	o := nova(t, db, c, r, Config{MaxPendingBytes: 4 << 20})
	for i := 0; i < 40; i++ {
		inst := fmt.Sprintf("inst-%02d", i%4)
		tipo := "texto"
		if i%2 == 0 {
			tipo = "midia"
		}
		_, b := eventoRealista(inst, fmt.Sprintf("DES%04d", i), tipo, 150)
		if _, err := o.Enqueue(inst, TargetInstance, b); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 60 && contar(t, db, StatusPending) > 0; i++ { // cada rodada descarta a cabeça de cada número
		if _, err := o.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if contar(t, db, StatusDead) != 40 {
		t.Fatalf("403 descarta na hora: %d", contar(t, db, StatusDead))
	}
	s := o.Stats()
	if s.DeadBytes > 40*4096 {
		t.Fatalf("descartado sem mídia deveria ser pequeno: %d bytes", s.DeadBytes)
	}
	// os de texto não tinham base64: só os de mídia mudam
	var marcados int64
	db.Model(&Item{}).Where("status = ? AND media_refetch", StatusDead).Count(&marcados)
	if marcados != 20 {
		t.Fatalf("as 20 mídias deviam estar sem o arquivo, marcadas para baixar de novo se reprocessar: %d", marcados)
	}
	// Teto pequeno: os descartados passam de metade dele e a limpeza tira os mais antigos.
	o.cfg.MaxPendingBytes = 2 * s.DeadBytes / 2 // metade = metade do que há
	n, err := o.Purge()
	if err != nil {
		t.Fatal(err)
	}
	s2 := o.Stats()
	if n == 0 || s2.DeadBytes > o.cfg.MaxPendingBytes/2 {
		t.Fatalf("limpeza: removeu %d, sobrou %d de %d", n, s2.DeadBytes, o.cfg.MaxPendingBytes/2)
	}
	var maisAntigo string
	db.Model(&Item{}).Where("status = ?", StatusDead).Order("dead_at, id").Limit(1).Pluck("message_id", &maisAntigo)
	if maisAntigo == "DES0000" {
		t.Fatal("o mais antigo devia sair primeiro")
	}
	t.Logf("40 descartados: %d bytes guardados (sem as fotos); teto %d: limpeza tirou %d, ficaram %d bytes", s.DeadBytes, o.cfg.MaxPendingBytes, n, s2.DeadBytes)
}
