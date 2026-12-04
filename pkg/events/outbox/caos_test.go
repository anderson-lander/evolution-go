package outbox

// TESTES DE CAOS da fila de saída (04/12/2026): simulação sem WhatsApp real, contra o
// PostgreSQL LOCAL de teste (EVO_TEST_PG_DSN). Tudo fictício: instâncias "inst-0x",
// ids "FICT…", números 55000000xxxx. Nenhum número de cliente, nenhum servidor real.
//
// O que se simula, misturado e ao acaso (semente fixa, reproduzível):
//   - CRM que responde 503, que derruba a conexão sem responder, e que PROCESSA mas a
//     resposta se perde (gera reentrega: o CRM tem a trava por id dele);
//   - "deploys" do CRM: janelas inteiras com 502;
//   - Evolution que reinicia no meio da entrega (linha reservada e o processo morre; a
//     memória da mídia se perde e o arquivo é baixado de novo);
//   - reentregas do WhatsApp da mesma mensagem (antes e depois de entregue);
//   - mídia que o WhatsApp não tem mais, e número que demora a voltar.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type crmCaos struct {
	*httptest.Server
	mu        sync.Mutex
	rnd       *mrand.Rand
	fora      atomic.Bool
	p503      float64
	pCai      float64 // derruba a conexão sem processar
	pPerde    float64 // processa e a resposta se perde
	perdidas  atomic.Int64
	recebidos []recebido
	semNada   atomic.Int64 // mídia que chegou sem arquivo E sem a marca mediaOmitted (não pode)
}

func novoCRMCaos(semente uint64, p503, pCai, pPerde float64) *crmCaos {
	c := &crmCaos{rnd: mrand.New(mrand.NewPCG(semente, 7)), p503: p503, pCai: pCai, pPerde: pPerde}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.fora.Load() {
			w.WriteHeader(502)
			return
		}
		c.mu.Lock()
		x := c.rnd.Float64()
		c.mu.Unlock()
		derruba := func() {
			hj, ok := w.(http.Hijacker)
			if !ok {
				w.WriteHeader(500)
				return
			}
			conn, _, _ := hj.Hijack()
			_ = conn.Close()
		}
		switch {
		case x < c.p503:
			w.WriteHeader(503)
			return
		case x < c.p503+c.pCai:
			derruba()
			return
		}
		var corpo struct {
			Instance     string `json:"instanceId"`
			MediaOmitted bool   `json:"mediaOmitted"`
			Data         struct {
				Info    struct{ ID string }
				Message map[string]any
			} `json:"data"`
		}
		_ = json.NewDecoder(r.Body).Decode(&corpo)
		_, temMidia := corpo.Data.Message["imageMessage"]
		b64, _ := corpo.Data.Message["base64"].(string)
		if temMidia && b64 == "" && !corpo.MediaOmitted {
			c.semNada.Add(1)
		}
		c.mu.Lock()
		c.recebidos = append(c.recebidos, recebido{corpo.Instance, corpo.Data.Info.ID,
			r.Header.Get(HeaderAttempt), r.Header.Get(HeaderFirstAttempt), corpo.MediaOmitted, b64 != ""})
		c.mu.Unlock()
		if x < c.p503+c.pCai+c.pPerde {
			c.perdidas.Add(1)
			derruba() // processou, mas a Evolution não fica sabendo
			return
		}
		w.WriteHeader(200)
	}))
	return c
}

func (c *crmCaos) lista() []recebido {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]recebido(nil), c.recebidos...)
}

func eventoComFoto(instancia, id string) []byte {
	b, _ := json.Marshal(map[string]any{
		"event": "Message", "instanceId": instancia, "instanceName": instancia,
		"data": map[string]any{
			"Info": map[string]any{"ID": id, "Chat": "550000000002@s.whatsapp.net", "Timestamp": "2026-12-04T11:42:51Z"},
			"Message": map[string]any{
				"imageMessage": map[string]any{"mimetype": "image/jpeg", "caption": ""},
				"base64":       strings.Repeat("QUJD", 2000), // ~8 KB fictícios
			},
		},
	})
	return b
}

// buscador falso de mídia: por id, decide se o WhatsApp ainda tem o arquivo, se o número
// demora a voltar (erro passageiro) ou se baixa na hora.
func buscadorFalso(r *relogio, voltaEm time.Time) MediaFetcher {
	return func(ctx context.Context, inst string, payload []byte) ([]byte, error) {
		_, id, _ := readMeta(payload)
		h := 0
		for _, ch := range id {
			h = h*31 + int(ch)
		}
		switch {
		case h%7 == 0:
			return nil, fmt.Errorf("%w: 404 (simulado)", ErrMediaGone)
		case h%7 == 1 && r.now().Before(voltaEm):
			return nil, errors.New("instance not connected (simulado)")
		}
		var root map[string]any
		_ = json.Unmarshal(payload, &root)
		msg := root["data"].(map[string]any)["Message"].(map[string]any)
		msg["base64"] = strings.Repeat("QUJD", 2000)
		delete(root, "mediaOmitted")
		return json.Marshal(root)
	}
}

// rodadas tenta entregar até não sobrar nada pronto agora (erros de rodada não param o teste:
// o laço de produção também segue).
func rodadas(o *Outbox) {
	for i := 0; i < 2000; i++ {
		n, err := o.RunOnce(context.Background())
		if err != nil || n == 0 {
			return
		}
	}
}

// C1. O caos todo junto, ao acaso, por "horas": nada se perde, a ordem de cada número se
// mantém, duplicata só onde a resposta se perdeu (e o CRM barra pela trava de id) e mídia
// nunca chega muda (ou vem o arquivo, ou vem a marca mediaOmitted).
func TestCaosTudoJunto(t *testing.T) {
	for _, semente := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprintf("semente-%d", semente), func(t *testing.T) { caos(t, semente) })
	}
}

func caos(t *testing.T, semente uint64) {
	db, r := pg(t), &relogio{t: t0}
	c := novoCRMCaos(semente, 0.15, 0.05, 0.05)
	defer c.Close()
	rnd := mrand.New(mrand.NewPCG(semente, 99))
	voltaEm := t0.Add(20 * time.Minute) // o número "demora" 20 min para voltar depois do 1º reinício
	o := nova(t, db, &crm{Server: c.Server}, r, Config{})
	o.SetMediaFetcher(buscadorFalso(r, voltaEm))

	const instancias = 6
	ordem := map[string][]string{} // instância -> ids na ordem em que o WhatsApp mandou
	visto := map[string]bool{}
	seq := map[string]int{}
	reinicios, deploys, reentregas := 0, 0, 0
	for passo := 0; passo < 600; passo++ {
		// chegam de 0 a 4 eventos por passo
		for k := rnd.IntN(5); k > 0; k-- {
			inst := fmt.Sprintf("inst-%02d", 1+rnd.IntN(instancias))
			var id string
			if rnd.Float64() < 0.08 && len(ordem[inst]) > 0 { // o WhatsApp reentrega uma recente
				lst := ordem[inst]
				id = lst[len(lst)-1-rnd.IntN(min(3, len(lst)))]
				reentregas++
			} else {
				seq[inst]++
				id = fmt.Sprintf("FICT%s-%04d", inst[5:], seq[inst])
			}
			var p []byte
			if strings.HasSuffix(id, "3") || strings.HasSuffix(id, "7") {
				p = eventoComFoto(inst, id)
			} else {
				p = evento(inst, id, nil)
			}
			if _, err := o.Enqueue(inst, TargetInstance, p); err != nil {
				t.Fatalf("enqueue: %v", err)
			}
			if !visto[inst+id] {
				visto[inst+id] = true
				ordem[inst] = append(ordem[inst], id)
			}
		}
		// deploy do CRM: ~2% dos passos começam uma janela de 1 a 4 min fora
		if !c.fora.Load() && rnd.Float64() < 0.02 {
			c.fora.Store(true)
			deploys++
		} else if c.fora.Load() && rnd.Float64() < 0.25 {
			c.fora.Store(false)
		}
		// a Evolution reinicia: ~1% dos passos; às vezes no meio de uma entrega reservada
		if rnd.Float64() < 0.01 {
			if rnd.Float64() < 0.5 {
				_, _ = o.claim(r.now()) // reservou e morreu
			}
			o = nova(t, db, &crm{Server: c.Server}, r, Config{}) // memória (e o cache de mídia) zerada
			o.SetMediaFetcher(buscadorFalso(r, voltaEm))
			reinicios++
		}
		r.anda(time.Duration(1+rnd.IntN(20)) * time.Second)
		rodadas(o)
	}
	// fim do caos: o CRM volta de vez; o tempo anda até esvaziar
	c.fora.Store(false)
	c.p503, c.pCai, c.pPerde = 0, 0, 0
	for i := 0; i < 400 && (contar(t, db, StatusPending) > 0); i++ {
		r.anda(30 * time.Second)
		rodadas(o)
	}
	if n := contar(t, db, StatusPending); n != 0 {
		t.Fatalf("sobraram %d pendentes", n)
	}
	if n := contar(t, db, StatusDead); n != 0 {
		t.Fatalf("%d descartados (nada devia passar de 72 h aqui)", n)
	}

	got := c.lista()
	primeira := map[string][]string{}
	vezes := map[string]int{}
	tentativaMaior := 0
	for _, x := range got {
		k := x.instancia + x.id
		if vezes[k] == 0 {
			primeira[x.instancia] = append(primeira[x.instancia], x.id)
		}
		vezes[k]++
		if x.tentativa != "1" {
			tentativaMaior++
		}
	}
	total, duplicadas := 0, 0
	for inst, ids := range ordem {
		total += len(ids)
		if fmt.Sprint(primeira[inst]) != fmt.Sprint(ids) {
			t.Fatalf("%s: ordem/perda\nmandado: %v\nchegou:  %v", inst, ids, primeira[inst])
		}
	}
	for _, n := range vezes {
		duplicadas += n - 1
	}
	if limite := int(c.perdidas.Load()) + reentregas; duplicadas > limite {
		t.Fatalf("duplicadas %d > respostas perdidas + reentregas do WhatsApp (%d)", duplicadas, limite)
	}
	if n := c.semNada.Load(); n != 0 {
		t.Fatalf("%d mídias chegaram sem o arquivo e sem a marca mediaOmitted", n)
	}
	t.Logf("semente %d: %d mensagens únicas em %d números, todas entregues e em ordem; %d entregas, %d duplicadas "+
		"(respostas perdidas %d, reentregas do WhatsApp %d; o CRM barra pela trava de id); %d com tentativa > 1; "+
		"%d deploys do CRM; %d reinícios da Evolution", semente, total, len(ordem), len(got), duplicadas,
		c.perdidas.Load(), reentregas, tentativaMaior, deploys, reinicios)
}

// C2. Pânico ao baixar a mídia de novo (arquivo corrompido, defeito da biblioteca) NÃO pode
// derrubar a Evolution. Sem proteção, o pânico sai do despachante (goroutine sem recover) e
// mata o processo; no reinício a mesma linha é tentada de novo: queda em laço, de todos os
// números. Com a proteção, o evento vai sem o arquivo (mediaOmitted) e a fila segue.
func TestPanicoAoBaixarMidiaNaoDerrubaAEvolution(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	_, _ = o.Enqueue("inst-01", TargetInstance, eventoComFoto("inst-01", "FICTPANICO"))
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "FICTDEPOIS", nil))
	o2 := nova(t, db, c, r, Config{}) // reinício: sem o cache, precisa baixar de novo
	o2.SetMediaFetcher(func(context.Context, string, []byte) ([]byte, error) {
		panic("webp corrompido (simulado)")
	})
	var panicou any
	func() {
		defer func() { panicou = recover() }()
		esvazia(t, o2)
	}()
	if panicou != nil {
		t.Fatalf("o pânico do download escapou do despachante (derrubaria a Evolution): %v", panicou)
	}
	if got := fmt.Sprint(c.ids("")); got != "[FICTPANICO FICTDEPOIS]" {
		t.Fatalf("entregues %s", got)
	}
	if !c.recebidos[0].semMidia {
		t.Fatal("o evento do pânico devia ir com mediaOmitted")
	}
	// e o laço de produção (Run) também não morre com pânico numa rodada
	o3 := nova(t, db, c, r, Config{})
	_, _ = o3.Enqueue("inst-02", TargetInstance, eventoComFoto("inst-02", "FICTPANICO2"))
	o4 := nova(t, db, c, r, Config{Idle: 10 * time.Millisecond})
	o4.SetMediaFetcher(func(context.Context, string, []byte) ([]byte, error) { panic("de novo (simulado)") })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	feito := make(chan any, 1)
	go func() {
		defer func() { feito <- recover() }()
		o4.Run(ctx)
	}()
	if p := <-feito; p != nil {
		t.Fatalf("Run morreu com pânico: %v", p)
	}
	if n := contar(t, db, StatusPending); n != 0 {
		t.Fatalf("sobraram %d", n)
	}
}

// C3. Rollback: desligar WEBHOOK_OUTBOX_ENABLED com eventos pendentes os deixa PARADOS no banco
// (sem a fila ligada, ninguém despacha). Por isso o roteiro manda esvaziar antes de desligar;
// e religar entrega tudo, em ordem.
func TestDesligarComPendentesDeixaParadoAteReligar(t *testing.T) {
	db, c, r := pg(t), novoCRM(), &relogio{t: t0}
	defer c.Close()
	o := nova(t, db, c, r, Config{})
	c.fora.Store(true)
	for i := 1; i <= 5; i++ {
		_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", fmt.Sprintf("FICT%d", i), nil))
	}
	esvazia(t, o)
	// "desligou": o processo novo sobe sem a fila; o CRM volta; ninguém entrega
	c.fora.Store(false)
	r.anda(time.Hour)
	if n := contar(t, db, StatusPending); n != 5 {
		t.Fatalf("pendentes %d", n)
	}
	if len(c.ids("")) != 0 {
		t.Fatal("ninguém devia ter entregue")
	}
	// religou
	o2 := nova(t, db, c, r, Config{})
	esvazia(t, o2)
	if got := fmt.Sprint(c.ids("")); got != "[FICT1 FICT2 FICT3 FICT4 FICT5]" {
		t.Fatalf("entregues %s", got)
	}
}

// C4. Um evento que o CRM recusa com 5xx SEMPRE segura a fila daquele número (a ordem manda),
// sem segurar os outros; o monitor vê "em espera" passar de 5 min. Quando o CRM volta a
// aceitar, sai tudo em ordem.
func TestEventoQueOCRMRecusaSempreSeguraSoOProprioNumero(t *testing.T) {
	db, r := pg(t), &relogio{t: t0}
	var recusar atomic.Bool
	recusar.Store(true)
	var mu sync.Mutex
	var ids []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		var corpo struct {
			Data struct{ Info struct{ ID string } } `json:"data"`
		}
		_ = json.NewDecoder(q.Body).Decode(&corpo)
		if recusar.Load() && corpo.Data.Info.ID == "FICTVENENO" {
			w.WriteHeader(503)
			return
		}
		mu.Lock()
		ids = append(ids, corpo.Data.Info.ID)
		mu.Unlock()
	}))
	defer srv.Close()
	o := nova(t, db, &crm{Server: srv}, r, Config{})
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "FICTVENENO", nil))
	_, _ = o.Enqueue("inst-01", TargetInstance, evento("inst-01", "FICTA2", nil))
	_, _ = o.Enqueue("inst-02", TargetInstance, evento("inst-02", "FICTB1", nil))
	passa(t, o, r, 10*time.Minute, 5*time.Second)
	if got := fmt.Sprint(ids); got != "[FICTB1]" {
		t.Fatalf("entregues %s", got)
	}
	if s := o.Stats(); s.OldestPendingSec < 300 || s.Pending != 2 {
		t.Fatalf("o monitor devia ver 2 pendentes há mais de 5 min: %+v", s)
	}
	recusar.Store(false)
	passa(t, o, r, 20*time.Minute, 30*time.Second)
	if got := fmt.Sprint(ids); got != "[FICTB1 FICTVENENO FICTA2]" {
		t.Fatalf("entregues %s", got)
	}
}
