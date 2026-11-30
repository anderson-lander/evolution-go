package message_service

import (
	"sync"
	"testing"

	"go.mau.fi/whatsmeow/types"
)

type anotador struct {
	mu     sync.Mutex
	vistos []types.Presence
}

func (a *anotador) enviar(p types.Presence) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.vistos = append(a.vistos, p)
	return nil
}

func novaGuarda() *guardaPresenca { return &guardaPresenca{ativos: map[string]int{}} }

func TestUmDigitandoDevolveAContaAoTerminar(t *testing.T) {
	g, a := novaGuarda(), &anotador{}
	_ = g.entrar("i1", a.enviar)
	mandou, _ := g.sair("i1", false, a.enviar)
	if !mandou || len(a.vistos) != 2 || a.vistos[0] != types.PresenceAvailable || a.vistos[1] != types.PresenceUnavailable {
		t.Fatalf("esperava available e depois unavailable, veio %v (mandou=%v)", a.vistos, mandou)
	}
}

func TestDigitandoSobrepostoSoOUltimoDevolve(t *testing.T) {
	g, a := novaGuarda(), &anotador{}
	_ = g.entrar("i1", a.enviar)
	_ = g.entrar("i1", a.enviar)
	if mandou, _ := g.sair("i1", false, a.enviar); mandou {
		t.Fatal("devolveu com outro digitando ainda em curso")
	}
	if mandou, _ := g.sair("i1", false, a.enviar); !mandou {
		t.Fatal("o último digitando não devolveu a conta")
	}
	if ultimo := a.vistos[len(a.vistos)-1]; ultimo != types.PresenceUnavailable {
		t.Fatalf("o último sinal tinha de ser unavailable, foi %v", ultimo)
	}
}

func TestSempreOnlineNaoDevolve(t *testing.T) {
	g, a := novaGuarda(), &anotador{}
	_ = g.entrar("i1", a.enviar)
	if mandou, _ := g.sair("i1", true, a.enviar); mandou {
		t.Fatal("instância alwaysOnline não pode ir para unavailable")
	}
	for _, p := range a.vistos {
		if p == types.PresenceUnavailable {
			t.Fatal("mandou unavailable para instância alwaysOnline")
		}
	}
}

func TestInstanciasNaoSeMisturam(t *testing.T) {
	g, a := novaGuarda(), &anotador{}
	_ = g.entrar("i1", a.enviar)
	_ = g.entrar("i2", a.enviar)
	if mandou, _ := g.sair("i1", false, a.enviar); !mandou {
		t.Fatal("o digitando de outra instância segurou esta")
	}
	if g.ativos["i2"] != 1 {
		t.Fatalf("a outra instância perdeu a conta: %d", g.ativos["i2"])
	}
}

func TestSairSemEntrarNaoFicaNegativo(t *testing.T) {
	g, a := novaGuarda(), &anotador{}
	_, _ = g.sair("i1", false, a.enviar)
	_ = g.entrar("i1", a.enviar)
	if g.ativos["i1"] != 1 {
		t.Fatalf("contador errado depois de sair sem entrar: %d", g.ativos["i1"])
	}
}

func TestMuitosEmParaleloTerminamEmUnavailable(t *testing.T) {
	g, a := novaGuarda(), &anotador{}
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = g.entrar("i1", a.enviar)
			_, _ = g.sair("i1", false, a.enviar)
		}()
	}
	wg.Wait()
	if len(g.ativos) != 0 {
		t.Fatalf("sobrou contagem: %v", g.ativos)
	}
	if ultimo := a.vistos[len(a.vistos)-1]; ultimo != types.PresenceUnavailable {
		t.Fatalf("depois de todos terminarem a conta tinha de ficar unavailable, ficou %v", ultimo)
	}
}
