package message_service

// Lander patch (30/11/2026): o "digitando" não pode deixar a conta "online" para sempre.
//
// ChatPresence precisa marcar a conta como disponível (PresenceAvailable) antes do
// chatstate, senão o WhatsApp descarta o "digitando". Mas nada desfazia isso: a conta
// ficava "online" até a próxima reconexão — e, com um aparelho vinculado online, o
// WhatsApp não manda notificação para o celular do dono do número. No caso que achou o
// defeito, um número ficou "online" por 21 horas seguidas e o celular parou de avisar.
//
// A guarda conta os "digitando" em curso por instância. Quando o último termina e a
// instância não pediu alwaysOnline, a conta volta a "unavailable" — o mesmo estado que
// o connect já deixa (whatsmeow.go, evento Connected). Com dois "digitando" sobrepostos
// (o do cérebro pensando e o da pausa entre mensagens), só o último devolve; senão o
// indicador de quem ainda está digitando seria cortado no meio.
//
// Os envios acontecem dentro do lock para a ordem "available → unavailable" nunca se
// inverter entre duas chamadas. SendPresence só escreve um nó no websocket (não espera
// resposta), então o lock fica preso por muito pouco tempo.

import (
	"sync"
	"time"

	"go.mau.fi/whatsmeow/types"
)

// Sem delay, o "digitando" é um sinal solto: espera este tanto antes de devolver a
// conta, para o indicador chegar a aparecer do outro lado.
const devolverPresencaSemDelay = 10 * time.Second

type enviaPresenca func(types.Presence) error

type guardaPresenca struct {
	mu     sync.Mutex
	ativos map[string]int
}

var presencas = &guardaPresenca{ativos: map[string]int{}}

// entrar conta mais um "digitando" nesta instância e marca a conta disponível.
func (g *guardaPresenca) entrar(instancia string, enviar enviaPresenca) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ativos[instancia]++
	return enviar(types.PresenceAvailable)
}

// sair desconta um "digitando". Quando não sobra nenhum e a instância não é "sempre
// online", devolve a conta a "unavailable". Diz se mandou.
func (g *guardaPresenca) sair(instancia string, sempreOnline bool, enviar enviaPresenca) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ativos[instancia] > 0 {
		g.ativos[instancia]--
	}
	if g.ativos[instancia] > 0 {
		return false, nil
	}
	delete(g.ativos, instancia)
	if sempreOnline {
		return false, nil
	}
	return true, enviar(types.PresenceUnavailable)
}
