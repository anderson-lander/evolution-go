package message_repository

import (
	"time"
)

// Lander patch (tarefa 03, etapa 2, 03/12/2026): RETENÇÃO DOS METADADOS.
//
// Com DATABASE_SAVE_MESSAGES=true a Evolution grava, por mensagem, o id, a hora, o status e o
// número da conversa (source). Não há texto nem mídia, mas o número é dado pessoal, e a tabela
// só crescia. Serve para conferir lacunas (ids que a Evolution viu × ids que o CRM gravou);
// para isso bastam alguns dias. DATABASE_SAVE_MESSAGES_RETENTION_DAYS (padrão 30; 0 desliga a
// limpeza) define quanto fica.

// RetentionCutoff devolve o corte para "days" dias antes de now (zero se days <= 0).
func RetentionCutoff(now time.Time, days int) time.Time {
	if days <= 0 {
		return time.Time{}
	}
	return now.Add(-time.Duration(days) * 24 * time.Hour)
}

// RunRetentionOnce apaga o que passou do prazo e devolve quantas linhas saíram.
func RunRetentionOnce(repo MessageRepository, now time.Time, days int) (int64, error) {
	cutoff := RetentionCutoff(now, days)
	if cutoff.IsZero() {
		return 0, nil
	}
	return repo.DeleteMessagesOlderThan(cutoff)
}

// StartRetention roda a limpeza agora e depois a cada "every", até stop fechar.
// report recebe o resultado de cada rodada (para o log).
func StartRetention(repo MessageRepository, days int, every time.Duration, stop <-chan struct{}, report func(deleted int64, err error)) {
	if days <= 0 || repo == nil {
		return
	}
	go func() {
		run := func() {
			n, err := RunRetentionOnce(repo, time.Now(), days)
			if report != nil {
				report(n, err)
			}
		}
		run()
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				run()
			}
		}
	}()
}
