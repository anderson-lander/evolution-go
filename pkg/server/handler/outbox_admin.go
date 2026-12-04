package server_handler

import (
	"github.com/gin-gonic/gin"

	"github.com/evolution-foundation/evolution-go/pkg/events/outbox"
)

// Lander patch (tarefa 03, etapa 4): a fila de saída pela API (só com a chave global).
//   GET  /server/outbox          números da fila (pendentes, idade do mais antigo, descartes)
//   POST /server/outbox/requeue  devolve descartes (dead) para a fila: {"ids":[...]} ou {} = todos

// Outbox implements ServerHandler.
func (s *serverHandler) Outbox(ctx *gin.Context) {
	o := outbox.Current()
	if o == nil {
		ctx.JSON(200, outbox.Stats{Enabled: false})
		return
	}
	ctx.JSON(200, o.Stats())
}

// OutboxRequeue implements ServerHandler.
func (s *serverHandler) OutboxRequeue(ctx *gin.Context) {
	o := outbox.Current()
	if o == nil {
		ctx.JSON(409, gin.H{"error": "outbox disabled"})
		return
	}
	var body struct {
		IDs []int64 `json:"ids"`
	}
	_ = ctx.ShouldBindJSON(&body)
	n, err := o.Requeue(body.IDs)
	if err != nil {
		ctx.JSON(500, gin.H{"error": "requeue failed"})
		return
	}
	ctx.JSON(200, gin.H{"requeued": n})
}
