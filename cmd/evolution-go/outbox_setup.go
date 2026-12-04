package main

import (
	"context"
	"log"
	"time"

	"gorm.io/gorm"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	"github.com/evolution-foundation/evolution-go/pkg/events/outbox"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
)

// startOutbox liga a fila de saída (Lander patch, tarefa 03, etapa 4). Se não der (banco que
// não é Postgres, tabela que não cria), segue sem ela: o webhook volta ao caminho em memória.
func startOutbox(db *gorm.DB, cfg *config.Config, instances instance_repository.InstanceRepository,
	producer producer_interfaces.Producer, lw *logger_wrapper.LoggerManager) {
	if db.Dialector.Name() != "postgres" {
		log.Printf("[outbox] WEBHOOK_OUTBOX_ENABLED ignored: database is %s, not postgres", db.Dialector.Name())
		return
	}
	resolve := func(instanceID, target string) (string, error) {
		if target == outbox.TargetGlobal {
			return cfg.WebhookUrl, nil
		}
		inst, err := instances.GetInstanceByID(instanceID)
		if err != nil {
			return "", err
		}
		return inst.Webhook, nil
	}
	logf := func(level, instanceID, format string, args ...any) {
		if instanceID == "" {
			log.Printf("[outbox] "+format, args...)
			return
		}
		l := lw.GetLogger(instanceID)
		switch level {
		case "error":
			l.LogError(format, args...)
		case "warn":
			l.LogWarn(format, args...)
		default:
			l.LogInfo(format, args...)
		}
	}
	ob := outbox.New(db, outbox.Config{
		MediaCacheBytes: int64(cfg.OutboxMediaCacheMB) << 20,
		MediaWait:       time.Duration(cfg.OutboxMediaWaitMin) * time.Minute,
		MaxPendingBytes: int64(cfg.OutboxMaxPendingMB) << 20,
		MaxAge:          time.Duration(cfg.OutboxMaxAgeHours) * time.Hour,
	}, resolve, logf)
	if err := ob.Migrate(); err != nil {
		log.Printf("[outbox] could not create lander_webhook_outbox (%v): outbox disabled", err)
		return
	}
	if !webhook_producer.EnableOutbox(producer, ob, cfg.WhatsappSynchronousAck) {
		log.Printf("[outbox] webhook producer does not support the outbox: outbox disabled")
		return
	}
	outbox.SetCurrent(ob)
	go ob.Run(context.Background())
	log.Printf("[outbox] webhook outbox enabled (synchronous ack: %v)", cfg.WhatsappSynchronousAck)
}
