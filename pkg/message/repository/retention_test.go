package message_repository

import (
	"fmt"
	"os"
	"testing"
	"time"

	message_model "github.com/evolution-foundation/evolution-go/pkg/message/model"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

func TestRetentionCutoff(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	if !RetentionCutoff(now, 0).IsZero() || !RetentionCutoff(now, -1).IsZero() {
		t.Fatal("0 ou negativo não limpa")
	}
	if got := RetentionCutoff(now, 30); !got.Equal(time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC)) {
		t.Fatalf("corte = %s", got)
	}
}

// pgTeste abre o Postgres LOCAL de teste (EVO_TEST_PG_DSN). Sem a variável, pula.
func pgTeste(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := os.Getenv("EVO_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("EVO_TEST_PG_DSN não definido (Postgres local de teste)")
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("DROP TABLE IF EXISTS messages").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&message_model.Message{}); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestRetencaoApagaSoOQuePassouDoPrazo(t *testing.T) {
	db := pgTeste(t)
	repo := NewMessageRepository(db)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	idades := map[string]time.Duration{
		"VELHA45": 45 * 24 * time.Hour, "VELHA31": 31 * 24 * time.Hour,
		"LIMITE": 30*24*time.Hour - time.Minute, "NOVA": time.Hour, "HOJE": 0,
	}
	for id, idade := range idades {
		m := message_model.Message{MessageID: id, Timestamp: now.Add(-idade).Format(TimestampLayout), Status: "Received", Source: "550000000000"}
		if err := repo.InsertMessage(m); err != nil {
			t.Fatal(err)
		}
	}
	n, err := RunRetentionOnce(repo, now, 30)
	if err != nil || n != 2 {
		t.Fatalf("apagou %d (err %v), want 2", n, err)
	}
	var sobraram []string
	db.Model(&message_model.Message{}).Order("message_id").Pluck("message_id", &sobraram)
	if fmt.Sprint(sobraram) != "[HOJE LIMITE NOVA]" {
		t.Fatalf("sobraram %v", sobraram)
	}
	// 0 dias: não apaga nada.
	if n, _ := RunRetentionOnce(repo, now.Add(1000*24*time.Hour), 0); n != 0 {
		t.Fatalf("com 0 dias apagou %d", n)
	}
}

func TestRetencaoEmLoopParaNoStop(t *testing.T) {
	db := pgTeste(t)
	repo := NewMessageRepository(db)
	_ = repo.InsertMessage(message_model.Message{MessageID: "ANTIGA", Timestamp: time.Now().Add(-90 * 24 * time.Hour).Format(TimestampLayout), Status: "Read", Source: "550000000000"})
	stop := make(chan struct{})
	got := make(chan int64, 10)
	StartRetention(repo, 30, 20*time.Millisecond, stop, func(n int64, err error) {
		if err != nil {
			t.Error(err)
		}
		got <- n
	})
	if n := <-got; n != 1 {
		t.Fatalf("primeira rodada apagou %d, want 1", n)
	}
	if n := <-got; n != 0 {
		t.Fatalf("segunda rodada apagou %d, want 0", n)
	}
	close(stop)
}
