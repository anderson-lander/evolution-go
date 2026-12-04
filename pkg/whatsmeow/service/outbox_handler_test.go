package whatsmeow_service

// O tratador de eventos de verdade (myEventHandlerStatus) com a fila de saída ligada, contra o
// Postgres LOCAL de teste (EVO_TEST_PG_DSN). Mensagem fictícia; nenhum WhatsApp envolvido.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	"github.com/evolution-foundation/evolution-go/pkg/events/outbox"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
)

func mensagemFicticia(id string) *events.Message {
	chat := types.NewJID("550000000001", types.DefaultUserServer)
	return &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: chat, Sender: chat},
			ID:            id, Timestamp: time.Date(2026, 12, 3, 11, 42, 51, 0, time.UTC), PushName: "Pessoa Ficticia",
			Type: "text",
		},
		Message: &waE2E.Message{Conversation: proto.String("oi, mensagem ficticia")},
	}
}

func TestTratadorGravaNaFilaAntesDeConfirmar(t *testing.T) {
	dsn := os.Getenv("EVO_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("EVO_TEST_PG_DSN não definido (Postgres local de teste)")
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	db.Exec("DROP TABLE IF EXISTS lander_webhook_outbox")

	var mu sync.Mutex
	var recebidos []map[string]any
	crm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var corpo map[string]any
		_ = json.NewDecoder(r.Body).Decode(&corpo)
		mu.Lock()
		recebidos = append(recebidos, corpo)
		mu.Unlock()
	}))
	defer crm.Close()

	dir, _ := os.MkdirTemp("", "evo-outbox-")
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	cfg := &config.Config{LogDirectory: dir, LogMaxSize: 1, LogMaxBackups: 1, LogMaxAge: 1,
		WebhookOutboxEnabled: true, WhatsappSynchronousAck: true}
	lm := logger_wrapper.NewLoggerManager(cfg)
	inst := &instance_model.Instance{Id: "inst-01", Name: "inst-01", Webhook: crm.URL + "/whatsapp/webhook/evolution/x",
		Events: "MESSAGE,SEND_MESSAGE,READ_RECEIPT,CONNECTION"}

	ob := outbox.New(db, outbox.Config{}, func(id, target string) (string, error) { return inst.Webhook, nil }, nil)
	if err := ob.Migrate(); err != nil {
		t.Fatal(err)
	}
	producer := webhook_producer.NewWebhookProducer("", lm)
	if !webhook_producer.EnableOutbox(producer, ob, true) {
		t.Fatal("EnableOutbox")
	}
	svc := &whatsmeowService{config: cfg, webhookProducer: producer, loggerWrapper: lm,
		processedMessages: cache.New(time.Minute, time.Minute), userInfoCache: cache.New(time.Minute, time.Minute)}
	mycli := &MyClient{service: svc, userID: inst.Id, Instance: inst, token: "tok-ficticio", config: cfg,
		loggerWrapper: lm, webhookProducer: producer, processedMessages: svc.processedMessages,
		userInfoCache: svc.userInfoCache}

	// 1. O tratador grava e devolve true: só depois disso o whatsmeow confirma ao WhatsApp.
	if ok := mycli.myEventHandlerStatus(mensagemFicticia("FICTMSG1")); !ok {
		t.Fatal("com a gravação ok o tratador devia devolver true")
	}
	if s := ob.Stats(); s.Pending != 1 {
		t.Fatalf("devia ter 1 pendente na fila, tem %+v", s)
	}
	// 2. Reentrega do WhatsApp da mesma mensagem: não duplica.
	if ok := mycli.myEventHandlerStatus(mensagemFicticia("FICTMSG1")); !ok {
		t.Fatal("reentrega também devolve true")
	}
	if s := ob.Stats(); s.Pending != 1 {
		t.Fatalf("reentrega duplicou: %+v", s)
	}
	// 3. O despachante entrega ao CRM o payload de sempre.
	if n, err := ob.RunOnce(context.Background()); err != nil || n != 1 {
		t.Fatalf("RunOnce %d %v", n, err)
	}
	mu.Lock()
	if len(recebidos) != 1 || recebidos[0]["event"] != "Message" || recebidos[0]["instanceId"] != "inst-01" {
		mu.Unlock()
		t.Fatalf("CRM recebeu %v", recebidos)
	}
	info := recebidos[0]["data"].(map[string]any)["Info"].(map[string]any)
	mu.Unlock()
	if info["ID"] != "FICTMSG1" {
		t.Fatalf("id %v", info["ID"])
	}
	// 4. Sem banco: o tratador devolve false (o whatsmeow não confirma; o WhatsApp reentrega).
	sqlDB, _ := db.DB()
	_ = sqlDB.Close()
	if ok := mycli.myEventHandlerStatus(mensagemFicticia("FICTMSG2")); ok {
		t.Fatal("sem conseguir gravar, o tratador tinha de devolver false")
	}
	// 5. Evento que não é de mensagem e não vai para o webhook segue devolvendo true.
	if ok := mycli.myEventHandlerStatus(&events.AppState{}); !ok {
		t.Fatal("evento sem webhook devolve true")
	}
}
