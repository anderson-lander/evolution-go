package whatsmeow_service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	"github.com/evolution-foundation/evolution-go/pkg/events/outbox"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"google.golang.org/protobuf/proto"
)

type baixadorFalso struct {
	recebeu whatsmeow.DownloadableMessage
	arquivo []byte
	err     error
}

func (b *baixadorFalso) Download(_ context.Context, m whatsmeow.DownloadableMessage) ([]byte, error) {
	b.recebeu = m
	return b.arquivo, b.err
}

// eventoComoOTratador monta o JSON do jeito do tratador (json do *waE2E.Message dentro de data),
// já passado pela fila (sem base64, com mediaOmitted). Dados fictícios.
func eventoComoOTratador(t *testing.T, msg *waE2E.Message) []byte {
	t.Helper()
	b, err := json.Marshal(map[string]any{"event": "Message", "instanceId": "inst-01",
		"data": map[string]any{"Info": map[string]any{"ID": "FICTMIDIA1"}, "Message": msg}})
	if err != nil {
		t.Fatal(err)
	}
	leve, _ := outbox.StripMedia(b)
	var m map[string]any
	_ = json.Unmarshal(leve, &m)
	m["mediaOmitted"] = true
	leve, _ = json.Marshal(m)
	return leve
}

func foto() *waE2E.ImageMessage {
	return &waE2E.ImageMessage{
		URL: proto.String("https://mmg.whatsapp.net/ficticio"), DirectPath: proto.String("/v/t62/ficticio"),
		MediaKey: []byte("chave-ficticia-de-32-bytes-0000"), FileEncSHA256: []byte("enc"), FileSHA256: []byte("sha"),
		FileLength: proto.Uint64(9), Mimetype: proto.String("image/jpeg"),
	}
}

func TestBaixaDeNovoEPoeOBase64NoLugarDoTratador(t *testing.T) {
	cfg := &config.Config{WebhookFilesMaxBytes: 25 << 20}
	b := &baixadorFalso{arquivo: []byte("JPEGFALSO")}
	out, err := refetchMediaPayload(context.Background(), b, cfg, eventoComoOTratador(t, &waE2E.Message{ImageMessage: foto()}))
	if err != nil {
		t.Fatal(err)
	}
	img, ok := b.recebeu.(*waE2E.ImageMessage)
	if !ok || !bytes.Equal(img.GetMediaKey(), foto().GetMediaKey()) || img.GetDirectPath() != "/v/t62/ficticio" {
		t.Fatalf("o JSON da fila tem de voltar a ser a mensagem que o whatsmeow baixa: %#v", b.recebeu)
	}
	var m struct {
		MediaOmitted *bool `json:"mediaOmitted"`
		Data         struct {
			Message map[string]any `json:"Message"`
		} `json:"data"`
	}
	_ = json.Unmarshal(out, &m)
	got, _ := base64.StdEncoding.DecodeString(fmt.Sprint(m.Data.Message["base64"]))
	if string(got) != "JPEGFALSO" || m.MediaOmitted != nil {
		t.Fatalf("base64 em data.Message.base64 e sem mediaOmitted: %s", out)
	}
	if _, ok := m.Data.Message["imageMessage"]; !ok {
		t.Fatal("o resto da mensagem fica igual")
	}
}

func TestMidiaDaMensagemFilha(t *testing.T) {
	b := &baixadorFalso{arquivo: []byte("x")}
	msg := &waE2E.Message{AssociatedChildMessage: &waE2E.FutureProofMessage{Message: &waE2E.Message{ImageMessage: foto()}}}
	if _, err := refetchMediaPayload(context.Background(), b, &config.Config{}, eventoComoOTratador(t, msg)); err != nil {
		t.Fatal(err)
	}
	if _, ok := b.recebeu.(*waE2E.ImageMessage); !ok {
		t.Fatal("devia baixar a foto da mensagem filha")
	}
}

func TestErrosDeDownload(t *testing.T) {
	ev := eventoComoOTratador(t, &waE2E.Message{ImageMessage: foto()})
	for _, c := range []struct {
		nome  string
		err   error
		sumiu bool
	}{
		{"404 no CDN", whatsmeow.ErrMediaDownloadFailedWith404, true},
		{"410 no CDN", whatsmeow.ErrMediaDownloadFailedWith410, true},
		{"sem URL", whatsmeow.ErrNoURLPresent, true},
		{"rede", errors.New("dial tcp: i/o timeout"), false},
	} {
		_, err := refetchMediaPayload(context.Background(), &baixadorFalso{err: c.err}, &config.Config{}, ev)
		if err == nil || errors.Is(err, outbox.ErrMediaGone) != c.sumiu {
			t.Fatalf("%s: err=%v, sumiu esperado %v", c.nome, err, c.sumiu)
		}
	}
	// sem mídia nenhuma na mensagem: não há o que baixar (vai como está)
	_, err := refetchMediaPayload(context.Background(), &baixadorFalso{}, &config.Config{},
		eventoComoOTratador(t, &waE2E.Message{Conversation: proto.String("oi")}))
	if !errors.Is(err, outbox.ErrMediaGone) {
		t.Fatalf("sem mídia: %v", err)
	}
	// acima do teto do webhook
	_, err = refetchMediaPayload(context.Background(), &baixadorFalso{arquivo: make([]byte, 2<<20)},
		&config.Config{WebhookFilesMaxBytes: 1 << 20}, ev)
	if !errors.Is(err, outbox.ErrMediaGone) {
		t.Fatalf("acima do teto: %v", err)
	}
}

func TestNumeroForaDoRegistroEsperaETentaDepois(t *testing.T) {
	w := &whatsmeowService{config: &config.Config{}}
	_, err := w.RefetchMedia(context.Background(), "inst-nao-existe", []byte(`{}`))
	if !errors.Is(err, errNotConnected) || errors.Is(err, outbox.ErrMediaGone) {
		t.Fatalf("sem cliente: tentar depois, não desistir: %v", err)
	}
}
