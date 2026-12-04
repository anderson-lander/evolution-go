package whatsmeow_service

// Lander patch (tarefa 03, etapa 4, 03/12/2026): BAIXAR A MÍDIA DE NOVO NA HORA DE ENVIAR.
//
// A fila de saída (pkg/events/outbox) nunca guarda o arquivo no banco: grava o evento sem o
// base64. Quando a entrega acontece depois de uma queda ou reinício (sem o evento completo em
// memória), o despachante chama RefetchMedia, que baixa o arquivo de novo pelo cliente do número
// e põe o base64 de volta no mesmo lugar em que o tratador põe (data.Message.base64).
//
// O mapa clientPointer do serviço não tem trava (só a goroutine do StartClient escreve nele).
// O despachante roda em outra goroutine, então lê de um registro próprio e sincronizado
// (mediaClients), atualizado nos mesmos pontos em que o mapa é escrito.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image/png"
	"sync"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	"github.com/evolution-foundation/evolution-go/pkg/events/outbox"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"golang.org/x/image/webp"
)

var mediaClients sync.Map // instance id -> *whatsmeow.Client

func rememberMediaClient(instanceID string, c *whatsmeow.Client) { mediaClients.Store(instanceID, c) }
func forgetMediaClient(instanceID string)                        { mediaClients.Delete(instanceID) }
func forgetMediaClientIf(instanceID string, c *whatsmeow.Client) {
	mediaClients.CompareAndDelete(instanceID, c)
}

// mediaDownloader é o pedaço do cliente whatsmeow que a função usa (falso nos testes).
type mediaDownloader interface {
	Download(ctx context.Context, msg whatsmeow.DownloadableMessage) ([]byte, error)
}

// errNotConnected: o número está fora; o despachante tenta de novo (até OUTBOX_MEDIA_WAIT_MIN).
var errNotConnected = errors.New("instance not connected")

// RefetchMedia é o outbox.MediaFetcher da Evolution.
func (w *whatsmeowService) RefetchMedia(ctx context.Context, instanceID string, payload []byte) ([]byte, error) {
	v, ok := mediaClients.Load(instanceID)
	if !ok {
		return nil, errNotConnected
	}
	c := v.(*whatsmeow.Client)
	if !c.IsConnected() || !c.IsLoggedIn() {
		return nil, errNotConnected
	}
	return refetchMediaPayload(ctx, c, w.config, payload)
}

// pickMedia segue a mesma ordem do tratador: a mídia da mensagem, depois a da mensagem filha.
func pickMedia(m *waE2E.Message) (whatsmeow.DownloadableMessage, bool) {
	try := func(m *waE2E.Message) (whatsmeow.DownloadableMessage, bool) {
		switch {
		case m == nil:
			return nil, false
		case m.GetImageMessage() != nil:
			return m.GetImageMessage(), false
		case m.GetAudioMessage() != nil:
			return m.GetAudioMessage(), false
		case m.GetDocumentMessage() != nil:
			return m.GetDocumentMessage(), false
		case m.GetVideoMessage() != nil:
			return m.GetVideoMessage(), false
		case m.GetStickerMessage() != nil:
			return m.GetStickerMessage(), true
		}
		return nil, false
	}
	if d, st := try(m); d != nil {
		return d, st
	}
	if child := m.GetAssociatedChildMessage(); child != nil {
		return try(child.GetMessage())
	}
	return nil, false
}

func refetchMediaPayload(ctx context.Context, dl mediaDownloader, cfg *config.Config, payload []byte) ([]byte, error) {
	var root map[string]any
	if err := json.Unmarshal(payload, &root); err != nil {
		return nil, fmt.Errorf("%w: payload: %v", outbox.ErrMediaGone, err)
	}
	data, _ := root["data"].(map[string]any)
	msgMap, _ := data["Message"].(map[string]any)
	if msgMap == nil {
		return nil, fmt.Errorf("%w: no message", outbox.ErrMediaGone)
	}
	raw, err := json.Marshal(msgMap)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", outbox.ErrMediaGone, err)
	}
	var msg waE2E.Message
	if err := json.Unmarshal(raw, &msg); err != nil {
		return nil, fmt.Errorf("%w: message: %v", outbox.ErrMediaGone, err)
	}
	target, sticker := pickMedia(&msg)
	if target == nil {
		return nil, fmt.Errorf("%w: no downloadable media", outbox.ErrMediaGone)
	}
	dctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	file, err := dl.Download(dctx, target)
	if err != nil {
		if errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith403) || errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) ||
			errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410) || errors.Is(err, whatsmeow.ErrNoURLPresent) ||
			errors.Is(err, whatsmeow.ErrInvalidMediaHMAC) || errors.Is(err, whatsmeow.ErrInvalidMediaSHA256) ||
			errors.Is(err, whatsmeow.ErrInvalidMediaEncSHA256) || errors.Is(err, whatsmeow.ErrFileLengthMismatch) {
			return nil, fmt.Errorf("%w: %v", outbox.ErrMediaGone, err)
		}
		return nil, err // rede, sem conexão de mídia: tentar depois
	}
	if sticker { // como o tratador: figurinha vira PNG quando dá
		if img, derr := webp.Decode(bytes.NewReader(file)); derr == nil {
			var buf bytes.Buffer
			if png.Encode(&buf, img) == nil {
				file = buf.Bytes()
			}
		}
	}
	if MediaTooLarge(cfg, len(file)) {
		return nil, fmt.Errorf("%w: above WEBHOOK_FILES_MAX_MB", outbox.ErrMediaGone)
	}
	msgMap["base64"] = base64.StdEncoding.EncodeToString(file)
	delete(root, "mediaOmitted")
	return json.Marshal(root)
}
