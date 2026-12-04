package server_handler

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func TestHealthSoNumerosDoProcesso(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/server/health", nil)
	NewServerHandler().Health(c)
	if w.Code != 200 {
		t.Fatalf("status %d", w.Code)
	}
	var h HealthResponse
	if err := json.Unmarshal(w.Body.Bytes(), &h); err != nil {
		t.Fatal(err)
	}
	if h.Status != "ok" || h.StartedAt == "" || h.Memory.SysMB <= 0 || h.Goroutines <= 0 {
		t.Fatalf("resposta incompleta: %+v", h)
	}
	for _, proibido := range []string{"token", "apikey", "@s.whatsapp.net", "password"} {
		if strings.Contains(strings.ToLower(w.Body.String()), proibido) {
			t.Fatalf("health não pode levar %q: %s", proibido, w.Body.String())
		}
	}
}

func TestHealthUptimeCresce(t *testing.T) {
	a := BuildHealth(startedAt.Add(10 * time.Second))
	b := BuildHealth(startedAt.Add(70 * time.Second))
	if a.UptimeSec != 10 || b.UptimeSec != 70 {
		t.Fatalf("uptime %d / %d", a.UptimeSec, b.UptimeSec)
	}
}
