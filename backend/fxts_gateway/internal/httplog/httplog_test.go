package httplog

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

func TestDebugLogsMetadataWithoutReadingTheBody(t *testing.T) {
	var logs bytes.Buffer
	old := logger.L
	logger.L = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	defer func() { logger.L = old }()
	const marker = "opaque-test-marker"
	src := strings.NewReader(marker)
	r := httptest.NewRequest(http.MethodPost, "/orders", src)
	Wrap(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if src.Len() != len(marker) {
			t.Error("logging consumed input before the handler")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != marker {
			t.Error("body changed")
		}
	})).ServeHTTP(httptest.NewRecorder(), r)
	if strings.Contains(logs.String(), marker) || !strings.Contains(logs.String(), "/orders") {
		t.Error("expected metadata only")
	}
}
