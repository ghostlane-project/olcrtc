package logger_test

// ai-generated: the whole file.

import (
	"bytes"
	"log"
	"os"
	"strings"
	"testing"

	authbx "github.com/openlibrecommunity/olcrtc/internal/auth/bitrix24"
	"github.com/openlibrecommunity/olcrtc/internal/logger"
)

//nolint:paralleltest // takes the process log
func TestPionLinesAreMasked(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(&out)
	logger.SetVerbose(true)
	t.Cleanup(func() {
		log.SetOutput(os.Stderr)
		logger.SetVerbose(false)
	})
	mask := func(s string) string { return authbx.MaskText(s) }
	l := logger.NewMaskedPionLoggerFactory(mask).NewLogger("ice")
	l.Debugf("adding %s and %s", "192.0.2.10:3478", "2001:db8::10")
	l.Warn("from 192.0.2.10")
	text := out.String()
	if strings.Count(text, "<addr>") != 3 || strings.Contains(text, "192.0.2.10") ||
		strings.Contains(text, "2001:db8") || !strings.Contains(text, "[ice] DEBUG: adding") {
		t.Fatalf("log = %q", text)
	}
}
