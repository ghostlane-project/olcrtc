package bitrix24

// ai-generated: the whole file.

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

const (
	peerPrefix = "bx"
	peerDigits = 16
)

// peerName is the alias the upper layer and the logs know a member of room by.
// The service's ids are account ids, so none of them is shown; both ends
// compute the same alias, so the id the server welcomes a client with is the
// one the client sees.
func peerName(room string) func(sid string) string {
	return func(sid string) string {
		mac := hmac.New(sha256.New, []byte(room))
		_, _ = mac.Write([]byte(sid))
		return peerPrefix + hex.EncodeToString(mac.Sum(nil))[:peerDigits]
	}
}
