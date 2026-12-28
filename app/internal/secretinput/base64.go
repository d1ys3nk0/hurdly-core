// Package secretinput decodes bounded, single-line secret inputs without exposing their values.
package secretinput

import (
	"encoding/base64"
	"errors"
	"strings"
)

func DecodeBase64(value string, limit int) ([]byte, error) {
	if value == "" || len(value) > base64.StdEncoding.EncodedLen(limit) || strings.ContainsAny(value, "\r\n") {
		return nil, errors.New("invalid Base64 secret")
	}
	data, err := base64.StdEncoding.Strict().DecodeString(value)
	if err != nil || len(data) > limit {
		return nil, errors.New("invalid Base64 secret")
	}
	return data, nil
}
