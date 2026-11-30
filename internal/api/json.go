package api

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
)

// DecodeJSON accepts one bounded JSON value and rejects unknown fields.
func DecodeJSON(w http.ResponseWriter, r *http.Request, limit int64, dst any) (int, string) {
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		return http.StatusUnsupportedMediaType, "Content-Type must be application/json"
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return decodeError(err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return decodeError(err)
	}
	return 0, ""
}

func decodeError(err error) (int, string) {
	var oversized *http.MaxBytesError
	if errors.As(err, &oversized) {
		return http.StatusRequestEntityTooLarge, "Request body exceeds the size limit"
	}
	return http.StatusBadRequest, "Request must contain one valid JSON object"
}
