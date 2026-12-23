package sessions

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

const maxWebchatBodyBytes = 16 << 20

// receiveWebchat handles POST /v1/sessions/webchat exclusively on control.sock.
func (s *Service) receiveWebchat(w http.ResponseWriter, r *http.Request) {
	var req WebchatRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxWebchatBodyBytes))
	if err := dec.Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "webchat payload too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "invalid webchat json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		http.Error(w, "unexpected trailing data", http.StatusBadRequest)
		return
	}
	if err := req.normalize(s.Self.ID); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	resp, err := s.Store.ingestWebchat(r.Context(), req)
	switch {
	case errors.Is(err, errWebchatBadRequest):
		http.Error(w, err.Error(), http.StatusBadRequest)
	case errors.Is(err, errWebchatTooLarge):
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
	case errors.Is(err, errWebchatForgotten):
		http.Error(w, err.Error(), http.StatusGone)
	case err != nil:
		http.Error(w, "webchat commit failed: "+err.Error(), http.StatusInternalServerError)
	default:
		answer(w, resp, nil)
	}
}
