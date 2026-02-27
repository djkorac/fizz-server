package handler

import (
	"errors"
	"log/slog"
	"net/http"

	"fizz-server/internal/auth"
	"fizz-server/internal/httputil"
	"fizz-server/internal/store"
)

type AuthHandler struct {
	store  *store.Store
	logger *slog.Logger
}

func NewAuthHandler(s *store.Store, logger *slog.Logger) *AuthHandler {
	return &AuthHandler{store: s, logger: logger}
}

func (h *AuthHandler) Register(w http.ResponseWriter, r *http.Request) {
	const maxRetries = 10
	for i := range maxRetries {
		token, err := auth.GenerateToken()
		if err != nil {
			h.logger.Error("error generating token", "error", err)
			httputil.WriteJSONError(w, "internal error", http.StatusInternalServerError)
			return
		}

		hash := auth.HashToken(token)
		err = h.store.CreateUser(r.Context(), hash)
		if errors.Is(err, store.ErrUserExists) {
			h.logger.Warn("token collision", "attempt", i+1)
			continue
		}
		if err != nil {
			h.logger.Error("error creating user", "error", err)
			httputil.WriteJSONError(w, "internal error", http.StatusInternalServerError)
			return
		}

		httputil.WriteJSON(w, map[string]string{"token": token}, http.StatusCreated)
		return
	}
	h.logger.Error("failed to generate unique token", "retries", maxRetries)
	httputil.WriteJSONError(w, "internal error", http.StatusInternalServerError)
}

func (h *AuthHandler) Validate(w http.ResponseWriter, r *http.Request) {
	user := auth.UserFromContext(r.Context())
	httputil.WriteJSON(w, map[string]string{"group_id": user.GroupID}, http.StatusOK)
}
