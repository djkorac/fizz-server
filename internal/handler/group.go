package handler

import (
	"errors"
	"log/slog"
	"net/http"

	"fizz-server/internal/auth"
	"fizz-server/internal/group"
	"fizz-server/internal/httputil"
	"fizz-server/internal/hub"
	"fizz-server/internal/store"

	"github.com/go-chi/chi/v5"
)

type GroupHandler struct {
	store  *store.Store
	hub    *hub.Hub
	logger *slog.Logger
}

func NewGroupHandler(s *store.Store, h *hub.Hub, logger *slog.Logger) *GroupHandler {
	return &GroupHandler{store: s, hub: h, logger: logger}
}

func (h *GroupHandler) Create(w http.ResponseWriter, r *http.Request) {
	userHash := auth.UserHashFromContext(r.Context())

	groupID, oldGroupID, err := h.store.CreateGroup(r.Context(), userHash)
	if err != nil {
		h.logger.Error("error creating group", "user", userHash[:8], "error", err)
		httputil.WriteJSONError(w, "internal error", http.StatusInternalServerError)
		return
	}

	if oldGroupID != "" {
		h.hub.CloseUser(userHash, oldGroupID)
	}

	httputil.WriteJSON(w, map[string]string{"group_id": groupID}, http.StatusCreated)
}

func (h *GroupHandler) Join(w http.ResponseWriter, r *http.Request) {
	userHash := auth.UserHashFromContext(r.Context())
	groupID := chi.URLParam(r, "id")

	if !group.ValidateGroupID(groupID) {
		httputil.WriteJSONError(w, "invalid group id", http.StatusBadRequest)
		return
	}

	oldGroupID, err := h.store.JoinGroup(r.Context(), userHash, groupID)
	if err != nil {
		if errors.Is(err, store.ErrGroupNotFound) {
			httputil.WriteJSONError(w, "group not found", http.StatusNotFound)
			return
		}
		if errors.Is(err, store.ErrGroupFull) {
			httputil.WriteJSONError(w, "group is full", http.StatusConflict)
			return
		}
		h.logger.Error("error joining group", "user", userHash[:8], "group", groupID, "error", err)
		httputil.WriteJSONError(w, "internal error", http.StatusInternalServerError)
		return
	}

	if oldGroupID != "" {
		h.hub.CloseUser(userHash, oldGroupID)
	}

	w.WriteHeader(http.StatusNoContent)
}

func (h *GroupHandler) Leave(w http.ResponseWriter, r *http.Request) {
	userHash := auth.UserHashFromContext(r.Context())

	groupID, err := h.store.LeaveGroup(r.Context(), userHash)
	if err != nil {
		if errors.Is(err, store.ErrNotInGroup) {
			httputil.WriteJSONError(w, "not in a group", http.StatusBadRequest)
			return
		}
		h.logger.Error("error leaving group", "user", userHash[:8], "error", err)
		httputil.WriteJSONError(w, "internal error", http.StatusInternalServerError)
		return
	}

	h.hub.CloseUser(userHash, groupID)

	w.WriteHeader(http.StatusNoContent)
}
