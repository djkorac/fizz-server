package auth

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"fizz-server/internal/httputil"
	"fizz-server/internal/store"
)

type contextKey int

const (
	ctxUserHash contextKey = iota
	ctxUser
)

// UserHashFromContext returns the authenticated user's token hash.
func UserHashFromContext(ctx context.Context) string {
	v, _ := ctx.Value(ctxUserHash).(string)
	return v
}

// UserFromContext returns the authenticated user record.
func UserFromContext(ctx context.Context) store.User {
	v, _ := ctx.Value(ctxUser).(store.User)
	return v
}

// Middleware returns a chi-compatible middleware that validates Bearer tokens.
// bgCtx is used as the context for background touch goroutines; it should be
// cancelled by the caller (main) to signal them to exit, then touchWG should
// be drained to ensure they have completed before the DB is closed.
func Middleware(s *store.Store, wg *sync.WaitGroup, bgCtx context.Context, logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token := extractToken(r)
			if token == "" {
				httputil.WriteJSONError(w, "missing token", http.StatusUnauthorized)
				return
			}

			// Validate token format: must be exactly 16 ASCII digits.
			if !isValidTokenFormat(token) {
				httputil.WriteJSONError(w, "invalid token", http.StatusUnauthorized)
				return
			}

			hash := HashToken(token)
			u, err := s.GetUser(r.Context(), hash)
			if err != nil {
				if errors.Is(err, store.ErrUserNotFound) {
					httputil.WriteJSONError(w, "invalid token", http.StatusUnauthorized)
				} else {
					logger.Error("GetUser error", "error", err)
					httputil.WriteJSONError(w, "internal error", http.StatusInternalServerError)
				}
				return
			}

			// Refresh the user's TTL in the background.
			wg.Go(func() {
				if err := s.TouchUser(bgCtx, hash); err != nil {
					logger.Error("touch user failed", "error", err)
				}
			})

			// Refresh the group's TTL in the background.
			// ErrGroupNotFound is expected when the last member has just left
			// and the group key was deleted; no need to log that case.
			if u.GroupID != "" {
				wg.Go(func() {
					if err := s.TouchGroup(
						bgCtx,
						u.GroupID,
					); err != nil && !errors.Is(err, store.ErrGroupNotFound) {
						logger.Error("touch group failed", "error", err)
					}
				})
			}

			ctx := context.WithValue(r.Context(), ctxUserHash, hash)
			ctx = context.WithValue(ctx, ctxUser, u)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func extractToken(r *http.Request) string {
	if ah := r.Header.Get("Authorization"); ah != "" {
		if after, ok := strings.CutPrefix(ah, "Bearer "); ok {
			return strings.TrimSpace(after)
		}
	}
	return ""
}

// isValidTokenFormat checks that the token is exactly 16 ASCII digits.
func isValidTokenFormat(token string) bool {
	if len(token) != tokenLen {
		return false
	}
	for _, c := range token {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}
