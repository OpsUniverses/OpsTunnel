package api

import (
	"context"
	"net/http"
)

type activeRequest struct {
	cancel context.CancelFunc
}

func (s *Server) trackRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithCancel(r.Context())
		request := &activeRequest{cancel: cancel}
		s.requestMu.Lock()
		if s.closing {
			s.requestMu.Unlock()
			cancel()
			writeJSON(w, http.StatusServiceUnavailable, ErrorResponse{Error: "server_shutting_down"})
			return
		}
		s.requests[request] = struct{}{}
		s.requestMu.Unlock()
		defer func() {
			cancel()
			s.requestMu.Lock()
			delete(s.requests, request)
			if s.closing && len(s.requests) == 0 {
				close(s.drained)
			}
			s.requestMu.Unlock()
		}()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
