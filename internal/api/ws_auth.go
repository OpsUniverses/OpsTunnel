package api

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	wsTicketTTL  = 30 * time.Second
	maxWSTickets = 1024
)

var errWSTicketCapacity = errors.New("websocket_tickets_full")

type wsTicketStore struct {
	mu      sync.Mutex
	tickets map[string]time.Time
}

func (s *wsTicketStore) issue(now time.Time) (string, time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ticket, expiry := range s.tickets {
		if !now.Before(expiry) {
			delete(s.tickets, ticket)
		}
	}
	if len(s.tickets) >= maxWSTickets {
		return "", time.Time{}, errWSTicketCapacity
	}
	var bytes [32]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", time.Time{}, err
	}
	ticket := base64.RawURLEncoding.EncodeToString(bytes[:])
	expiry := now.Add(wsTicketTTL)
	if s.tickets == nil {
		s.tickets = make(map[string]time.Time)
	}
	s.tickets[ticket] = expiry
	return ticket, expiry, nil
}

func (s *wsTicketStore) consume(ticket string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	expiry, ok := s.tickets[ticket]
	delete(s.tickets, ticket)
	return ok && now.Before(expiry)
}

func (s *Server) handleWSTicket(w http.ResponseWriter, r *http.Request) {
	if !s.validBearer(r) {
		writeJSON(w, http.StatusUnauthorized, ErrorResponse{Error: "unauthorized"})
		return
	}
	ticket, expiry, err := s.tickets.issue(time.Now().UTC())
	if err != nil {
		if errors.Is(err, errWSTicketCapacity) {
			writeJSON(w, http.StatusTooManyRequests, ErrorResponse{Error: "websocket_tickets_full"})
		} else {
			writeInternalError(w)
		}
		return
	}
	writeJSON(w, http.StatusOK, struct {
		Ticket    string    `json:"ticket"`
		ExpiresAt time.Time `json:"expiresAt"`
	}{Ticket: ticket, ExpiresAt: expiry})
}

func (s *Server) authorizeWebSocket(w http.ResponseWriter, r *http.Request) bool {
	if s.webAuth == nil && s.cfg.Token == "" {
		return true
	}
	if s.validBearer(r) {
		return true
	}
	if ticket := webSocketTicket(r); ticket != "" && s.tickets.consume(ticket, time.Now()) {
		return true
	}
	if s.validSession(r) {
		if !allowedSessionOrigin(r) {
			writeJSON(w, http.StatusForbidden, ErrorResponse{Error: "forbidden_origin"})
			return false
		}
		return true
	}
	writeJSON(w, http.StatusUnauthorized, ErrorResponse{Error: "unauthorized"})
	return false
}

func webSocketTicket(r *http.Request) string {
	var ticket string
	appProtocol := false
	for _, header := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, protocol := range strings.Split(header, ",") {
			protocol = strings.TrimSpace(protocol)
			if protocol == "ops-tunnel" {
				appProtocol = true
			} else if value, ok := strings.CutPrefix(protocol, "ticket."); ok {
				if ticket != "" || value == "" {
					return ""
				}
				ticket = value
			}
		}
	}
	if !appProtocol {
		return ""
	}
	return ticket
}

func allowedSessionOrigin(r *http.Request) bool {
	origins := r.Header.Values("Origin")
	if len(origins) == 0 {
		return true // Native/Wails clients may omit Origin.
	}
	if len(origins) != 1 {
		return false
	}
	origin, err := url.Parse(origins[0])
	if err != nil || (origin.Scheme != "http" && origin.Scheme != "https") || origin.Host == "" || origin.User != nil || origin.Path != "" || origin.RawQuery != "" || origin.Fragment != "" || origin.ForceQuery {
		return false
	}
	if strings.EqualFold(origin.Host, r.Host) {
		return true
	}
	// Vite's development origin is allowed only for a loopback API host.
	host := r.Host
	if hostname, _, err := net.SplitHostPort(host); err == nil {
		host = hostname
	}
	if !isLoopbackHost(host) || origin.Scheme != "http" || origin.Port() != "5173" {
		return false
	}
	return isLoopbackHost(origin.Hostname())
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}
