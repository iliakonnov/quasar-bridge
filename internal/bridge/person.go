package bridge

import (
	"strings"
	"sync"
	"time"

	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
)

const (
	maxPersonEntries = 64
	personTTL        = 2 * time.Minute
)

type personEntry struct {
	personID string
	at       time.Time
}

type personStore struct {
	mu      sync.Mutex
	entries map[string]personEntry
}

func (s *personStore) record(personID string, keys ...string) {
	personID = strings.TrimSpace(personID)
	if personID == "" {
		return
	}
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = map[string]personEntry{}
	}
	for k, v := range s.entries {
		if now.Sub(v.at) > personTTL {
			delete(s.entries, k)
		}
	}
	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if len(s.entries) >= maxPersonEntries {
			var oldestKey string
			var oldestTime time.Time
			for k, v := range s.entries {
				if oldestKey == "" || v.at.Before(oldestTime) {
					oldestKey, oldestTime = k, v.at
				}
			}
			if oldestKey != "" {
				delete(s.entries, oldestKey)
			}
		}
		s.entries[key] = personEntry{personID: personID, at: now}
	}
}

func (s *personStore) lookup(keys ...string) string {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range keys {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		if entry, ok := s.entries[key]; ok && now.Sub(entry.at) <= personTTL {
			return entry.personID
		}
	}
	return ""
}

// extractPersonID returns the first non-empty EnrollmentHeaders.Headers[].PersonId
// from a MatchedUser or VoiceInput request.
func extractPersonID(req *request.TAliceRequestProto) string {
	if req == nil {
		return ""
	}
	for _, header := range req.GetEnrollmentHeaders().GetHeaders() {
		if id := strings.TrimSpace(header.GetPersonId()); id != "" {
			return id
		}
	}
	return ""
}
