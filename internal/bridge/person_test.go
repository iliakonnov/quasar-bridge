package bridge

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	enrollment "github.com/skrashevich/quasar-go-genproto/proto/alice/megamind/protos/guest/enrollment_headers"
	request "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/alice_request"
	header "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/events/common/event_header"
	client "github.com/skrashevich/quasar-go-genproto/proto/alice/protos/api/alicekit/protocol/client"

	"github.com/skrashevich/quasar-bridge/internal/llm"
	"github.com/skrashevich/quasar-bridge/internal/memory"
	"github.com/skrashevich/quasar-bridge/internal/wire"
)

type personTestCompleter func(context.Context, []llm.Message, bool) (string, error)

func (f personTestCompleter) Complete(ctx context.Context, m []llm.Message, s bool) (string, error) {
	return f(ctx, m, s)
}

func TestMatchedUserPersonIDRecallAndSave(t *testing.T) {
	const wantPerson = "PersId-9f410c41-7c3ee43-abfa7d5c-ead3eea4#OriginDeviceId-LG0000000000001357510000fe19bce9"

	var mu sync.Mutex
	var searchUser, savedUser, savedMsg string
	saved := make(chan struct{}, 1)

	memSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.UnmarshalRead(r.Body, &body)
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/search":
			searchUser, _ = body["user_id"].(string)
			_, _ = w.Write([]byte(`{"results":[{"id":"mem-1","memory":"Предпочитает зелёный чай"}]}`))
		case "/memories":
			savedUser, _ = body["user_id"].(string)
			if msgs, ok := body["messages"].([]any); ok && len(msgs) > 0 {
				if first, ok := msgs[0].(map[string]any); ok {
					savedMsg, _ = first["content"].(string)
				}
			}
			_, _ = w.Write([]byte(`{"results":[]}`))
			select {
			case saved <- struct{}{}:
			default:
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer memSrv.Close()

	memCfg := memory.DefaultConfig()
	memCfg.Enabled = true
	memCfg.BaseURL = memSrv.URL
	memClient := memory.New(memCfg, "")

	var gotSystemPrompt, gotUserMsg string
	var gotMessages []llm.Message
	engine := &Engine{
		LLM: personTestCompleter(func(_ context.Context, messages []llm.Message, _ bool) (string, error) {
			gotMessages = append([]llm.Message(nil), messages...)
			if len(messages) > 0 {
				gotSystemPrompt = messages[0].Content
			}
			if len(messages) > 1 {
				gotUserMsg = messages[len(messages)-1].Content
			}
			return "Завари зелёный чай.", nil
		}),
		Memory:       memClient,
		MemoryConfig: memCfg,
	}

	n := NewNative(t.Context(),
		func(context.Context, websocket.MessageType, []byte) error { return nil },
		func(context.Context, websocket.MessageType, []byte) error { return nil },
		engine,
	)
	defer n.Close()

	matchedFrame := wire.Frame{
		Prefix: []byte("AAPI"),
		Client: &client.TClientMessage{
			Message: &client.TClientMessage_Event{
				Event: &client.TClientMessage_TEvent{
					Header: &header.TEventHeader{MessageId: "matched-ev-1"},
					Event: &client.TClientMessage_TEvent_MatchedUser{
						MatchedUser: &request.TAliceRequestProto{
							Header:              &request.TAliceRequestProto_THeader{RequestId: new("req-1")},
							VoiceInputMessageId: new("voice-msg-1"),
							EnrollmentHeaders: &enrollment.TEnrollmentHeaders{
								Headers: []*enrollment.TEnrollmentHeader{
									{},
									{PersonId: wantPerson},
								},
							},
						},
					},
				},
			},
		},
	}
	raw, err := matchedFrame.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Client(t.Context(), websocket.MessageBinary, raw); err != nil {
		t.Fatal(err)
	}

	ctx := memory.WithUserLookup(t.Context(), func() string {
		return n.persons.lookup("voice-msg-1", "req-1")
	})
	res, err := engine.Fallback(ctx, "Что мне выпить?")
	if err != nil {
		t.Fatalf("fallback failed: %v", err)
	}
	if res.Answer != "Завари зелёный чай." {
		t.Fatalf("unexpected answer: %q", res.Answer)
	}
	if !strings.Contains(gotSystemPrompt, "Предпочитает зелёный чай") || !strings.Contains(gotSystemPrompt, wantPerson) {
		t.Fatalf("recalled memory or speaker missing from system prompt: %q", gotSystemPrompt)
	}
	wantTagged := "[speaker: " + wantPerson + "] Что мне выпить?"
	if gotUserMsg != wantTagged {
		t.Fatalf("LLM user message=%q, want %q", gotUserMsg, wantTagged)
	}

	select {
	case <-saved:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for async memory save")
	}

	mu.Lock()
	defer mu.Unlock()
	if searchUser != "household" {
		t.Fatalf("search user_id=%q, want household", searchUser)
	}
	if savedUser != "household" {
		t.Fatalf("saved user_id=%q, want household", savedUser)
	}
	if savedMsg != wantTagged {
		t.Fatalf("saved user message=%q, want %q", savedMsg, wantTagged)
	}

	// Second turn in the same dialogue from a different speaker must preserve
	// the first speaker's tag in dialogue history alongside the second speaker's tag.
	const secondPerson = "PersId-second-person#OriginDeviceId-LG0000000000001357510000fe19bce9"
	ctx2 := memory.WithUserLookup(t.Context(), func() string { return secondPerson })
	if _, err := engine.Fallback(ctx2, "А мне что?"); err != nil {
		t.Fatalf("second turn failed: %v", err)
	}
	if len(gotMessages) < 4 {
		t.Fatalf("expected multi-turn messages, got %d: %+v", len(gotMessages), gotMessages)
	}
	if gotMessages[1].Content != wantTagged {
		t.Fatalf("prior turn lost first speaker tag: %q", gotMessages[1].Content)
	}
	if gotMessages[3].Content != "[speaker: "+secondPerson+"] А мне что?" {
		t.Fatalf("second turn missing second speaker tag: %q", gotMessages[3].Content)
	}
}
