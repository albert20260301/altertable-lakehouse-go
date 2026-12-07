package altertable

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestQueryLogTopLevelProgress(t *testing.T) {
	for _, running := range []bool{false, true} {
		t.Run(map[bool]string{false: "finished", true: "running"}[running], func(t *testing.T) {
			payload := `{"uuid":"q","start_time":"2026-12-07T07:00:00Z","end_time":null,"duration_ms":null,"query":"select 1","session_id":"s","client_interface":"HTTP","error":null,"stats":null,"visible":true,"threads":32,"fingerprint":9223372036854775807,"session_catalog":"lake","session_schema":"main"`
			if running {
				payload += `,"percentage":0,"rows_processed":0,"total_rows":99997499`
			}
			payload += `}`
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/query/q" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, payload)
			}))
			defer server.Close()
			result, err := newTestClient(t, server.URL).GetQuery(context.Background(), "q")
			if err != nil {
				t.Fatal(err)
			}
			if (result.Progress != nil) != running {
				t.Fatalf("progress presence: %+v", result)
			}
			if running && (result.Progress.Percentage != 0 || result.Progress.RowsProcessed != 0 || result.Progress.TotalRows != 99997499) {
				t.Fatalf("lost progress: %+v", result.Progress)
			}
			encoded, err := json.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(encoded, &fields); err != nil {
				t.Fatal(err)
			}
			if _, ok := fields["progress"]; ok {
				t.Fatalf("nested progress: %s", encoded)
			}
			if _, ok := fields["percentage"]; ok != running {
				t.Fatalf("progress fields: %s", encoded)
			}
			for _, key := range []string{"threads", "fingerprint", "session_catalog", "session_schema"} {
				if string(fields[key]) != map[string]string{"threads": "32", "fingerprint": "9223372036854775807", "session_catalog": `"lake"`, "session_schema": `"main"`}[key] {
					t.Fatalf("lost %s: %s", key, encoded)
				}
			}
			if result.Stats != nil {
				t.Fatal("null stats must stay nil")
			}
		})
	}
}

func TestCancelQueryWithoutSession(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodDelete || r.URL.Path != "/query/q" {
				t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			}
			expected := ""
			if legacy {
				expected = "session_id=s"
			}
			if r.URL.RawQuery != expected {
				t.Errorf("query=%q, want %q", r.URL.RawQuery, expected)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"cancelled":true,"message":"cancelled"}`)
		}))
		client := newTestClient(t, server.URL)
		var result *CancelQueryResponse
		var err error
		if legacy {
			result, err = client.CancelQuery(context.Background(), "q", "s")
		} else {
			result, err = client.CancelQuery(context.Background(), "q")
		}
		server.Close()
		if err != nil || !result.Cancelled {
			t.Fatalf("cancel: %+v %v", result, err)
		}
	}
}

func TestQueryLogNullableMetadata(t *testing.T) {
	var result QueryLogResponse
	if err := json.Unmarshal([]byte(`{"client_interface":"HTTP","threads":0,"stats":null,"fingerprint":null,"session_catalog":null,"session_schema":null}`), &result); err != nil {
		t.Fatal(err)
	}
	if result.ClientInterface != SessionKindHTTP || result.Progress != nil || result.Stats != nil || result.Fingerprint != nil || result.SessionCatalog != nil || result.SessionSchema != nil {
		t.Fatalf("unexpected metadata: %+v", result)
	}
}

func TestCancelQueryRejectsMultipleLegacySessions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("invalid call reached transport") }))
	defer server.Close()
	_, err := newTestClient(t, server.URL).CancelQuery(context.Background(), "q", "s", "extra")
	var configurationError *ConfigurationError
	if !errors.As(err, &configurationError) {
		t.Fatalf("expected configuration error, got %v", err)
	}
}
