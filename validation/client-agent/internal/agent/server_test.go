package agent

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	agentconfig "github.com/vkviyu/lyune-gateway/validation/client-agent/internal/config"
)

func TestHTTPMethodAndBodyContract(t *testing.T) {
	const origin = "http://localhost:5173"
	handler := New(agentconfig.Config{AllowedOrigins: []string{origin}}).Handler()
	check := func(method, path, body string, want int, message string) {
		t.Helper()
		request := httptest.NewRequest(method, "/api/"+path, strings.NewReader(body))
		request.Header.Set("Origin", origin)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != want || recorder.Header().Get("Access-Control-Allow-Origin") != origin {
			t.Fatalf("%s %s: got %d %v %s, want %d", method, path, recorder.Code, recorder.Header(), recorder.Body, want)
		}
		if want == http.StatusNoContent {
			return
		}
		var reply struct{ Error string }
		if err := json.Unmarshal(recorder.Body.Bytes(), &reply); err != nil || !strings.Contains(reply.Error, message) {
			t.Fatalf("%s %s: got %s, want JSON with %q", method, path, recorder.Body, message)
		}
	}

	for _, path := range []string{"status", "im/status", "im/events"} {
		check("HEAD", path, "", 405, "method not allowed")
		check("POST", path, "", 405, "method not allowed")
	}
	for _, path := range []string{"connect", "exchange", "im/auth", "im/command", "im/exchange", "im/logout", "im/violate-server-stream"} {
		check("GET", path, "", 405, "method not allowed")
		check("POST", path, "{", 400, "invalid JSON")
		check("POST", path, "null", 400, "invalid JSON")
		check("POST", path, `{"unknown":true}`, 400, "unknown field")
	}
	check("POST", "im/logout", `{"session_id":"`+strings.Repeat("a", 1<<20)+`"}`, 400, "invalid JSON")
	check("GET", "disconnect", "", 405, "method not allowed")
	check("POST", "disconnect", "", 200, "")
	check("GET", "status", "", 200, "")
	check("OPTIONS", "im/auth", "", 204, "")
	check("POST", "health", "", 200, "")
	check("POST", "im/logout", `{"session_id":"missing"}`, 200, "")

	// Validate exchange parameters before looking up either kind of connection.
	for _, path := range []string{"exchange", "im/exchange"} {
		check("POST", path, `{"parallel":129}`, 400, "parallel")
	}
	check("POST", "exchange", `{"session_id":"missing"}`, 400, "unknown field")
	check("POST", "exchange", "{} {}", 400, "invalid JSON")
	check("POST", "exchange", "{}junk", 400, "invalid JSON")
	atLimit := "{}" + strings.Repeat(" ", (1<<20)-2)
	check("POST", "exchange", atLimit+" ", 400, "invalid JSON")
	check("POST", "exchange", atLimit, 409, "not connected")
	check("POST", "im/exchange", "{}", 404, "session_id is required")
	check("POST", "im/exchange", `{"session_id":"missing"}`, 404, "IM session not found")
}
