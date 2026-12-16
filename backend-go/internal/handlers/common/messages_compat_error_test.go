package common

import (
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/BenedictKing/ccx/internal/messagescompat"
	"github.com/gin-gonic/gin"
)

func TestHandleMessagesCompatErrorReturnsInvalidRequest(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	err := &messagescompat.Error{Code: "thinking_not_disableable", Message: "cannot disable"}
	if !handleMessagesCompatError(c, err) {
		t.Fatal("expected compatibility error handled")
	}
	if w.Code != 400 {
		t.Fatalf("status=%d, want 400", w.Code)
	}
	if got := w.Body.String(); got == "" || !containsCompatTest(got, "thinking_not_disableable") {
		t.Fatalf("body=%s", got)
	}
}

func TestHandleMessagesCompatErrorIgnoresOtherError(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	if handleMessagesCompatError(c, errors.New("upstream")) {
		t.Fatal("ordinary errors must not be handled")
	}
	if w.Code != 200 {
		t.Fatalf("status=%d, want untouched recorder", w.Code)
	}
}

func containsCompatTest(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
