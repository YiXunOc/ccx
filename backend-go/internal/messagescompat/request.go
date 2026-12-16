package messagescompat

import (
	"bytes"
	"io"
	"net/http"
)

// ApplyToRequest normalizes a final Messages HTTP request and keeps body replayable.
func ApplyToRequest(req *http.Request, cap Capability, decision Decision) (Result, *Error) {
	if req == nil || req.Body == nil {
		return Result{}, nil
	}
	var body []byte
	var err error
	if req.GetBody != nil {
		var replay io.ReadCloser
		replay, err = req.GetBody()
		if err == nil {
			body, err = io.ReadAll(replay)
			_ = replay.Close()
		}
	} else {
		body, err = io.ReadAll(req.Body)
	}
	if err != nil {
		return Result{}, reject("messages_body_read_failed", "failed to read Messages request body")
	}
	result, compatErr := NormalizeThinking(body, cap, decision)
	if compatErr != nil {
		return result, compatErr
	}
	if !result.Changed {
		req.Body = io.NopCloser(bytes.NewReader(body))
		return result, nil
	}
	req.Body = io.NopCloser(bytes.NewReader(result.Body))
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(result.Body)), nil }
	req.ContentLength = int64(len(result.Body))
	return result, nil
}
