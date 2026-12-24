package common

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
)

// ErrRequestModelMismatch marks a constrained outbound request whose wire model
// differs from the expected model or cannot be determined unambiguously.
var ErrRequestModelMismatch = errors.New("outbound request model mismatch")

type requestModelConstraintKey struct{}

// ContextWithRequestModelConstraint binds the exact target for one physical
// upstream attempt. An empty target is invalid; omit binding to opt out.
func ContextWithRequestModelConstraint(ctx context.Context, expectedModel string) context.Context {
	return context.WithValue(ctx, requestModelConstraintKey{}, expectedModel)
}

// WithRequestModelConstraint returns a request with the attempt's target bound.
func WithRequestModelConstraint(req *http.Request, expectedModel string) *http.Request {
	return req.WithContext(ContextWithRequestModelConstraint(req.Context(), expectedModel))
}

// ValidateRequestModelConstraint checks the final URL or actual outbound body.
// An existing GetBody is rebound to the inspected bytes for redirects and retries.
func ValidateRequestModelConstraint(req *http.Request) error {
	expected, bound := req.Context().Value(requestModelConstraintKey{}).(string)
	if !bound {
		return nil
	}
	if expected == "" {
		return fmt.Errorf("%w: empty expected model", ErrRequestModelMismatch)
	}
	if req.URL == nil || req.URL.Opaque != "" {
		return fmt.Errorf("%w: invalid request URL", ErrRequestModelMismatch)
	}
	if actual, ok := geminiWireModel(req.URL); ok {
		return checkWireModel(expected, actual)
	}

	var mediaType string
	var params map[string]string
	if contentType := req.Header.Get("Content-Type"); contentType != "" {
		var err error
		mediaType, params, err = mime.ParseMediaType(contentType)
		if err != nil {
			return fmt.Errorf("%w: invalid Content-Type", ErrRequestModelMismatch)
		}
	}
	if mediaType != "" && mediaType != "multipart/form-data" && mediaType != "application/json" && !strings.HasSuffix(mediaType, "+json") {
		return fmt.Errorf("%w: unsupported request Content-Type", ErrRequestModelMismatch)
	}
	if encoding := req.Header.Get("Content-Encoding"); encoding != "" && !strings.EqualFold(encoding, "identity") {
		return fmt.Errorf("%w: unsupported request Content-Encoding", ErrRequestModelMismatch)
	}
	body, err := requestModelBody(req)
	if err != nil {
		return err
	}
	defer body.Close()
	if mediaType == "multipart/form-data" {
		return validateMultipartWireModel(body, params["boundary"], expected)
	}
	actual, err := jsonWireModel(body)
	if err != nil {
		return fmt.Errorf("%w: %s", ErrRequestModelMismatch, err)
	}
	return checkWireModel(expected, actual)
}

func checkWireModel(expected, actual string) error {
	if actual == "" {
		return fmt.Errorf("%w: missing wire model (expected %q)", ErrRequestModelMismatch, expected)
	}
	if actual != expected {
		return fmt.Errorf("%w: expected %q, got %q", ErrRequestModelMismatch, expected, actual)
	}
	return nil
}

// Check the last two path segments, then decode the model/action segment once.
// In particular, an escaped slash in a model ID is data, not a route separator.
func geminiWireModel(u *url.URL) (string, bool) {
	path := u.EscapedPath()
	i := strings.LastIndexByte(path, '/')
	if i < 0 {
		return "", false
	}
	path, segment := path[:i], path[i+1:]
	collection, err := url.PathUnescape(path[strings.LastIndexByte(path, '/')+1:])
	if err != nil || collection != "models" {
		return "", false
	}
	segment, err = url.PathUnescape(segment)
	if err != nil {
		return "", false
	}
	for _, suffix := range [...]string{":generateContent", ":streamGenerateContent"} {
		if model, ok := strings.CutSuffix(segment, suffix); ok {
			return model, true
		}
	}
	return "", false
}

type bufferedModelBody struct {
	*bytes.Reader
	closer io.Closer
}

func (b *bufferedModelBody) Close() error {
	if b.closer != nil {
		return b.closer.Close()
	}
	return nil
}

func requestModelBody(req *http.Request) (io.ReadCloser, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return nil, fmt.Errorf("%w: missing request body", ErrRequestModelMismatch)
	}
	buffered, ok := req.Body.(*bufferedModelBody)
	if !ok {
		// Inspect Body itself, since GetBody may be stale. Keep the original
		// closer owned by the live body, including on read or validation errors.
		original := req.Body
		data, err := io.ReadAll(original)
		if err != nil {
			req.Body = struct {
				io.Reader
				io.Closer
			}{io.MultiReader(bytes.NewReader(data), original), original}
			return nil, fmt.Errorf("%w: cannot read request body", ErrRequestModelMismatch)
		}
		buffered = &bufferedModelBody{Reader: bytes.NewReader(data), closer: original}
		req.Body = buffered
	}

	// Copy only the reader cursor. Revalidation and redirect bodies share the
	// immutable bytes, and replacing req.Body forces a fresh read above.
	verified := *buffered.Reader
	if req.GetBody != nil {
		req.GetBody = func() (io.ReadCloser, error) {
			clone := verified
			return &bufferedModelBody{Reader: &clone}, nil
		}
	}
	validation := verified
	return io.NopCloser(&validation), nil
}

type discardModelJSON struct{}

func (*discardModelJSON) UnmarshalJSON([]byte) error { return nil }

func jsonWireModel(body io.Reader) (string, error) {
	decoder := json.NewDecoder(body)
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return "", errors.New("expected a JSON object")
	}
	var model *string
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return "", errors.New("invalid JSON object key")
		}
		if strings.EqualFold(key.(string), "model") {
			if key != "model" || model != nil {
				return "", errors.New("ambiguous JSON model field")
			}
			if err := decoder.Decode(&model); err != nil || model == nil {
				return "", errors.New("JSON model field must be a string")
			}
		} else if err := decoder.Decode(&discardModelJSON{}); err != nil {
			return "", errors.New("invalid JSON body")
		}
	}
	if token, err := decoder.Token(); err != nil || token != json.Delim('}') {
		return "", errors.New("invalid JSON object end")
	}
	if _, err := decoder.Token(); err != io.EOF {
		return "", errors.New("trailing data after JSON object")
	}
	if model == nil {
		return "", nil
	}
	return *model, nil
}

func validateMultipartWireModel(body io.Reader, boundary, expected string) error {
	reader := multipart.NewReader(body, boundary)
	var found bool
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			if !found {
				return checkWireModel(expected, "")
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("%w: invalid multipart body", ErrRequestModelMismatch)
		}
		if part.FormName() != "model" {
			if _, err := io.Copy(io.Discard, part); err != nil {
				return fmt.Errorf("%w: invalid multipart part", ErrRequestModelMismatch)
			}
			continue
		}
		if found || part.FileName() != "" {
			return fmt.Errorf("%w: ambiguous multipart model field", ErrRequestModelMismatch)
		}
		model, err := io.ReadAll(io.LimitReader(part, int64(len(expected))+1))
		if err != nil {
			return fmt.Errorf("%w: invalid multipart model field", ErrRequestModelMismatch)
		}
		if len(model) > len(expected) {
			return fmt.Errorf("%w: multipart model longer than expected", ErrRequestModelMismatch)
		}
		if err := checkWireModel(expected, string(model)); err != nil {
			return err
		}
		found = true
	}
}
