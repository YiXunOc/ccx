package channels

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BenedictKing/ccx/internal/config"
	"github.com/BenedictKing/ccx/internal/eventbus"
	"github.com/BenedictKing/ccx/internal/keypool"
	"github.com/BenedictKing/ccx/internal/middleware"
	"github.com/gin-gonic/gin"
)

const priceTestKey = "fixture-not-an-actual-credential"

func newPriceTestManager(t *testing.T, cfg config.Config) (string, *config.ConfigManager) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path, openPriceTestManager(t, path)
}

func openPriceTestManager(t *testing.T, path string) *config.ConfigManager {
	t.Helper()
	cm, err := config.NewConfigManager(path, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cm.Close() })
	return cm
}

func priceTestRouter(cm *config.ConfigManager) *gin.Engine {
	r := gin.New()
	RegisterRoutes(r.Group("/api"), cm, nil)
	return r
}

func priceTestRequest(r *gin.Engine, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, "/api"+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func priceTestItem(uid, hash, fields string) string {
	return fmt.Sprintf(`{"channelUid":%q,"keyHash":%q%s}`, uid, hash, fields)
}

func priceTestBatch(r *gin.Engine, items ...string) *httptest.ResponseRecorder {
	return priceTestRequest(r, "PUT", "/channel-key-relative-prices", `{"items":[`+strings.Join(items, `, `)+`]}`)
}

func priceTestRow(t *testing.T, r *gin.Engine, uid, hash string) map[string]json.RawMessage {
	t.Helper()
	w := priceTestRequest(r, "GET", "/channels", "")
	if w.Code != 200 {
		t.Fatalf("GET channels status = %d", w.Code)
	}
	if strings.Contains(w.Body.String(), priceTestKey) {
		t.Fatal("credential leaked in GET")
	}
	var res struct {
		Channels []struct {
			UID  string                       `json:"channelUid"`
			Keys []map[string]json.RawMessage `json:"keys"`
		} `json:"channels"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	for _, ch := range res.Channels {
		for _, row := range ch.Keys {
			var physicalUID string
			_ = json.Unmarshal(row["channelUid"], &physicalUID)
			if physicalUID == "" {
				physicalUID = ch.UID
			}
			if physicalUID == uid && string(row["keyHash"]) == fmt.Sprintf("%q", hash) {
				return row
			}
		}
	}
	t.Fatal("physical channel/key row not found")
	return nil
}

func TestChannelKeyRelativePriceRoundTrip(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{{BaseURL: "https://example.test", APIKeys: []string{priceTestKey}}}})
	uid := cm.GetConfig().Upstream[0].ChannelUID
	hash := config.ChannelKeyHash(priceTestKey)
	r := priceTestRouter(cm)
	w := priceTestBatch(r, priceTestItem(uid, hash, `,"relativePrice":0,"previousRelativePrice":null`))
	if w.Code != 200 || w.Body.String() != `{"updated":1}` {
		t.Fatalf("write = %d %s", w.Code, w.Body.String())
	}
	if got := string(priceTestRow(t, r, uid, hash)["relativePrice"]); got != "0" {
		t.Fatalf("GET price = %q", got)
	}
	up := cm.GetConfig().Upstream[0]
	if keypool.HasEffectiveConfig(&up) || up.APIKeyConfigs[0].KeyUID != "" {
		t.Fatal("price alone must not opt a raw key into legacy Keypool or mint a KeyUID")
	}
	if err := cm.Close(); err != nil {
		t.Fatal(err)
	}
	cm = openPriceTestManager(t, path)
	r = priceTestRouter(cm)
	if got := string(priceTestRow(t, r, uid, hash)["relativePrice"]); got != "0" {
		t.Fatalf("reloaded price = %q", got)
	}
	w = priceTestBatch(r, priceTestItem(uid, hash, `,"relativePrice":null,"previousRelativePrice":0`))
	if w.Code != 200 {
		t.Fatalf("clear = %d %s", w.Code, w.Body.String())
	}
	if got := priceTestRow(t, r, uid, hash)["relativePrice"]; got != nil {
		t.Fatalf("cleared price was projected: %s", got)
	}
	if err := cm.Close(); err != nil {
		t.Fatal(err)
	}
	if got := priceTestRow(t, priceTestRouter(openPriceTestManager(t, path)), uid, hash)["relativePrice"]; got != nil {
		t.Fatalf("cleared price was reloaded: %s", got)
	}
}
func TestChannelKeyRelativePriceBatchRejectsInvalidOrStaleWithoutChanges(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{{BaseURL: "https://example.test", APIKeys: []string{priceTestKey, "second-key"}, HistoricalAPIKeys: []string{"historical-key"}}}})
	r := priceTestRouter(cm)
	uid := cm.GetConfig().Upstream[0].ChannelUID
	first, second := config.ChannelKeyHash(priceTestKey), config.ChannelKeyHash("second-key")
	if w := priceTestBatch(r, priceTestItem(uid, first, `,"relativePrice":1`), priceTestItem(uid, second, `,"relativePrice":0`)); w.Code != 200 || w.Body.String() != `{"updated":2}` {
		t.Fatalf("initial: %d %s", w.Code, w.Body.String())
	}
	baseline, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	firstEdit := priceTestItem(uid, first, `,"relativePrice":9,"previousRelativePrice":1`)
	for _, tt := range []struct {
		name, item string
		status     int
	}{
		{"absent", priceTestItem(uid, second, ""), 400},
		{"negative", priceTestItem(uid, second, `,"relativePrice":-1`), 400},
		{"string", priceTestItem(uid, second, `,"relativePrice":"1"`), 400},
		{"overflow", priceTestItem(uid, second, `,"relativePrice":1e999`), 400},
		{"bad hash", priceTestItem(uid, "second-key", `,"relativePrice":2`), 400},
		{"duplicate", firstEdit, 400},
		{"null previous versus zero", priceTestItem(uid, second, `,"relativePrice":2,"previousRelativePrice":null`), 409},
		{"historical", priceTestItem(uid, config.ChannelKeyHash("historical-key"), `,"relativePrice":2`), 409},
		{"missing channel", priceTestItem("missing-channel", second, `,"relativePrice":2`), 409},
		{"missing key", priceTestItem(uid, config.ChannelKeyHash("missing-key"), `,"relativePrice":2`), 409},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if w := priceTestBatch(r, firstEdit, tt.item); w.Code != tt.status {
				t.Fatalf("got %d %s, want %d", w.Code, w.Body.String(), tt.status)
			}
			if got := string(priceTestRow(t, r, uid, first)["relativePrice"]); got != "1" {
				t.Fatalf("partial live write: %q", got)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(baseline, after) {
				t.Fatalf("rejected batch changed persisted config: %v", err)
			}
		})
	}
	if w := priceTestRequest(r, "PUT", "/channel-key-relative-prices", `{"items":[`+firstEdit+`]} {}`); w.Code != 400 {
		t.Fatalf("trailing JSON accepted: %d", w.Code)
	}
}

func TestChannelKeyRelativePriceAuthAndSinglePublish(t *testing.T) {
	gin.SetMode(gin.TestMode)
	_, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{{BaseURL: "https://example.test", APIKeys: []string{priceTestKey, "second-key"}}}})
	uid := cm.GetConfig().Upstream[0].ChannelUID
	items := priceTestItem(uid, config.ChannelKeyHash(priceTestKey), `,"relativePrice":1`) + "," + priceTestItem(uid, config.ChannelKeyHash("second-key"), `,"relativePrice":2`)
	r := gin.New()
	r.Use(middleware.WebAuthMiddleware(&config.EnvConfig{EnableWebUI: true, AdminAccessKey: "fixture-admin"}, cm))
	RegisterRoutes(r.Group("/api"), cm, nil)
	if w := priceTestBatch(r, items); w.Code != 401 {
		t.Fatalf("unauthenticated write = %d", w.Code)
	}
	changes := make(chan config.Config, 2)
	cm.RegisterOnConfigChange(func(c config.Config) { changes <- c })
	req := httptest.NewRequest("PUT", "/api/channel-key-relative-prices", strings.NewReader(`{"items":[`+items+`]}`))
	req.Header.Set("x-api-key", "fixture-admin")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("authenticated write = %d %s", w.Code, w.Body.String())
	}
	select {
	case cfg := <-changes:
		keys := cfg.Upstream[0].APIKeyConfigs
		if len(keys) != 2 || keys[0].RelativePrice == nil || *keys[0].RelativePrice != 1 || keys[1].RelativePrice == nil || *keys[1].RelativePrice != 2 {
			t.Fatal("callback did not get whole batch")
		}
	case <-time.After(time.Second):
		t.Fatal("no config change callback")
	}
	select {
	case <-changes:
		t.Fatal("second config change callback")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestChannelKeyRelativePriceSharedAcrossProtocols(t *testing.T) {
	gin.SetMode(gin.TestMode)
	up := config.UpstreamConfig{AccountUID: "shared-account", BaseURL: "https://example.test", APIKeys: []string{priceTestKey}}
	_, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{up}, ChatUpstream: []config.UpstreamConfig{up}})
	cfg := cm.GetConfig()
	first, second := cfg.Upstream[0].ChannelUID, cfg.ChatUpstream[0].ChannelUID
	if cfg.Upstream[0].LogicalChannelUID != cfg.ChatUpstream[0].LogicalChannelUID {
		t.Fatal("expected actual logical siblings")
	}
	r := priceTestRouter(cm)
	hash := config.ChannelKeyHash(priceTestKey)
	if w := priceTestBatch(r, priceTestItem(second, hash, `,"relativePrice":2.5`)); w.Code != 200 {
		t.Fatalf("write = %d %s", w.Code, w.Body.String())
	}
	if row := priceTestRow(t, r, first, hash); string(row["relativePrice"]) != "2.5" {
		t.Fatal("same Key must share its price across protocols")
	}
	if row := priceTestRow(t, r, second, hash); string(row["relativePrice"]) != "2.5" {
		t.Fatal("target price missing")
	}
}

func TestChannelKeyRelativePriceConflictResolvesWithoutChangingOtherChannels(t *testing.T) {
	gin.SetMode(gin.TestMode)
	low, high, separate := 2.0, 5.0, 9.0
	fixture := func(account, url string, price *float64) config.UpstreamConfig {
		return config.UpstreamConfig{AccountUID: account, BaseURL: url, APIKeys: []string{priceTestKey}, APIKeyConfigs: []config.APIKeyConfig{{Key: priceTestKey, RelativePrice: price}}}
	}
	path, cm := newPriceTestManager(t, config.Config{
		Upstream:     []config.UpstreamConfig{fixture("shared", "https://same.example.test", &low), fixture("separate", "https://other.example.test", &separate)},
		ChatUpstream: []config.UpstreamConfig{fixture("shared", "https://same.example.test/v1", &high)},
	})
	cfg := cm.GetConfig()
	chat := cfg.ChatUpstream[0]
	hash := config.ChannelKeyHash(priceTestKey)
	r := priceTestRouter(cm)
	row := priceTestRow(t, r, chat.ChannelUID, hash)
	if string(row["relativePriceConflict"]) != "true" || string(row["relativePrice"]) != "5" {
		t.Fatal("legacy conflict must be visible without rewriting its stored value")
	}
	if cfg.Upstream[0].RelativePriceForKey(priceTestKey) != nil || chat.RelativePriceForKey(priceTestKey) != nil {
		t.Fatal("routing must ignore both conflicting values")
	}
	if lo, hi := cfg.RelativePriceBounds(); lo != 9 || hi != 9 {
		t.Fatalf("conflicts influenced normalization: %v..%v", lo, hi)
	}
	if w := priceTestBatch(r, priceTestItem(chat.ChannelUID, hash, `,"relativePrice":0,"previousRelativePrice":5`)); w.Code != 200 {
		t.Fatalf("resolve conflict: %d %s", w.Code, w.Body.String())
	}
	if err := cm.Close(); err != nil {
		t.Fatal(err)
	}
	cm = openPriceTestManager(t, path)
	cfg = cm.GetConfig()
	for _, up := range []config.UpstreamConfig{cfg.Upstream[0], cfg.ChatUpstream[0]} {
		if p := up.RelativePriceForKey(priceTestKey); p == nil || *p != 0 {
			t.Fatal("unified price did not survive reload")
		}
	}
	if p := cfg.Upstream[1].RelativePriceForKey(priceTestKey); p == nil || *p != 9 {
		t.Fatal("update leaked across logical channels")
	}
	r = priceTestRouter(cm)
	if w := priceTestBatch(r, priceTestItem(chat.ChannelUID, hash, `,"relativePrice":null,"previousRelativePrice":0`)); w.Code != 200 {
		t.Fatalf("clear: %d %s", w.Code, w.Body.String())
	}
	cfg = cm.GetConfig()
	if cfg.Upstream[0].RelativePriceForKey(priceTestKey) != nil || cfg.ChatUpstream[0].RelativePriceForKey(priceTestKey) != nil {
		t.Fatal("clear left a protocol-specific value")
	}
}

func TestChannelKeyRelativePricePauseAndBlacklist(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{{BaseURL: "https://example.test", APIKeys: []string{priceTestKey, "spare"}}}})
	uid := cm.GetConfig().Upstream[0].ChannelUID
	hash := config.ChannelKeyHash(priceTestKey)
	r := priceTestRouter(cm)
	if w := priceTestBatch(r, priceTestItem(uid, hash, `,"relativePrice":0`)); w.Code != 200 {
		t.Fatalf("write = %d %s", w.Code, w.Body.String())
	}
	if err := cm.SuspendKey("Messages", 0, priceTestKey); err != nil {
		t.Fatal(err)
	}
	if row := priceTestRow(t, r, uid, hash); string(row["relativePrice"]) != "0" || string(row["enabled"]) != "false" {
		t.Fatal("paused row lost price or disabled state")
	}
	if err := cm.ResumeKey("Messages", 0, priceTestKey); err != nil {
		t.Fatal(err)
	}
	if row := priceTestRow(t, r, uid, hash); string(row["relativePrice"]) != "0" || string(row["enabled"]) != "true" {
		t.Fatal("resumed row lost price or active state")
	}
	if err := cm.BlacklistKey("Messages", 0, priceTestKey, "permission_error", ""); err != nil {
		t.Fatal(err)
	}
	if w := priceTestBatch(r, priceTestItem(uid, hash, `,"relativePrice":2`)); w.Code != 409 {
		t.Fatalf("blacklisted row write = %d", w.Code)
	}
	if err := cm.Close(); err != nil {
		t.Fatal(err)
	}
	cm = openPriceTestManager(t, path)
	if err := cm.RestoreKey("Messages", 0, priceTestKey); err != nil {
		t.Fatal(err)
	}
	if got := string(priceTestRow(t, priceTestRouter(cm), uid, hash)["relativePrice"]); got != "0" {
		t.Fatalf("restored price = %q", got)
	}
}

func TestChannelKeyRelativePriceRemovalAndReadd(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, mode := range []string{"unified delete", "legacy delete", "legacy delete blacklisted", "full list", "logical list"} {
		t.Run(mode, func(t *testing.T) {
			path, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{{BaseURL: "https://example.test", APIKeys: []string{priceTestKey, "spare"}, APIKeyConfigs: []config.APIKeyConfig{{Key: priceTestKey, Name: "retained metadata"}}}}})
			up := cm.GetConfig().Upstream[0]
			uid := up.ChannelUID
			hash := config.ChannelKeyHash(priceTestKey)
			r := priceTestRouter(cm)
			if w := priceTestBatch(r, priceTestItem(uid, hash, `,"relativePrice":3`)); w.Code != 200 {
				t.Fatalf("write = %d %s", w.Code, w.Body.String())
			}
			switch mode {
			case "unified delete":
				if w := priceTestRequest(r, "DELETE", "/channels/"+uid+"/keys/"+hash, ""); w.Code != 200 {
					t.Fatalf("delete = %d %s", w.Code, w.Body.String())
				}
			case "legacy delete":
				if err := cm.RemoveAPIKey(0, priceTestKey); err != nil {
					t.Fatal(err)
				}
			case "legacy delete blacklisted":
				if err := cm.BlacklistKey("Messages", 0, priceTestKey, "permission_error", ""); err != nil {
					t.Fatal(err)
				}
				if err := cm.RemoveAPIKey(0, priceTestKey); err != nil {
					t.Fatal(err)
				}
			case "full list":
				if w := priceTestRequest(r, "PUT", "/channels/"+uid, `{"apiKeys":["spare"]}`); w.Code != 200 {
					t.Fatalf("replace = %d %s", w.Code, w.Body.String())
				}
			case "logical list":
				if _, err := cm.UpdateLogicalChannel(config.UpdateLogicalChannelInput{LogicalChannelUID: up.LogicalChannelUID, Protocols: []config.UpdateLogicalChannelProtocol{{Kind: "messages", APIKeys: []string{"spare"}}}}); err != nil {
					t.Fatal(err)
				}
			}
			if w := priceTestBatch(r, priceTestItem(uid, hash, `,"relativePrice":9`)); w.Code != 409 {
				t.Fatalf("removed row write = %d", w.Code)
			}
			if err := cm.Close(); err != nil {
				t.Fatal(err)
			}
			cm = openPriceTestManager(t, path)
			if err := cm.AddAPIKey(0, priceTestKey); err != nil {
				t.Fatal(err)
			}
			if got := priceTestRow(t, priceTestRouter(cm), uid, hash)["relativePrice"]; got != nil {
				t.Fatalf("re-added key inherited old price: %s", got)
			}
			for _, kc := range cm.GetConfig().Upstream[0].APIKeyConfigs {
				if kc.Key == priceTestKey && kc.Name == "retained metadata" {
					return
				}
			}
			t.Fatal("price cleanup removed unrelated metadata")
		})
	}
}

func TestChannelKeyRelativePriceSurvivesLegacyChannelEdits(t *testing.T) {
	gin.SetMode(gin.TestMode)
	_, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{{BaseURL: "https://example.test", APIKeys: []string{priceTestKey, "spare"}}}})
	up := cm.GetConfig().Upstream[0]
	uid := up.ChannelUID
	hash := config.ChannelKeyHash(priceTestKey)
	r := priceTestRouter(cm)
	if w := priceTestBatch(r, priceTestItem(uid, hash, `,"relativePrice":4`)); w.Code != 200 {
		t.Fatalf("write = %d %s", w.Code, w.Body.String())
	}
	for _, patch := range []string{
		fmt.Sprintf(`{"apiKeyConfigsPatch":true,"apiKeyConfigs":[{"key":%q,"availableModels":["test-model"]}]}`, priceTestKey),
		fmt.Sprintf(`{"apiKeys":[%q,"spare"],"apiKeyConfigs":[{"key":%q,"name":"edited"}]}`, priceTestKey, priceTestKey),
	} {
		if w := priceTestRequest(r, "PUT", "/channels/"+uid, patch); w.Code != 200 {
			t.Fatalf("edit = %d %s", w.Code, w.Body.String())
		}
		if got := string(priceTestRow(t, r, uid, hash)["relativePrice"]); got != "4" {
			t.Fatalf("price after edit = %q", got)
		}
	}
	cfg := cm.GetConfig()
	*cfg.Upstream[0].APIKeyConfigs[0].RelativePrice = 100
	if got := string(priceTestRow(t, r, uid, hash)["relativePrice"]); got != "4" {
		t.Fatalf("price mutated via config snapshot = %q", got)
	}
	if _, err := cm.UpdateLogicalChannel(config.UpdateLogicalChannelInput{LogicalChannelUID: up.LogicalChannelUID, Protocols: []config.UpdateLogicalChannelProtocol{{Kind: "messages", APIKeyConfigs: []config.APIKeyConfig{{Key: priceTestKey, Name: "logical edit"}}}}}); err != nil {
		t.Fatal(err)
	}
	if got := string(priceTestRow(t, r, uid, hash)["relativePrice"]); got != "4" {
		t.Fatalf("price after logical edit = %q", got)
	}
}

func TestChannelKeyRelativePriceManagedRefreshRotationAndReload(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const account = "acct_mimo"
	const cred = "cred_mimo"
	route := func(baseURL string) config.UpstreamConfig {
		return config.UpstreamConfig{AccountUID: account, ProviderID: "mimo", AutoManaged: true, BaseURL: baseURL, APIKeyConfigs: []config.APIKeyConfig{{CredentialUID: cred, KeyUID: "stable-managed-key", BaseURL: baseURL}}}
	}
	path, cm := newPriceTestManager(t, config.Config{
		ManagedAccounts: []config.ManagedAccountConfig{{AccountUID: account, ProviderID: "mimo", Credentials: []config.ManagedAccountCredential{{CredentialUID: cred, APIKey: priceTestKey}}}},
		Upstream:        []config.UpstreamConfig{route("https://token-plan-cn.xiaomimimo.com/anthropic")},
		ChatUpstream:    []config.UpstreamConfig{route("https://token-plan-cn.xiaomimimo.com/v1")},
	})
	cfg := cm.GetConfig()
	first, second := cfg.Upstream[0].ChannelUID, cfg.ChatUpstream[0].ChannelUID
	hash := config.ChannelKeyHash(priceTestKey)
	r := priceTestRouter(cm)
	if w := priceTestBatch(r, priceTestItem(first, hash, `,"relativePrice":5`)); w.Code != 200 {
		t.Fatalf("managed write = %d %s", w.Code, w.Body.String())
	}
	updates := []config.AccountChannelUpdate{}
	for _, ch := range cm.GetAccountChannels(account) {
		c := ch.Upstream
		key := c.APIKeyConfigs[0]
		key.RelativePrice = nil
		updates = append(updates, config.AccountChannelUpdate{ChannelUID: c.ChannelUID, Name: c.Name, APIKeys: c.APIKeys, APIKeyConfig: []config.APIKeyConfig{key}, BaseURLs: c.GetAllBaseURLs()})
	}
	if err := cm.UpdateAccountChannels(account, updates); err != nil {
		t.Fatal(err)
	}
	if row := priceTestRow(t, r, first, hash); string(row["relativePrice"]) != "5" {
		t.Fatal("managed refresh lost price")
	}
	if row := priceTestRow(t, r, second, hash); string(row["relativePrice"]) != "5" {
		t.Fatal("managed refresh lost shared price on sibling")
	}
	const rotated = "tp-new-test-key"
	if err := cm.BindManagedAccountMiMoConsole(account, cred, rotated, config.MiMoConsoleCredential{}); err != nil {
		t.Fatal(err)
	}
	if w := priceTestBatch(r, priceTestItem(first, hash, `,"relativePrice":8`)); w.Code != 409 {
		t.Fatalf("rotated-out hash write = %d", w.Code)
	}
	if err := cm.Close(); err != nil {
		t.Fatal(err)
	}
	cm = openPriceTestManager(t, path)
	r = priceTestRouter(cm)
	newHash := config.ChannelKeyHash(rotated)
	if row := priceTestRow(t, r, first, newHash); string(row["relativePrice"]) != "5" {
		t.Fatal("rotated/hydrated price missing")
	}
	if row := priceTestRow(t, r, second, newHash); string(row["relativePrice"]) != "5" {
		t.Fatal("managed rotation lost shared price on sibling")
	}
	if err := cm.BlacklistKey("Messages", 0, rotated, "permission_error", ""); err != nil {
		t.Fatal(err)
	}
	if err := cm.Close(); err != nil {
		t.Fatal(err)
	}
	cm = openPriceTestManager(t, path)
	r = priceTestRouter(cm)
	if w := priceTestBatch(r, priceTestItem(first, newHash, `,"relativePrice":8`)); w.Code != 409 {
		t.Fatalf("blacklisted managed hash write after hydration = %d", w.Code)
	}
	if w := priceTestRequest(r, "GET", "/channels", ""); strings.Contains(w.Body.String(), newHash) {
		t.Fatal("blacklisted managed key appeared in the price read model")
	}
	if err := cm.RestoreKey("Messages", 0, rotated); err != nil {
		t.Fatal(err)
	}
	if row := priceTestRow(t, r, first, newHash); string(row["relativePrice"]) != "5" {
		t.Fatal("managed restore lost price")
	}
}

func TestChannelKeyRelativePriceManagedAdditionInheritsSharedPrice(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const account = "shared-custom-account"
	up := config.UpstreamConfig{AccountUID: account, AutoManaged: true, BaseURL: "https://example.test", APIKeys: []string{priceTestKey}}
	_, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{up}})
	first := cm.GetConfig().Upstream[0].ChannelUID
	hash := config.ChannelKeyHash(priceTestKey)
	r := priceTestRouter(cm)
	if w := priceTestBatch(r, priceTestItem(first, hash, `,"relativePrice":5`)); w.Code != 200 {
		t.Fatalf("write = %d %s", w.Code, w.Body.String())
	}
	// Auto-discovery seeds new protocol routes from an existing route clone.
	seed := cm.GetConfig().Upstream[0]
	seed.Name, seed.ChannelUID, seed.ServiceType = "new-chat", "new-chat", "openai"
	if err := cm.ApplyAccountChannelChanges(account, []config.AccountChannelUpdate{{ChannelUID: first, Name: up.Name, APIKeys: up.APIKeys}}, []config.AccountChannelAddition{{Kind: "chat", Upstream: seed}}); err != nil {
		t.Fatal(err)
	}
	if row := priceTestRow(t, r, seed.ChannelUID, hash); string(row["relativePrice"]) != "5" {
		t.Fatal("new sibling did not inherit the shared price")
	}
	if got := string(priceTestRow(t, r, first, hash)["relativePrice"]); got != "5" {
		t.Fatalf("source price after addition = %q", got)
	}
}

func TestChannelKeyRelativePriceManagedReaddUsesStillConfiguredSiblingPrice(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const account = "managed-custom-fixture"
	up := config.UpstreamConfig{AccountUID: account, AutoManaged: true, BaseURL: "https://example.test", APIKeys: []string{priceTestKey, "spare"}}
	path, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{up}, ChatUpstream: []config.UpstreamConfig{up}})
	cfg := cm.GetConfig()
	first, second := cfg.Upstream[0].ChannelUID, cfg.ChatUpstream[0].ChannelUID
	hash := config.ChannelKeyHash(priceTestKey)
	r := priceTestRouter(cm)
	if w := priceTestBatch(r, priceTestItem(first, hash, `,"relativePrice":5`), priceTestItem(second, hash, `,"relativePrice":8`)); w.Code != 400 {
		t.Fatalf("duplicate shared Key write = %d %s", w.Code, w.Body.String())
	}
	if w := priceTestBatch(r, priceTestItem(second, hash, `,"relativePrice":8,"previousRelativePrice":null`)); w.Code != 200 {
		t.Fatalf("shared write = %d %s", w.Code, w.Body.String())
	}
	updates := func(keys []string) []config.AccountChannelUpdate {
		return []config.AccountChannelUpdate{{ChannelUID: first, APIKeys: keys}, {ChannelUID: second, APIKeys: up.APIKeys}}
	}
	if err := cm.UpdateAccountChannels(account, updates([]string{"spare"})); err != nil {
		t.Fatal(err)
	}
	if w := priceTestBatch(r, priceTestItem(first, hash, `,"relativePrice":9`)); w.Code != 409 {
		t.Fatalf("deleted key write = %d", w.Code)
	}
	if err := cm.Close(); err != nil {
		t.Fatal(err)
	}
	cm = openPriceTestManager(t, path)
	if err := cm.UpdateAccountChannels(account, updates(up.APIKeys)); err != nil {
		t.Fatal(err)
	}
	r = priceTestRouter(cm)
	if row := priceTestRow(t, r, first, hash); string(row["relativePrice"]) != "8" {
		t.Fatal("managed re-add did not use still-configured sibling price")
	}
	if got := string(priceTestRow(t, r, second, hash)["relativePrice"]); got != "8" {
		t.Fatalf("sibling price = %q", got)
	}
}

func TestChannelKeyRelativePriceIsNotSetThroughChannelCreation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	_, cm := newPriceTestManager(t, config.Config{})
	r := priceTestRouter(cm)
	body := fmt.Sprintf(`{"kind":"messages","baseUrl":"https://example.test","apiKeys":[%q],"apiKeyConfigs":[{"key":%q,"relativePrice":2,"name":"keep"}]}`, priceTestKey, priceTestKey)
	if w := priceTestRequest(r, "POST", "/channels", body); w.Code != 200 {
		t.Fatalf("create = %d %s", w.Code, w.Body.String())
	}
	up := cm.GetConfig().Upstream[0]
	if row := priceTestRow(t, r, up.ChannelUID, config.ChannelKeyHash(priceTestKey)); row["relativePrice"] != nil {
		t.Fatal("creation set a relative price before key existed")
	}
	if len(up.APIKeyConfigs) != 1 || up.APIKeyConfigs[0].Name != "keep" {
		t.Fatal("creation discarded unrelated key metadata")
	}
}

func TestChannelKeyRelativePriceFailedSaveDoesNotPublish(t *testing.T) {
	gin.SetMode(gin.TestMode)
	path, cm := newPriceTestManager(t, config.Config{Upstream: []config.UpstreamConfig{{BaseURL: "https://example.test", APIKeys: []string{priceTestKey}}}})
	uid := cm.GetConfig().Upstream[0].ChannelUID
	hash := config.ChannelKeyHash(priceTestKey)
	r := priceTestRouter(cm)
	bus := eventbus.NewBus()
	events, stop := bus.Subscribe(eventbus.TypeLogicalChannelRebuilt)
	defer stop()
	cm.SetEventBus(bus)
	if err := os.Rename(path, path+".original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if w := priceTestBatch(r, priceTestItem(uid, hash, `,"relativePrice":2`)); w.Code != 500 {
		t.Fatalf("failed save = %d %s", w.Code, w.Body.String())
	}
	if row := priceTestRow(t, r, uid, hash); row["relativePrice"] != nil {
		t.Fatal("failed save changed the live price")
	}
	select {
	case <-events:
		t.Fatal("failed save published a logical channel event")
	default:
	}
}
