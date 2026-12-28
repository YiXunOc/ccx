package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRelativePriceLoadDoesNotKeepHistoricalOnlyPrice(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	data := []byte(`{"upstream":[{"baseUrl":"https://example.test","apiKeys":["test-spare"],"historicalApiKeys":["test-old"],"apiKeyConfigs":[{"key":"test-old","relativePrice":2,"name":"retained"}]}]}`)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	cm, err := NewConfigManager(path, "")
	if err != nil {
		t.Fatal(err)
	}
	defer cm.Close()
	if err := cm.AddAPIKey(0, "test-old"); err != nil {
		t.Fatal(err)
	}
	got := apiKeyConfigForKey(cm.GetUpstreamByIndex("Messages", 0), "test-old")
	if got.RelativePrice != nil || got.Name != "retained" {
		t.Fatal("historical price resurrected or unrelated metadata changed")
	}
}

func TestRelativePriceConfigLoadRejectsInvalidPrices(t *testing.T) {
	for _, price := range []string{"-1", "1e999", "NaN", "Infinity"} {
		t.Run(price, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			data := []byte(`{"upstream":[{"baseUrl":"https://example.test","apiKeys":["test-key"],"apiKeyConfigs":[{"key":"test-key","relativePrice":` + price + `}]}]}`)
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			cm, err := NewConfigManager(path, "")
			if err == nil {
				_ = cm.Close()
				t.Fatalf("invalid price %s loaded", price)
			}
		})
	}
}
