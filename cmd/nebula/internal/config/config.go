package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// DefaultAPIURL is the local development gateway/control-plane endpoint.
const DefaultAPIURL = "http://127.0.0.1:8080"

// File holds the persisted CLI configuration stored at ~/.nebula/config.yaml (0600).
type File struct {
	APIURL string `yaml:"api_url" json:"api_url"`
	APIKey string `yaml:"api_key,omitempty" json:"api_key,omitempty"`
	Org    string `yaml:"org,omitempty" json:"org,omitempty"`
}

// Effective is the resolved configuration after applying precedence:
// flags > environment variables > config file > defaults.
type Effective struct {
	APIURL string
	APIKey string
	Org    string
	Path   string
}

// DefaultPath returns ~/.nebula/config.yaml (or NEBULA_CONFIG if set).
func DefaultPath() (string, error) {
	if p := strings.TrimSpace(os.Getenv("NEBULA_CONFIG")); p != "" {
		return p, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".nebula", "config.yaml"), nil
}

// Load reads config from disk (if present) and applies env and flag overrides.
func Load(flagURL, flagKey, flagOrg string) (Effective, error) {
	path, err := DefaultPath()
	if err != nil {
		return Effective{}, err
	}

	var f File
	if data, err := os.ReadFile(path); err == nil {
		if err := yaml.Unmarshal(data, &f); err != nil {
			return Effective{}, fmt.Errorf("parse %s: %w", path, err)
		}
	} else if !os.IsNotExist(err) {
		return Effective{}, fmt.Errorf("read %s: %w", path, err)
	}

	eff := Effective{
		APIURL: firstNonEmpty(flagURL, os.Getenv("NEBULA_API_URL"), f.APIURL, DefaultAPIURL),
		APIKey: firstNonEmpty(flagKey, os.Getenv("NEBULA_API_KEY"), f.APIKey),
		Org:    firstNonEmpty(flagOrg, os.Getenv("NEBULA_ORG"), f.Org),
		Path:   path,
	}
	eff.APIURL = strings.TrimRight(eff.APIURL, "/")
	return eff, nil
}

// Save writes the configuration file with 0600 permissions so API keys are
// never world-readable.
func Save(path string, f File) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create config directory: %w", err)
	}
	f.APIURL = strings.TrimRight(strings.TrimSpace(f.APIURL), "/")
	data, err := yaml.Marshal(f)
	if err != nil {
		return fmt.Errorf("encode config: %w", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

// Remove deletes the config file if it exists.
func Remove(path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove %s: %w", path, err)
	}
	return nil
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}
