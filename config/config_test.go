package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoad_ValidConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	content := `store:
  type: file
  file:
    dir: /tmp/cdc-test
source:
  type: mysql
  mysql:
    addr: "127.0.0.1:3306"
    user: "root"
    password: "testpass"
producer:
  type: stdout
`
	err := os.WriteFile(path, []byte(content), 0644)
	assert.NoError(t, err)

	cfg, err := Load(path)
	assert.NoError(t, err)
	assert.NotNil(t, cfg)
	assert.Equal(t, "file", string(cfg.Store.Type))
	assert.Equal(t, "mysql", string(cfg.Source.Type))
	assert.Equal(t, "stdout", string(cfg.Producer.Type))
	assert.Equal(t, 3, cfg.Retry.MaxRetries)
	assert.Equal(t, 200, cfg.Retry.InitialIntervalMS)
	assert.Equal(t, 2000, cfg.Retry.MaxIntervalMS)
	assert.False(t, cfg.Source.Mysql.ResetPositionOnInvalid)
}

func TestLoad_FileNotFound(t *testing.T) {
	_, err := Load("/nonexistent/path/config.yml")
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to load configuration")
}

func TestLoad_EnvExpansion(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")

	// Set an environment variable for expansion.
	t.Setenv("TEST_CDC_PASSWORD", "env-secret-pass")

	content := `store:
  type: file
source:
  type: mysql
  mysql:
    password: "${TEST_CDC_PASSWORD}"
producer:
  type: stdout
`
	err := os.WriteFile(path, []byte(content), 0644)
	assert.NoError(t, err)

	cfg, err := Load(path)
	assert.NoError(t, err)
	assert.Equal(t, "env-secret-pass", cfg.Source.Mysql.Password)
}

func TestLoad_ServerID(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	content := `store:
  type: file
source:
  type: mysql
  mysql:
    server_id: 4321
producer:
  type: stdout
`
	err := os.WriteFile(path, []byte(content), 0644)
	assert.NoError(t, err)

	cfg, err := Load(path)
	assert.NoError(t, err)
	assert.Equal(t, uint32(4321), cfg.Source.Mysql.ServerID)
}

func TestLoad_ResetPositionOnInvalid(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	t.Setenv("SOURCE_MYSQL_RESET_POSITION_ON_INVALID", "true")
	content := `store:
  type: file
source:
  type: mysql
  mysql:
    reset_position_on_invalid: "${SOURCE_MYSQL_RESET_POSITION_ON_INVALID:-false}"
producer:
  type: stdout
`
	require.NoError(t, os.WriteFile(path, []byte(content), 0644))

	cfg, err := Load(path)
	require.NoError(t, err)
	assert.True(t, cfg.Source.Mysql.ResetPositionOnInvalid)
}

func TestLoad_ServerIDFromEnv(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")

	t.Setenv("TEST_CDC_SERVER_ID", "2001")

	content := `store:
  type: file
source:
  type: mysql
  mysql:
    server_id: "${TEST_CDC_SERVER_ID:-0}"
producer:
  type: stdout
`
	err := os.WriteFile(path, []byte(content), 0644)
	assert.NoError(t, err)

	cfg, err := Load(path)
	assert.NoError(t, err)
	assert.Equal(t, uint32(2001), cfg.Source.Mysql.ServerID)
}

func TestLoad_EnvExpansionWithDefault(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")

	content := `store:
  type: file
source:
  type: mysql
  mysql:
    addr: "${SOURCE_MYSQL_ADDR:-127.0.0.1:3306}"
producer:
  type: stdout
`
	err := os.WriteFile(path, []byte(content), 0644)
	assert.NoError(t, err)

	cfg, err := Load(path)
	assert.NoError(t, err)
	assert.Equal(t, "127.0.0.1:3306", cfg.Source.Mysql.Addr)
}

// TestConfigFileLoads runs the file the repository ships through the loader the
// program uses, so the documentation that points at it cannot describe a file
// that stopped parsing.
func TestConfigFileLoads(t *testing.T) {
	t.Setenv("SOURCE_MYSQL_RESET_POSITION_ON_INVALID", "")
	cfg, err := Load(filepath.Join("..", "config.yml"))
	require.NoError(t, err)

	assert.Equal(t, "file", string(cfg.Store.Type))
	assert.Equal(t, "mysql", string(cfg.Source.Type))
	assert.Equal(t, "stdout", string(cfg.Producer.Type))
	assert.Equal(t, "127.0.0.1:3306", cfg.Source.Mysql.Addr)
	assert.Equal(t, uint32(0), cfg.Source.Mysql.ServerID)
	assert.False(t, cfg.Source.Mysql.ResetPositionOnInvalid)
	assert.Equal(t, 3, cfg.Retry.MaxRetries)
	assert.Equal(t, 200, cfg.Retry.InitialIntervalMS)
	assert.Equal(t, 2000, cfg.Retry.MaxIntervalMS)
}

func TestLoad_RetrySettings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	content := `store:
  type: file
source:
  type: mysql
producer:
  type: stdout
retry:
  max_retries: 5
  initial_interval_ms: 100
  max_interval_ms: 1000
`
	require.NoError(t, os.WriteFile(path, []byte(content), 0644))

	cfg, err := Load(path)
	require.NoError(t, err)
	assert.Equal(t, 5, cfg.Retry.MaxRetries)
	assert.Equal(t, 100, cfg.Retry.InitialIntervalMS)
	assert.Equal(t, 1000, cfg.Retry.MaxIntervalMS)
}

func TestLoad_InvalidRetrySettings(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	content := `store:
  type: file
source:
  type: mysql
producer:
  type: stdout
retry:
  max_retries: -1
`
	require.NoError(t, os.WriteFile(path, []byte(content), 0644))

	_, err := Load(path)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "max_retries cannot be negative")
}

func TestConfig_StringShowsWhatWasLoaded(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	content := `store:
  type: file
  file:
    dir: /tmp/cdc-test
source:
  type: mysql
  mysql:
    addr: "127.0.0.1:3306"
    user: "root"
    password: "testpass"
producer:
  type: stdout
`
	require.NoError(t, os.WriteFile(path, []byte(content), 0644))

	cfg, err := Load(path)
	require.NoError(t, err)

	got := cfg.String()

	// The log has to show every section the program runs with, not only the
	// source the binlog reader reports on its own.
	assert.Contains(t, got, `"store"`)
	assert.Contains(t, got, `"type":"file"`)
	assert.Contains(t, got, `"type":"mysql"`)
	assert.Contains(t, got, `"addr":"127.0.0.1:3306"`)
	assert.Contains(t, got, `"password":"testpass"`)
	assert.Contains(t, got, `"type":"stdout"`)
}
