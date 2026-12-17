package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/goravel/framework/packages"
	"github.com/goravel/framework/packages/options"
	"github.com/goravel/framework/support"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupProject(t *testing.T) string {
	t.Helper()

	relativePath := support.RelativePath
	t.Cleanup(func() { support.RelativePath = relativePath })
	support.RelativePath = t.TempDir()

	return support.RelativePath
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()

	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
}

func readFile(t *testing.T, path string) string {
	t.Helper()

	content, err := os.ReadFile(path)
	require.NoError(t, err)

	return string(content)
}

func runInstall(t *testing.T) {
	t.Helper()

	setup := packages.Setup([]string{"install", "--main-path=goravel"})
	for _, action := range installActions(setup) {
		require.NoError(t, action.Apply(options.Facade(""), options.Driver(""), options.Force(false)))
	}
}

func runUninstall(t *testing.T) {
	t.Helper()

	setup := packages.Setup([]string{"uninstall", "--main-path=goravel"})
	for _, action := range uninstallActions(setup) {
		require.NoError(t, action.Apply(options.Facade(""), options.Driver(""), options.Force(false)))
	}
}

func writeBootstrapApp(t *testing.T, root string) {
	t.Helper()

	writeFile(t, filepath.Join(root, "bootstrap", "app.go"), `package bootstrap

import "github.com/goravel/framework/foundation"

func Boot() {
	foundation.Setup().Create()
}
`)
	writeFile(t, filepath.Join(root, "config", "queue.go"), `package config

import "goravel/app/facades"

func init() {
	config := facades.Config()
	config.Add("queue", map[string]any{
		"default": "sync",
		"connections": map[string]any{
			"sync": map[string]any{
				"driver": "sync",
			},
		},
	})
}
`)
	writeFile(t, filepath.Join(root, ".env"), "APP_NAME=Goravel\n")
	writeFile(t, filepath.Join(root, ".env.example"), "APP_NAME=Goravel\n")
}

func TestInstallAndUninstall_BootstrapSetup(t *testing.T) {
	root := setupProject(t)
	writeBootstrapApp(t, root)

	runInstall(t)

	kafkaConfig := readFile(t, filepath.Join(root, "config", "kafka.go"))
	assert.Contains(t, kafkaConfig, `config.Add("kafka", map[string]any{`)
	assert.Contains(t, kafkaConfig, `// Kafka connections`)
	assert.Contains(t, kafkaConfig, `"default": map[string]any{`)
	assert.Contains(t, kafkaConfig, `config.Env("KAFKA_BROKERS", "localhost:9092")`)
	assert.NotContains(t, kafkaConfig, `"kafka": map[string]any{`)

	providers := readFile(t, filepath.Join(root, "bootstrap", "providers.go"))
	assert.Contains(t, providers, `&kafka.ServiceProvider{}`)

	queue := readFile(t, filepath.Join(root, "config", "queue.go"))
	assert.Contains(t, queue, `kafkafacades.Queue("kafka")`)
	assert.Contains(t, queue, `"default": "kafka",`)

	runUninstall(t)

	assert.NoFileExists(t, filepath.Join(root, "config", "kafka.go"))
	providers = readFile(t, filepath.Join(root, "bootstrap", "providers.go"))
	assert.NotContains(t, providers, `&kafka.ServiceProvider{}`)
	queue = readFile(t, filepath.Join(root, "config", "queue.go"))
	assert.NotContains(t, queue, `"kafka": map[string]any{`)
	assert.Contains(t, queue, `"default": "sync",`)
}

func TestUninstall_KeepsCustomKafkaConfig(t *testing.T) {
	root := setupProject(t)
	writeBootstrapApp(t, root)

	custom := `package config

import "goravel/app/facades"

func init() {
	config := facades.Config()
	config.Add("kafka", map[string]any{
		"custom": map[string]any{
			"brokers": "custom:9092",
		},
	})
}
`
	kafkaConfigPath := filepath.Join(root, "config", "kafka.go")
	writeFile(t, kafkaConfigPath, custom)

	runInstall(t)
	assert.FileExists(t, kafkaConfigPath)
	assert.Contains(t, readFile(t, kafkaConfigPath), `"default": map[string]any{`)

	runUninstall(t)
	assert.FileExists(t, kafkaConfigPath)
	uninstalled := readFile(t, kafkaConfigPath)
	assert.NotContains(t, uninstalled, `"default": map[string]any{`)
	assert.Contains(t, uninstalled, `"custom": map[string]any{`)
}
