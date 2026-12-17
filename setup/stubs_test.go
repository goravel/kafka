package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestStubs_Config(t *testing.T) {
	content := Stubs{}.Config("config", "goravel/app/facades", "facades")

	assert.Equal(t, `package config

import (
	"goravel/app/facades"
)

func init() {
	config := facades.Config()
	config.Add("kafka", map[string]any{
		// Kafka connections
		"default": map[string]any{
			"brokers":         config.Env("KAFKA_BROKERS", "localhost:9092"),
			"client_id":       config.Env("KAFKA_CLIENT_ID", ""),
			"instance_id":     config.Env("KAFKA_INSTANCE_ID", ""),
			"compression":     config.Env("KAFKA_COMPRESSION", ""),
			"session_timeout": config.Env("KAFKA_SESSION_TIMEOUT", 0),
			"sasl": map[string]any{
				"mechanism": config.Env("KAFKA_SASL_MECHANISM", ""),
				"username":  config.Env("KAFKA_SASL_USERNAME", ""),
				"password":  config.Env("KAFKA_SASL_PASSWORD", ""),
			},
		},
	})
}
`, content)
	assert.NotContains(t, content, "DummyPackage")
	assert.NotContains(t, content, "DummyFacadesImport")
	assert.NotContains(t, content, "DummyFacadesPackage")
}
