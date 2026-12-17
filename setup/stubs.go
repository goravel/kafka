package main

import "strings"

type Stubs struct{}

// DefaultConfig returns the default Kafka connection map expression.
func (s Stubs) DefaultConfig() string {
	return `map[string]any{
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
		}`
}

func (s Stubs) Config(pkg, facadesImport, facadesPackage string) string {
	content := `package DummyPackage

import (
	"DummyFacadesImport"
)

func init() {
	config := DummyFacadesPackage.Config()
	config.Add("kafka", map[string]any{
		// Kafka connections
		"default": ` + s.DefaultConfig() + `,
	})
}
`

	content = strings.ReplaceAll(content, "DummyPackage", pkg)
	content = strings.ReplaceAll(content, "DummyFacadesImport", facadesImport)
	content = strings.ReplaceAll(content, "DummyFacadesPackage", facadesPackage)

	return content
}
