package main

import (
	"os"

	contractspackages "github.com/goravel/framework/contracts/packages"
	contractsmodify "github.com/goravel/framework/contracts/packages/modify"
	"github.com/goravel/framework/packages"
	"github.com/goravel/framework/packages/match"
	"github.com/goravel/framework/packages/modify"
	"github.com/goravel/framework/support/env"
	"github.com/goravel/framework/support/path"
)

func main() {
	setup := packages.Setup(os.Args)

	setup.Install(installActions(setup)...).Uninstall(uninstallActions(setup)...).Execute()
}

func installActions(setup contractspackages.Setup) []contractsmodify.Apply {
	stubs := Stubs{}
	queueConfig := `map[string]any{
        "driver": "custom",
        "connection": "default",
        "queue": "default",
        "via": func() (queue.Driver, error) {
            return kafkafacades.Queue("kafka") // The ` + "`kafka`" + ` value is the key of ` + "`connections`" + `
        },
    }`

	appConfigPath := path.Config("app.go")
	kafkaConfigPath := path.Config("kafka.go")
	queueConfigPath := path.Config("queue.go")
	kafkaServiceProvider := "&kafka.ServiceProvider{}"
	moduleImport := setup.Paths().Module().Import()
	configPackage := setup.Paths().Config().Package()
	facadesImport := setup.Paths().Facades().Import()
	facadesPackage := setup.Paths().Facades().Package()
	envPath := path.Base(".env")
	envExamplePath := path.Base(".env.example")
	queueContract := "github.com/goravel/framework/contracts/queue"
	kafkaFacades := "github.com/goravel/kafka/facades"
	envContent := `
KAFKA_BROKERS=localhost:9092
KAFKA_SASL_MECHANISM=
KAFKA_SASL_USERNAME=
KAFKA_SASL_PASSWORD=
`

	return []contractsmodify.Apply{
		// Add kafka service provider to app.go if not using bootstrap setup
		modify.When(func(_ map[string]any) bool {
			return !env.IsBootstrapSetup()
		}, modify.GoFile(appConfigPath).
			Find(match.Imports()).Modify(modify.AddImport(moduleImport)).
			Find(match.Providers()).Modify(modify.Register(kafkaServiceProvider))),

		// Add kafka service provider to providers.go if using bootstrap setup
		modify.When(func(_ map[string]any) bool {
			return env.IsBootstrapSetup()
		}, modify.RegisterProvider(moduleImport, kafkaServiceProvider)),

		// Add kafka configuration to existing kafka.go
		modify.WhenFileExists(kafkaConfigPath,
			modify.GoFile(kafkaConfigPath).
				Find(match.Config("kafka")).Modify(modify.AddConfig("default", stubs.DefaultConfig(), "// Kafka connections")),
		),

		// Create config/kafka.go if not exists
		modify.WhenFileNotExists(kafkaConfigPath, modify.File(kafkaConfigPath).Overwrite(stubs.Config(configPackage, facadesImport, facadesPackage))),

		// Add kafka queue configuration to queue.go if queue config file exists
		modify.WhenFileExists(queueConfigPath,
			modify.GoFile(queueConfigPath).
				Find(match.Imports()).Modify(modify.AddImport(queueContract), modify.AddImport(kafkaFacades, "kafkafacades")).
				Find(match.Config("queue.connections")).Modify(modify.AddConfig("kafka", queueConfig)).
				Find(match.Config("queue")).Modify(modify.AddConfig("default", `"kafka"`)),
		),

		// Add configurations to the .env and .env.example files
		modify.WhenFileNotContains(envPath, "KAFKA_BROKERS", modify.File(envPath).Append(envContent)),
		modify.WhenFileNotContains(envExamplePath, "KAFKA_BROKERS", modify.File(envExamplePath).Append(envContent)),
	}
}

func uninstallActions(setup contractspackages.Setup) []contractsmodify.Apply {
	appConfigPath := path.Config("app.go")
	kafkaConfigPath := path.Config("kafka.go")
	queueConfigPath := path.Config("queue.go")
	kafkaServiceProvider := "&kafka.ServiceProvider{}"
	moduleImport := setup.Paths().Module().Import()
	queueContract := "github.com/goravel/framework/contracts/queue"
	kafkaFacades := "github.com/goravel/kafka/facades"

	return []contractsmodify.Apply{
		// Remove kafka service provider from app.go if not using bootstrap setup
		modify.When(func(_ map[string]any) bool {
			return !env.IsBootstrapSetup()
		}, modify.GoFile(appConfigPath).
			Find(match.Providers()).Modify(modify.Unregister(kafkaServiceProvider)).
			Find(match.Imports()).Modify(modify.RemoveImport(moduleImport))),

		// Remove kafka service provider from providers.go if using bootstrap setup
		modify.When(func(_ map[string]any) bool {
			return env.IsBootstrapSetup()
		}, modify.UnregisterProvider(moduleImport, kafkaServiceProvider)),

		// Remove kafka configuration from queue.go if queue config file exists
		modify.WhenFileExists(queueConfigPath,
			modify.GoFile(queueConfigPath).
				Find(match.Config("queue")).Modify(modify.AddConfig("default", `"sync"`)).
				Find(match.Config("queue.connections")).Modify(modify.RemoveConfig("kafka")).
				Find(match.Imports()).Modify(modify.RemoveImport(queueContract), modify.RemoveImport(kafkaFacades, "kafkafacades")),
		),

		// Remove config/kafka.go
		modify.File(kafkaConfigPath).Remove(),
	}
}
