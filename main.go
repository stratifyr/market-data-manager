package main

import (
	"gofr.dev/pkg/gofr"

	client "github.com/stratifyr/security-service-client"

	dataProviders "github.com/stratifyr/market-data-manager/internal/data-providers"
	"github.com/stratifyr/market-data-manager/internal/job-processors"
)

func main() {
	app := gofr.New()

	dataProvider, err := dataProviders.New(app)
	if err != nil {
		app.Logger().Fatalf("failed to get data provider, err: " + err.Error())
	}

	usDataProvider, err := dataProviders.NewUS(app)
	if err != nil {
		app.Logger().Fatalf("failed to get US data provider, err: " + err.Error())
	}

	securityServiceClient, err := client.NewSecurityServiceClient(app.Config, app.Logger())
	if err != nil {
		app.Logger().Fatalf("failed to create security service client: %s", err)
	}

	daemon := jobprocessors.NewDaemon(dataProvider, usDataProvider, securityServiceClient)

	app.OnStart(daemon.Start)

	app.Run()
}
