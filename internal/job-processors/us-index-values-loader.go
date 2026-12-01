package jobprocessors

import (
	"fmt"

	dataProviders "github.com/stratifyr/market-data-manager/internal/data-providers"
	client "github.com/stratifyr/security-service-client"
	"github.com/stratifyr/security-service-proto/go/pb"
	"gofr.dev/pkg/gofr"
)

type usIndexValuesLoader struct {
	dataProvider          dataProviders.USProvider
	securityServiceClient client.SecurityServiceClient
}

func NewUsIndexValuesLoader(dataProvider dataProviders.USProvider, securityServiceClient client.SecurityServiceClient) JobProcessor {
	return &usIndexValuesLoader{dataProvider: dataProvider, securityServiceClient: securityServiceClient}
}

func (l *usIndexValuesLoader) Process(ctx *gofr.Context) (logs *Logs, err error) {
	logs = initializeJobLogs(LoadUsIndexValues)
	defer func() { recordJobCompletionLogs(logs, err) }()

	indexNames := []string{"NASDAQ 100"}

	valuesMap, err := l.dataProvider.IndexValue(ctx, indexNames)
	if err != nil {
		return logs, err
	}

	for _, indexName := range indexNames {
		value, ok := valuesMap[indexName]
		if !ok {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s value not found", indexName))
			continue
		}

		payload := &pb.UpsertIndexRequest{Name: indexName, Value: value}

		if err = l.securityServiceClient.UpsertIndex(ctx, payload); err != nil {
			logs.Errors = append(logs.Errors, fmt.Sprint(indexName, err))
			continue
		}

		logs.Success = append(logs.Success, fmt.Sprintf("%s {val=%0.2f}", indexName, value))
		ctx.Logger.Info(logs.Success[len(logs.Success)-1])
	}

	return logs, nil
}
