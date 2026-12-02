package jobprocessors

import (
	"fmt"
	"time"

	dataProviders "github.com/stratifyr/market-data-manager/internal/data-providers"
	client "github.com/stratifyr/security-service-client"
	"github.com/stratifyr/security-service-proto/go/pb"
	"gofr.dev/pkg/gofr"
)

type usIndexStatsLoader struct {
	dataProvider          dataProviders.USProvider
	securityServiceClient client.SecurityServiceClient
}

func NewUsIndexStatsLoader(dataProvider dataProviders.USProvider, securityServiceClient client.SecurityServiceClient) JobProcessor {
	return &usIndexStatsLoader{dataProvider: dataProvider, securityServiceClient: securityServiceClient}
}

func (s *usIndexStatsLoader) Process(ctx *gofr.Context) (logs *Logs, err error) {
	logs = initializeJobLogs(LoadUsIndexStats)
	defer func() { recordJobCompletionLogs(logs, err) }()

	today := time.Now().AddDate(0, 0, -1)

	marketDays, err := s.securityServiceClient.GetMarketDays(ctx, ExchangeNASDAQ, today, today)
	if err != nil {
		return logs, err
	}

	if len(marketDays) != 1 || marketDays[0].Format(time.DateOnly) != today.Format(time.DateOnly) {
		return logs, fmt.Errorf("cannot load stats on market holiday %v", today.Format(time.DateOnly))
	}

	indices, err := s.securityServiceClient.GetIndices(ctx)
	if err != nil {
		return logs, err
	}

	var (
		indexNames = make([]string, 0, len(indices))
		indexIDMap = make(map[string]int32)
	)

	for i := range indices {
		if indices[i].Exchange == ExchangeNASDAQ {
			indexNames = append(indexNames, indices[i].Name)
		}

		indexIDMap[indices[i].Name] = indices[i].Id
	}

	ohlcvData, err := s.dataProvider.IndexOHLCV(ctx, indexNames)
	if err != nil {
		return logs, err
	}

	for _, indexName := range indexNames {
		ohlcv, ok := ohlcvData[indexName]
		if !ok {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s ohlcv data not found", indexName))
			continue
		}

		payload := &pb.UpsertIndexStatRequest{
			IndexId: indexIDMap[indexName],
			Date:    today.Format(time.DateOnly),
			Open:    ohlcv.Open,
			Close:   ohlcv.Close,
			High:    ohlcv.High,
			Low:     ohlcv.Low,
		}

		if err = s.securityServiceClient.UpsertIndexStat(ctx, payload); err != nil {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s %v", indexName, err))
			continue
		}

		logs.Success = append(logs.Success, fmt.Sprintf("%s %s", indexName, ohlcv))
		ctx.Logger.Info(logs.Success[len(logs.Success)-1])
	}

	return logs, nil
}
