package jobprocessors

import (
	"fmt"
	"time"

	"gofr.dev/pkg/gofr"

	client "github.com/stratifyr/security-service-client"
	"github.com/stratifyr/security-service-proto/go/pb"

	dataProviders "github.com/stratifyr/market-data-manager/internal/data-providers"
)

type usSecurityStatsLoader struct {
	dataProvider          dataProviders.USProvider
	securityServiceClient client.SecurityServiceClient
}

func NewUsSecurityStatsLoader(dataProvider dataProviders.USProvider, securityServiceClient client.SecurityServiceClient) JobProcessor {
	return &usSecurityStatsLoader{dataProvider, securityServiceClient}
}

func (s *usSecurityStatsLoader) Process(ctx *gofr.Context) (logs *Logs, err error) {
	logs = initializeJobLogs(LoadUsSecurityStats)
	defer func() { recordJobCompletionLogs(logs, err) }()

	today := time.Now().AddDate(0, 0, -1)

	marketDays, err := s.securityServiceClient.GetMarketDays(ctx, ExchangeNASDAQ, today, today)
	if err != nil {
		return logs, err
	}

	if len(marketDays) != 1 || marketDays[0].Format(time.DateOnly) != today.Format(time.DateOnly) {
		return logs, fmt.Errorf("cannot load stats on market holiday %v", today.Format(time.DateOnly))
	}

	securities, err := s.securityServiceClient.GetSecurities(ctx)
	if err != nil {
		return logs, err
	}

	var (
		symbols       = make([]string, 0, len(securities))
		securityIDMap = make(map[string]int32)
	)

	for i := range securities {
		if securities[i].Exchange == ExchangeNASDAQ {
			symbols = append(symbols, securities[i].Symbol)
			securityIDMap[securities[i].Symbol] = securities[i].Id
		}
	}

	ohlcvData, err := s.dataProvider.EquityOHLCV(ctx, symbols)
	if err != nil {
		return logs, err
	}

	for i := range symbols {
		ohlcv, ok := ohlcvData[symbols[i]]
		if !ok {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s ohlcv data not found", symbols[i]))
			continue
		}

		payload := &pb.UpsertSecurityStatRequest{
			SecurityId: securityIDMap[symbols[i]],
			Date:       today.Format(time.DateOnly),
			Open:       ohlcv.Open,
			Close:      ohlcv.Close,
			High:       ohlcv.High,
			Low:        ohlcv.Low,
			Volume:     int32(ohlcv.Volume),
		}

		if err = s.securityServiceClient.UpsertSecurityStat(ctx, payload); err != nil {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s %v", symbols[i], err))
			continue
		}

		// to warm the cache for backtests
		if _, err = s.securityServiceClient.GetHistoricalData(ctx, securityIDMap[symbols[i]]); err != nil {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s %v", symbols[i], err))
			continue
		}

		logs.Success = append(logs.Success, fmt.Sprintf("%s %s", symbols[i], ohlcv))
		ctx.Logger.Info(logs.Success[len(logs.Success)-1])
	}

	return logs, nil
}
