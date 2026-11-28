package jobprocessors

import (
	"fmt"
	"time"

	"github.com/stratifyr/security-service-proto/go/pb"
	"gofr.dev/pkg/gofr"

	client "github.com/stratifyr/security-service-client"

	dataProviders "github.com/stratifyr/market-data-manager/internal/data-providers"
)

type usSecurityValuesLoader struct {
	dataProvider          dataProviders.USProvider
	securityServiceClient client.SecurityServiceClient
}

func NewUsSecurityValuesLoader(dataProvider dataProviders.USProvider, securityServiceClient client.SecurityServiceClient) JobProcessor {
	return &usSecurityValuesLoader{dataProvider: dataProvider, securityServiceClient: securityServiceClient}
}

func (l *usSecurityValuesLoader) Process(ctx *gofr.Context) (logs *Logs, err error) {
	logs = initializeJobLogs(LoadUsSecurityStats)
	defer func() { recordJobCompletionLogs(logs, err) }()

	securities, err := l.securityServiceClient.GetSecurities(ctx)
	if err != nil {
		return logs, err
	}

	var symbols = make([]string, 0, len(securities))

	for i := range securities {
		if securities[i].Exchange == ExchangeNASDAQ {
			symbols = append(symbols, securities[i].Symbol)
		}
	}

	ltpValues, err := l.dataProvider.EquityLTP(ctx, symbols)
	if err != nil {
		return logs, err
	}

	time.Sleep(1 * time.Second)

	ohlcvValues, err := l.dataProvider.EquityOHLCV(ctx, symbols)
	if err != nil {
		return logs, err
	}

	for i := range symbols {
		ltp, ok := ltpValues[symbols[i]]
		if !ok {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s ltp data not found", symbols[i]))
			continue
		}

		ohlcv, ok := ohlcvValues[symbols[i]]
		if !ok {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s volume data not found", symbols[i]))
			continue
		}

		payload := &pb.UpsertSecurityRequest{
			Symbol: symbols[i],
			Ltp:    ltp,
			Volume: int64(ohlcv.Volume),
		}

		if err = l.securityServiceClient.UpsertSecurity(ctx, payload); err != nil {
			logs.Errors = append(logs.Errors, fmt.Sprint(symbols[i], err))
			continue
		}

		logs.Success = append(logs.Success, fmt.Sprintf("%s {ltp=%0.2f, vol=%d}", symbols[i], payload.Ltp, payload.Volume))
		ctx.Logger.Info(logs.Success[len(logs.Success)-1])
	}

	var exchangeRate float64

	exchangeRate, err = l.dataProvider.ExchangeRate(ctx)
	if err != nil {
		logs.Errors = append(logs.Errors, fmt.Sprint("failed to get exchange rate", err))
	}

	if err = l.securityServiceClient.UpsertExchange(ctx, &pb.UpsertExchangeRequest{
		Name:      ExchangeNASDAQ,
		ForexRate: exchangeRate,
	}); err != nil {
		logs.Errors = append(logs.Errors, fmt.Sprint("failed to get forex rate", err))
	}

	logs.Success = append(logs.Success, fmt.Sprintf("USD/INR {exchange_rate=%0.2f}", exchangeRate))
	ctx.Logger.Info(logs.Success[len(logs.Success)-1])

	return logs, nil
}
