package jobprocessors

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	dataProviders "github.com/stratifyr/market-data-manager/internal/data-providers"
	"gofr.dev/pkg/gofr"
	"gofr.dev/pkg/gofr/service"

	client "github.com/stratifyr/security-service-client"
	"github.com/stratifyr/security-service-proto/go/pb"
)

type usIndexStatsLoader struct {
	securityServiceClient client.SecurityServiceClient
}

func NewUsIndexStatsLoader(securityServiceClient client.SecurityServiceClient) JobProcessor {
	return &usIndexStatsLoader{securityServiceClient}
}

func (s *usIndexStatsLoader) Process(ctx *gofr.Context) (logs *Logs, err error) {
	logs = initializeJobLogs(LoadUsIndexStats)
	defer func() { recordJobCompletionLogs(logs, err) }()

	today := time.Now()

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

	i := slices.IndexFunc(indices, func(index *pb.Index) bool {
		return index.Name == "NASDAQ 100"
	})

	nasdaq := indices[i]

	ohlcv, err := s.getNasdaqData(ctx, today)
	if err != nil {
		return logs, err
	}

	payload := &pb.UpsertIndexStatRequest{
		IndexId: nasdaq.Id,
		Date:    today.Format(time.DateOnly),
		Open:    ohlcv.Open,
		Close:   ohlcv.Close,
		High:    ohlcv.High,
		Low:     ohlcv.Low,
	}

	if err = s.securityServiceClient.UpsertIndexStat(ctx, payload); err != nil {
		logs.Errors = append(logs.Errors, fmt.Sprintf("%s %v", "NASDAQ 100", err))
		return logs, err
	}

	logs.Success = append(logs.Success, fmt.Sprintf("%s %s", "NASDAQ 100", ohlcv))
	ctx.Logger.Info(logs.Success[len(logs.Success)-1])

	return logs, nil
}

func (s *usIndexStatsLoader) getNasdaqData(ctx *gofr.Context, date time.Time) (*dataProviders.HistoricalOHLCV, error) {
	httpService := service.NewHTTPService("https://api.nasdaq.com", ctx.Logger, nil)
	apiName := "api/quote/NDX/historical"
	params := map[string]any{"assetclass": "index", "limit": "1",
		"fromdate": date.Format(time.DateOnly), "todate": date.Format(time.DateOnly)}

	headers := map[string]string{
		"User-Agent": "Mozilla/5.0",
		"Accept":     "application/json, text/plain, */*",
	}

	resp, err := httpService.GetWithHeaders(ctx, apiName, params, headers)
	if err != nil {
		return nil, fmt.Errorf("failed GET /%s, err: %v", apiName, err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)

		return nil, fmt.Errorf("non 200 resp GET /%s, resp: %s", apiName, string(body))
	}

	var res struct {
		Data struct {
			TradesTable struct {
				Rows []struct {
					Date  string `json:"date"`
					Open  string `json:"open"`
					High  string `json:"high"`
					Low   string `json:"low"`
					Close string `json:"close"`
				} `json:"rows"`
			} `json:"tradesTable"`
		} `json:"data"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp GET /%s, err: %v", apiName, err)
	}

	row := res.Data.TradesTable.Rows[0]

	open, _ := strconv.ParseFloat(strings.ReplaceAll(row.Open, ",", ""), 64)
	high, _ := strconv.ParseFloat(strings.ReplaceAll(row.High, ",", ""), 64)
	low, _ := strconv.ParseFloat(strings.ReplaceAll(row.Low, ",", ""), 64)
	close, _ := strconv.ParseFloat(strings.ReplaceAll(row.Close, ",", ""), 64)

	historicalData := &dataProviders.HistoricalOHLCV{
		Date: date,
		OHLCVData: &dataProviders.OHLCVData{
			Open:   open,
			High:   high,
			Low:    low,
			Close:  close,
			Volume: 0,
		},
	}

	return historicalData, nil
}
