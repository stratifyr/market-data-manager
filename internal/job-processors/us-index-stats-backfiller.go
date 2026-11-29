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

	"gofr.dev/pkg/gofr"
	"gofr.dev/pkg/gofr/service"

	client "github.com/stratifyr/security-service-client"
	"github.com/stratifyr/security-service-proto/go/pb"

	dataProviders "github.com/stratifyr/market-data-manager/internal/data-providers"
)

type usIndexStatsBackfiller struct {
	securityServiceClient client.SecurityServiceClient
}

func NewUsIndexStatsBackfiller(securityServiceClient client.SecurityServiceClient) JobProcessor {
	return &usIndexStatsBackfiller{securityServiceClient: securityServiceClient}
}

func (s *usIndexStatsBackfiller) Process(ctx *gofr.Context) (logs *Logs, err error) {
	logs = initializeJobLogs(BackfillUsIndexStats)
	defer func() { recordJobCompletionLogs(logs, err) }()

	today := time.Now()
	fourYearsEarlier := today.AddDate(-4, 0, 0)
	startDate, endDate := fourYearsEarlier, today.AddDate(0, 0, -1)
	logs.Meta["backfill_period"] = fmt.Sprintf("%s - %s", startDate.Format(time.DateOnly), endDate.Format(time.DateOnly))

	marketDays, err := s.securityServiceClient.GetMarketDays(ctx, ExchangeNASDAQ, startDate, endDate)
	if err != nil {
		return logs, err
	}

	historicalData, err := s.getNasdaqHistoricalData(ctx, startDate, endDate)
	if err != nil {
		logs.Errors = append(logs.Errors, fmt.Sprintf("%s %v", "NASDAQ 100", err))
		return logs, err
	}

	slices.SortFunc(marketDays, func(a, b time.Time) int {
		if a.After(b) {
			return -1
		}

		return 1
	})

	indices, err := s.securityServiceClient.GetIndices(ctx)
	if err != nil {
		return logs, err
	}

	i := slices.IndexFunc(indices, func(index *pb.Index) bool {
		return index.Name == "NASDAQ 100"
	})

	nasdaq := indices[i]

	for j, date := range marketDays {
		if j == len(marketDays)-1 {
			logs.Success = append(logs.Success, fmt.Sprintf("%s {start=%s end=%s}",
				"NASDAQ 100", marketDays[0].Format(time.DateOnly), date.Format(time.DateOnly)))

			ctx.Logger.Info(logs.Success[len(logs.Success)-1])
		}

		idx := slices.IndexFunc(historicalData, func(ohlc *dataProviders.HistoricalOHLCV) bool {
			return ohlc.Date.Format(time.DateOnly) == date.Format(time.DateOnly)
		})

		if idx == -1 {
			if j != len(marketDays)-1 {
				logs.Success = append(logs.Success, fmt.Sprintf("%s {start=%s end=%s}",
					"NASDAQ 100", marketDays[0].Format(time.DateOnly), date.Format(time.DateOnly)))
			}

			ctx.Logger.Info(logs.Success[len(logs.Success)-1])

			break
		}

		payload := &pb.UpsertIndexStatRequest{
			IndexId: nasdaq.Id,
			Date:    date.Format(time.DateOnly),
			Open:    historicalData[idx].Open,
			Close:   historicalData[idx].Close,
			High:    historicalData[idx].High,
			Low:     historicalData[idx].Low,
		}

		if err = s.securityServiceClient.UpsertIndexStat(ctx, payload); err != nil {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s %s %v", "NASDAQ 100", date.Format(time.DateOnly), err))
			continue
		}
	}

	return logs, nil
}

func (s *usIndexStatsBackfiller) getNasdaqHistoricalData(ctx *gofr.Context, startDate, endDate time.Time) ([]*dataProviders.HistoricalOHLCV, error) {
	httpService := service.NewHTTPService("https://api.nasdaq.com", ctx.Logger, nil)
	apiName := "api/quote/NDX/historical"
	params := map[string]any{"assetclass": "index", "limit": "2000",
		"fromdate": startDate.Format(time.DateOnly), "todate": endDate.Format(time.DateOnly)}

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

	var historicalData = make([]*dataProviders.HistoricalOHLCV, 0, len(res.Data.TradesTable.Rows))

	for _, row := range res.Data.TradesTable.Rows {
		date, _ := time.Parse("01/02/2006", row.Date)
		open, _ := strconv.ParseFloat(strings.ReplaceAll(row.Open, ",", ""), 64)
		high, _ := strconv.ParseFloat(strings.ReplaceAll(row.High, ",", ""), 64)
		low, _ := strconv.ParseFloat(strings.ReplaceAll(row.Low, ",", ""), 64)
		close, _ := strconv.ParseFloat(strings.ReplaceAll(row.Close, ",", ""), 64)

		historicalData = append(historicalData, &dataProviders.HistoricalOHLCV{
			Date: date,
			OHLCVData: &dataProviders.OHLCVData{
				Open:   open,
				High:   high,
				Low:    low,
				Close:  close,
				Volume: 0,
			},
		})
	}

	return historicalData, nil
}
