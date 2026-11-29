package jobprocessors

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	client "github.com/stratifyr/security-service-client"
	"github.com/stratifyr/security-service-proto/go/pb"
	"gofr.dev/pkg/gofr"
	"gofr.dev/pkg/gofr/service"
)

type usIndicesLoader struct {
	securityServiceClient client.SecurityServiceClient
}

func NewUsIndicesLoader(securityServiceClient client.SecurityServiceClient) JobProcessor {
	return &usIndicesLoader{
		securityServiceClient: securityServiceClient,
	}
}

func (l *usIndicesLoader) Process(ctx *gofr.Context) (logs *Logs, err error) {
	logs = initializeJobLogs(LoadUsIndices)
	defer func() { recordJobCompletionLogs(logs, err) }()

	securities, err := l.securityServiceClient.GetSecurities(ctx)
	if err != nil {
		return logs, err
	}

	var securityIDBySymbol = make(map[string]int32)

	for i := range securities {
		securityIDBySymbol[securities[i].Symbol] = securities[i].Id
	}

	var symbols []string

	symbols, err = l.getNasdaq100Constituents(ctx)
	if err != nil {
		return logs, err
	}

	var securityIDs []int32

	for _, symbol := range symbols {
		securityID, ok := securityIDBySymbol[symbol]
		if !ok {
			logs.Errors = append(logs.Errors, fmt.Sprintf("%s %s security id not found", "NASDAQ 100", symbol))
			continue
		}

		securityIDs = append(securityIDs, securityID)
	}

	payload := &pb.UpsertIndexRequest{
		Exchange:    ExchangeNASDAQ,
		Name:        "NASDAQ 100",
		SecurityIds: securityIDs,
	}

	if err = l.securityServiceClient.UpsertIndex(ctx, payload); err != nil {
		return logs, err
	}

	logs.Success = append(logs.Success, fmt.Sprintf("%s {count=%d, symbols=%s}", "NASDAQ 100", len(symbols), strings.Join(symbols, ",")))
	ctx.Logger.Info(logs.Success[len(logs.Success)-1])

	return logs, nil
}

func (l *usIndicesLoader) getNasdaq100Constituents(ctx *gofr.Context) ([]string, error) {
	httpService := service.NewHTTPService("https://api.nasdaq.com", ctx.Logger, nil)
	apiName := "api/quote/list-type/nasdaq100"

	headers := map[string]string{
		"User-Agent": "Mozilla/5.0",
		"Accept":     "application/json, text/plain, */*",
	}

	resp, err := httpService.GetWithHeaders(ctx, apiName, nil, headers)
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
			Data struct {
				Rows []struct {
					Symbol        string `json:"symbol"`
					CompanyName   string `json:"companyName"`
					MarketCap     string `json:"marketCap"`
					LastSalePrice string `json:"lastSalePrice"`
				} `json:"rows"`
			} `json:"data"`
		} `json:"data"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp GET /%s, err: %v", apiName, err)
	}

	var symbols = make([]string, 0, len(res.Data.Data.Rows))

	for _, row := range res.Data.Data.Rows {
		symbols = append(symbols, row.Symbol)
	}

	return symbols, nil
}
