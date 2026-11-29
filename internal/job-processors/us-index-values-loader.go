package jobprocessors

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/stratifyr/security-service-proto/go/pb"
	"gofr.dev/pkg/gofr"
	"gofr.dev/pkg/gofr/service"

	client "github.com/stratifyr/security-service-client"
)

type usIndexValuesLoader struct {
	securityServiceClient client.SecurityServiceClient
}

func NewUsIndexValuesLoader(securityServiceClient client.SecurityServiceClient) JobProcessor {
	return &usIndexValuesLoader{securityServiceClient: securityServiceClient}
}

func (l *usIndexValuesLoader) Process(ctx *gofr.Context) (logs *Logs, err error) {
	logs = initializeJobLogs(LoadUsIndexValues)
	defer func() { recordJobCompletionLogs(logs, err) }()

	indices, err := l.securityServiceClient.GetIndices(ctx)
	if err != nil {
		return logs, err
	}

	var (
		indexNames = make([]string, 0, len(indices))
	)

	for i := range indices {
		if indices[i].Exchange == ExchangeNASDAQ {
			indexNames = append(indexNames, indices[i].Name)
		}
	}

	httpService := service.NewHTTPService("https://api.nasdaq.com", ctx.Logger, nil)
	apiName := "api/quote/NDX/info?assetclass=index"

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
			PrimaryData struct {
				LastSalePrice string `json:"lastSalePrice"`
			} `json:"primaryData"`
		} `json:"data"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp GET /%s, err: %v", apiName, err)
	}

	value, _ := strconv.ParseFloat(strings.ReplaceAll(res.Data.PrimaryData.LastSalePrice, ",", ""), 64)

	payload := &pb.UpsertIndexRequest{Name: "NASDAQ 100", Value: value}

	if err = l.securityServiceClient.UpsertIndex(ctx, payload); err != nil {
		logs.Errors = append(logs.Errors, fmt.Sprint("NASDAQ 100", err))
		return logs, err
	}

	logs.Success = append(logs.Success, fmt.Sprintf("%s {val=%0.2f}", "NASDAQ 100", value))
	ctx.Logger.Info(logs.Success[len(logs.Success)-1])

	return logs, nil
}
