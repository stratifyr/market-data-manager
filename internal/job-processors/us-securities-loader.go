package jobprocessors

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	client "github.com/stratifyr/security-service-client"
	"github.com/stratifyr/security-service-proto/go/pb"
	"gofr.dev/pkg/gofr"
	"gofr.dev/pkg/gofr/service"
)

type usSecuritiesLoader struct {
	securityServiceClient client.SecurityServiceClient
}

func NewUSSecuritiesLoader(securityServiceClient client.SecurityServiceClient) JobProcessor {
	return &usSecuritiesLoader{
		securityServiceClient: securityServiceClient,
	}
}

func (l *usSecuritiesLoader) Process(ctx *gofr.Context) (logs *Logs, err error) {
	logs = initializeJobLogs(LoadUsSecurities)
	defer func() { recordJobCompletionLogs(logs, err) }()

	securities, err := l.getNasdaq100Securities(ctx)
	if err != nil {
		return logs, err
	}

	for _, payload := range securities {
		if err = l.securityServiceClient.UpsertSecurity(ctx, payload); err != nil {
			return logs, err
		}

		logs.Success = append(logs.Success, fmt.Sprintf("%s {industry=%s, name=%s, ffs=%d}",
			payload.Symbol, payload.Industry, payload.Name, payload.FreeFloatShares))
		ctx.Logger.Info(logs.Success[len(logs.Success)-1])
	}

	return logs, nil
}

func (l *usSecuritiesLoader) getNasdaq100Securities(ctx *gofr.Context) ([]*pb.UpsertSecurityRequest, error) {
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

	var securities = make([]*pb.UpsertSecurityRequest, 0, len(res.Data.Data.Rows))

	for _, c := range res.Data.Data.Rows {
		var (
			volume   float64
			industry string
		)

		if err = func() error {
			apiName = fmt.Sprintf("api/quote/%s/summary?assetclass=stocks", c.Symbol)

			resp, err = httpService.GetWithHeaders(ctx, apiName, nil, headers)
			if err != nil {
				return fmt.Errorf("failed GET /%s, err: %v", apiName, err)
			}

			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)

				return fmt.Errorf("non 200 resp GET /%s, resp: %s", apiName, string(body))
			}

			var res2 struct {
				Data struct {
					SummaryData struct {
						Sector struct {
							Value string `json:"value"`
						} `json:"Sector"`
						ShareVolume struct {
							Value string `json:"value"`
						} `json:"ShareVolume"`
					} `json:"summaryData"`
				} `json:"data"`
			}

			if err = json.NewDecoder(resp.Body).Decode(&res2); err != nil {
				return fmt.Errorf("unexpected resp GET /%s, err: %v", apiName, err)
			}

			switch res2.Data.SummaryData.Sector.Value {
			case "Technology":
				industry = "Information Technology"
			case "Health Care":
				industry = "Healthcare"
			case "Telecommunications":
				industry = "Telecommunication"
			case "Industrials":
				industry = "Capital Goods"
			case "Consumer Discretionary":
				industry = "Consumer Services"
			case "Consumer Staples":
				industry = "Fast Moving Consumer Goods"
			case "Basic Materials":
				industry = "Chemicals"
			case "Energy":
				industry = "Oil Gas & Consumable Fuels"
			default:
				industry = res2.Data.SummaryData.Sector.Value
			}

			volume, _ = strconv.ParseFloat(res2.Data.SummaryData.ShareVolume.Value, 64)

			return nil
		}(); err != nil {
			return nil, err
		}

		name := c.CompanyName
		name = strings.ReplaceAll(name, "(DE)", "")
		name = strings.ReplaceAll(name, "Common Stock", "")
		name = strings.ReplaceAll(name, "Ordinary Shares", "")
		name = strings.ReplaceAll(name, "Class A", "")
		name = strings.ReplaceAll(name, "Class A", "")
		name = strings.ReplaceAll(name, ".", "")
		name = strings.ReplaceAll(name, ",", "")
		name = strings.TrimSpace(name)

		marketCap, _ := strconv.ParseFloat(strings.ReplaceAll(c.MarketCap, ",", ""), 64)
		ltp, _ := strconv.ParseFloat(strings.TrimPrefix(c.LastSalePrice, "$"), 64)

		security := &pb.UpsertSecurityRequest{
			Exchange:        ExchangeNASDAQ,
			Isin:            c.Symbol,
			Symbol:          c.Symbol,
			Industry:        industry,
			Name:            name,
			Image:           "",
			Ltp:             ltp,
			Volume:          int64(volume),
			FreeFloatShares: int64(marketCap / ltp),
		}

		securities = append(securities, security)
	}

	return securities, nil
}
