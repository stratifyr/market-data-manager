package dataproviders

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"gofr.dev/pkg/gofr"
)

const backOffTime = 8 * time.Second

type twelveDataClient struct {
	apiKey string
}

func NewTwelveDataClient(app *gofr.App) (*twelveDataClient, error) {
	app.AddHTTPService("twelve-data-api", "https://api.twelvedata.com")
	app.AddHTTPService("nasdaq-api", "https://api.nasdaq.com")

	apiKey := app.Config.Get("TWELVE_DATA_API_KEY")
	if apiKey == "" {
		return nil, errors.New("missing TWELVE_DATA_API_KEY")
	}

	return &twelveDataClient{
		apiKey: apiKey,
	}, nil
}

func (c *twelveDataClient) EquityLTP(ctx *gofr.Context, symbols []string) (map[string]float64, error) {
	nasdaqData, err := c.getLTPFromNasdaqAPI(ctx, symbols)
	if err != nil {
		return nil, err
	}

	var ltpData = make(map[string]float64)

	for symbol, price := range nasdaqData {
		if price > 0 {
			ltpData[symbol] = price
		}
	}

	var missingSymbols = make([]string, 0, len(symbols))

	for _, symbol := range symbols {
		if _, ok := ltpData[symbol]; !ok {
			missingSymbols = append(missingSymbols, symbol)
		}
	}

	for _, symbol := range missingSymbols {
		err := func() error {
			params := map[string]any{"apikey": c.apiKey, "symbol": symbol}

			resp, err := ctx.GetHTTPService("twelve-data-api").Get(ctx, "price", params)
			if err != nil {
				return errors.New("failed GET /price, err: " + err.Error())
			}

			time.Sleep(backOffTime)

			defer resp.Body.Close()

			if resp.StatusCode != 200 {
				b, _ := io.ReadAll(resp.Body)

				return errors.New("non 200 resp GET /price, resp: " + string(b))
			}

			var res struct {
				Price string `json:"price"`
			}

			err = json.NewDecoder(resp.Body).Decode(&res)
			if err != nil {
				return errors.New("unexpected resp GET /price, err: " + err.Error())
			}

			ltpData[symbol], _ = strconv.ParseFloat(res.Price, 64)

			return nil
		}()

		if err != nil {
			return nil, err
		}
	}

	return ltpData, nil
}

func (c *twelveDataClient) EquityOHLCV(ctx *gofr.Context, symbols []string) (map[string]*OHLCVData, error) {
	nasdaqData, err := c.getOHLCVFromNasdaqAPI(ctx, symbols)
	if err != nil {
		return nil, err
	}

	var ohlcvData = make(map[string]*OHLCVData)

	for symbol, ohlcv := range nasdaqData {
		if ohlcv != nil {
			ohlcvData[symbol] = ohlcv
		}
	}

	var missingSymbols = make([]string, 0, len(symbols))

	for _, symbol := range symbols {
		if _, ok := ohlcvData[symbol]; !ok {
			missingSymbols = append(missingSymbols, symbol)
		}
	}

	targetDate := time.Now().AddDate(0, 0, -1)

	for _, symbol := range missingSymbols {
		err := func() error {
			data, err := c.EquityHistoricalOHLCV(ctx, symbol, targetDate, targetDate)
			if err != nil {
				return err
			}

			ohlcvData[symbol] = data[0].OHLCVData

			return nil
		}()

		if err != nil {
			return nil, err
		}
	}

	return ohlcvData, nil
}

func (c *twelveDataClient) EquityHistoricalOHLCV(ctx *gofr.Context, symbol string, startDate, endDate time.Time) ([]*HistoricalOHLCV, error) {
	params := map[string]any{"apikey": c.apiKey, "symbol": symbol, "interval": "1day",
		"start_date": startDate.Format(time.DateOnly), "end_date": endDate.AddDate(0, 0, 1).Format(time.DateOnly)}

	resp, err := ctx.GetHTTPService("twelve-data-api").Get(ctx, "time_series", params)
	if err != nil {
		return nil, errors.New("failed GET /time_series, err: " + err.Error())
	}

	time.Sleep(backOffTime)

	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)

		return nil, errors.New("non 200 resp GET /time_series, resp: " + string(b))
	}

	defer resp.Body.Close()

	var res struct {
		Values []*struct {
			Date   string `json:"datetime"`
			Open   string `json:"open"`
			High   string `json:"high"`
			Low    string `json:"low"`
			Close  string `json:"close"`
			Volume string `json:"volume"`
		}
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, errors.New("unexpected resp GET /time_series, err: " + err.Error())
	}

	var historicalData = make([]*HistoricalOHLCV, len(res.Values))

	for i, value := range res.Values {
		date, _ := time.Parse(time.DateOnly, value.Date)
		open, _ := strconv.ParseFloat(value.Open, 64)
		high, _ := strconv.ParseFloat(value.High, 64)
		low, _ := strconv.ParseFloat(value.Low, 64)
		close, _ := strconv.ParseFloat(value.Close, 64)
		vol, _ := strconv.ParseFloat(value.Volume, 64)

		historicalData[i] = &HistoricalOHLCV{
			Date: date,
			OHLCVData: &OHLCVData{
				Open:   open,
				High:   high,
				Low:    low,
				Close:  close,
				Volume: int(vol),
			},
		}
	}

	return historicalData, nil
}

func (c *twelveDataClient) IndexValue(ctx *gofr.Context, _ []string) (map[string]float64, error) {
	apiName := "api/quote/NDX/info?assetclass=index"
	headers := map[string]string{"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/plain, */*"}

	resp, err := ctx.GetHTTPService("nasdaq-api").GetWithHeaders(ctx, apiName, nil, headers)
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

	return map[string]float64{"NASDAQ 100": value}, nil
}

func (c *twelveDataClient) IndexOHLCV(ctx *gofr.Context, _ []string) (map[string]*OHLCVData, error) {
	apiName := "api/quote/NDX/historical"
	date := time.Now().AddDate(0, 0, -1)
	params := map[string]any{"assetclass": "index", "limit": "1", "fromdate": date.Format(time.DateOnly),
		"todate": date.AddDate(0, 0, 1).Format(time.DateOnly)}
	headers := map[string]string{"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/plain, */*"}

	resp, err := ctx.GetHTTPService("nasdaq-api").GetWithHeaders(ctx, apiName, params, headers)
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

	ohlcv := &OHLCVData{
		Open:   open,
		High:   high,
		Low:    low,
		Close:  close,
		Volume: 0,
	}

	return map[string]*OHLCVData{"NASDAQ 100": ohlcv}, nil
}

func (c *twelveDataClient) IndexHistoricalOHLCV(ctx *gofr.Context, _ string, startDate, endDate time.Time) ([]*HistoricalOHLCV, error) {
	apiName := "api/quote/NDX/historical"
	params := map[string]any{"assetclass": "index", "limit": "2000", "fromdate": startDate.Format(time.DateOnly),
		"todate": endDate.Format(time.DateOnly)}
	headers := map[string]string{"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/plain, */*"}

	resp, err := ctx.GetHTTPService("nasdaq-api").GetWithHeaders(ctx, apiName, params, headers)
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

	var historicalData = make([]*HistoricalOHLCV, 0, len(res.Data.TradesTable.Rows))

	for _, row := range res.Data.TradesTable.Rows {
		date, _ := time.Parse("01/02/2006", row.Date)
		open, _ := strconv.ParseFloat(strings.ReplaceAll(row.Open, ",", ""), 64)
		high, _ := strconv.ParseFloat(strings.ReplaceAll(row.High, ",", ""), 64)
		low, _ := strconv.ParseFloat(strings.ReplaceAll(row.Low, ",", ""), 64)
		close, _ := strconv.ParseFloat(strings.ReplaceAll(row.Close, ",", ""), 64)

		historicalData = append(historicalData, &HistoricalOHLCV{
			Date: date,
			OHLCVData: &OHLCVData{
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

func (c *twelveDataClient) ExchangeRate(ctx *gofr.Context) (float64, error) {
	params := map[string]any{"apikey": c.apiKey, "symbol": "USD/INR"}

	resp, err := ctx.GetHTTPService("twelve-data-api").Get(ctx, "exchange_rate", params)
	if err != nil {
		return 0, errors.New("failed GET /exchange_rate, err: " + err.Error())
	}

	time.Sleep(backOffTime)

	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)

		return 0, errors.New("non 200 resp GET /exchange_rate, resp: " + string(b))
	}

	defer resp.Body.Close()

	var res struct {
		Rate float64 `json:"rate"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return 0, errors.New("unexpected resp GET /exchange_rate, err: " + err.Error())
	}

	return res.Rate, nil
}

func (c *twelveDataClient) getLTPFromNasdaqAPI(ctx *gofr.Context, symbols []string) (map[string]float64, error) {
	apiName := "api/quote/list-type/nasdaq100"
	headers := map[string]string{"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/plain, */*"}

	resp, err := ctx.GetHTTPService("nasdaq-api").GetWithHeaders(ctx, apiName, nil, headers)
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
					LastSalePrice string `json:"lastSalePrice"`
				} `json:"rows"`
			} `json:"data"`
		} `json:"data"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp GET /%s, err: %v", apiName, err)
	}

	var symbolsMap = make(map[string]struct{})
	for _, symbol := range symbols {
		symbolsMap[symbol] = struct{}{}
	}

	var ltpData = make(map[string]float64)

	for _, row := range res.Data.Data.Rows {
		if _, ok := symbolsMap[row.Symbol]; ok {
			ltp, _ := strconv.ParseFloat(strings.TrimPrefix(strings.ReplaceAll(row.LastSalePrice, ",", ""), "$"), 64)
			ltpData[row.Symbol] = ltp
		}
	}

	return ltpData, nil
}

func (c *twelveDataClient) getOHLCVFromNasdaqAPI(ctx *gofr.Context, symbols []string) (map[string]*OHLCVData, error) {
	date := time.Now().AddDate(0, 0, -1)
	params := map[string]any{"assetclass": "stocks", "limit": "1", "fromdate": date.Format(time.DateOnly),
		"todate": date.AddDate(0, 0, 1).Format(time.DateOnly)}
	headers := map[string]string{"User-Agent": "Mozilla/5.0", "Accept": "application/json, text/plain, */*"}

	var historicalData = make(map[string]*OHLCVData)

	for _, symbol := range symbols {
		if err := func() error {
			apiName := fmt.Sprintf("api/quote/%s/historical", symbol)

			time.Sleep(time.Second)

			resp, err := ctx.GetHTTPService("nasdaq-api").GetWithHeaders(ctx, apiName, params, headers)
			if err != nil {
				return fmt.Errorf("failed GET /%s, err: %v", apiName, err)
			}

			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				body, _ := io.ReadAll(resp.Body)

				return fmt.Errorf("non 200 resp GET /%s, resp: %s", apiName, string(body))
			}

			var res struct {
				Data struct {
					TradesTable struct {
						Rows []struct {
							Date   string `json:"date"`
							Open   string `json:"open"`
							High   string `json:"high"`
							Low    string `json:"low"`
							Close  string `json:"close"`
							Volume string `json:"volume"`
						} `json:"rows"`
					} `json:"tradesTable"`
				} `json:"data"`
			}

			if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
				return fmt.Errorf("unexpected resp GET /%s, err: %v", apiName, err)
			}

			if len(res.Data.TradesTable.Rows) == 0 {
				return nil
			}

			row := res.Data.TradesTable.Rows[0]

			open, _ := strconv.ParseFloat(strings.TrimPrefix(strings.ReplaceAll(row.Open, ",", ""), "$"), 64)
			high, _ := strconv.ParseFloat(strings.TrimPrefix(strings.ReplaceAll(row.High, ",", ""), "$"), 64)
			low, _ := strconv.ParseFloat(strings.TrimPrefix(strings.ReplaceAll(row.Low, ",", ""), "$"), 64)
			close, _ := strconv.ParseFloat(strings.TrimPrefix(strings.ReplaceAll(row.Close, ",", ""), "$"), 64)
			vol, _ := strconv.ParseFloat(strings.ReplaceAll(row.Volume, ",", ""), 64)

			historicalData[symbol] = &OHLCVData{
				Open:   open,
				High:   high,
				Low:    low,
				Close:  close,
				Volume: int(vol),
			}

			return nil
		}(); err != nil {
			return nil, err
		}
	}

	return historicalData, nil
}
