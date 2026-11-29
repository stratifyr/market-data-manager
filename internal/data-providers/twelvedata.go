package dataproviders

import (
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"time"

	"gofr.dev/pkg/gofr"
)

type twelveDataClient struct {
	apiKey string
}

func NewTwelveDataClient(app *gofr.App) (*twelveDataClient, error) {
	app.AddHTTPService("twelve-data-api", "https://api.twelvedata.com")

	apiKey := app.Config.Get("TWELVE_DATA_API_KEY")
	if apiKey == "" {
		return nil, errors.New("missing TWELVE_DATA_API_KEY")
	}

	return &twelveDataClient{
		apiKey: apiKey,
	}, nil
}

func (c *twelveDataClient) EquityLTP(ctx *gofr.Context, symbols []string) (map[string]float64, error) {
	if len(symbols) > 1000 {
		return nil, errors.New("max limit is 1000 for bulk ltp fetch")
	}

	var ltpData = make(map[string]float64)

	for _, symbol := range symbols {
		err := func() error {
			params := map[string]any{"apikey": c.apiKey, "symbol": symbol}

			resp, err := ctx.GetHTTPService("twelve-data-api").Get(ctx, "price", params)
			if err != nil {
				return errors.New("failed GET /price, err: " + err.Error())
			}

			time.Sleep(8 * time.Second)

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
	if len(symbols) > 1000 {
		return nil, errors.New("max limit is 1000 for bulk ltp fetch")
	}

	var ohlcvData = make(map[string]*OHLCVData)

	for _, symbol := range symbols {
		err := func() error {
			params := map[string]any{"apikey": c.apiKey, "symbol": symbol}

			resp, err := ctx.GetHTTPService("twelve-data-api").Get(ctx, "quote", params)
			if err != nil {
				return errors.New("failed GET /quote, err: " + err.Error())
			}

			time.Sleep(8 * time.Second)

			defer resp.Body.Close()

			if resp.StatusCode != 200 {
				b, _ := io.ReadAll(resp.Body)

				return errors.New("non 200 resp GET /quote, resp: " + string(b))
			}

			var res struct {
				Open   string `json:"open"`
				High   string `json:"high"`
				Low    string `json:"low"`
				Close  string `json:"close"`
				Volume string `json:"volume"`
			}

			err = json.NewDecoder(resp.Body).Decode(&res)
			if err != nil {
				return errors.New("unexpected resp GET /quote, err: " + err.Error())
			}

			open, _ := strconv.ParseFloat(res.Open, 64)
			high, _ := strconv.ParseFloat(res.High, 64)
			low, _ := strconv.ParseFloat(res.Low, 64)
			close, _ := strconv.ParseFloat(res.Close, 64)
			vol, _ := strconv.ParseFloat(res.Volume, 64)

			ohlcvData[symbol] = &OHLCVData{
				Open:   open,
				High:   high,
				Low:    low,
				Close:  close,
				Volume: int(vol),
			}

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

	time.Sleep(8 * time.Second)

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

func (c *twelveDataClient) IndexValue(ctx *gofr.Context, indexNames []string) (map[string]float64, error) {
	return nil, nil
}

func (c *twelveDataClient) IndexOHLCV(ctx *gofr.Context, indexNames []string) (map[string]*OHLCVData, error) {
	return nil, nil
}

func (c *twelveDataClient) IndexHistoricalOHLCV(ctx *gofr.Context, indexName string, startDate, endDate time.Time) ([]*HistoricalOHLCV, error) {
	return nil, nil
}

func (c *twelveDataClient) ExchangeRate(ctx *gofr.Context) (float64, error) {
	params := map[string]any{"apikey": c.apiKey, "symbol": "USD/INR"}

	resp, err := ctx.GetHTTPService("twelve-data-api").Get(ctx, "exchange_rate", params)
	if err != nil {
		return 0, errors.New("failed GET /exchange_rate, err: " + err.Error())
	}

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
