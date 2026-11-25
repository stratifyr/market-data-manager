package dataproviders

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/base32"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"gofr.dev/pkg/gofr"
	"gofr.dev/pkg/gofr/logging"
	"gofr.dev/pkg/gofr/service"
)

const (
	batchSize    = 50
	rateLimitRPS = 1
)

type angelOneClient struct {
	clientID              string
	apiKey                string
	pin                   string
	totpSecret            string
	angelOneIDBySymbol    map[string]string
	angelOneIDByIndexName map[string]string
	accessToken           atomic.Value
}

func NewAngelOneSmartAPIClient(app *gofr.App) (*angelOneClient, error) {
	app.AddHTTPService("angelone-api", "https://apiconnect.angelone.in")

	clientID := app.Config.Get("ANGELONE_CLIENT_ID")
	if clientID == "" {
		return nil, errors.New("missing ANGELONE_CLIENT_ID")
	}

	apiKey := app.Config.Get("ANGELONE_API_KEY")
	if apiKey == "" {
		return nil, errors.New("missing ANGELONE_API_KEY")
	}

	pin := app.Config.Get("ANGELONE_PIN")
	if pin == "" {
		return nil, errors.New("missing ANGELONE_PIN")
	}

	totpSecret := app.Config.Get("ANGELONE_TOTP_SECRET")
	if totpSecret == "" {
		return nil, errors.New("missing ANGELONE_TOTP_SECRET")
	}

	angelOneIDBySymbol, err := extractAngelOneIDSymbolMappings(app.Logger())
	if err != nil {
		return nil, err
	}

	angelOneIDByIndexName, err := extractAngelOneIDIndexMappings(app.Logger())
	if err != nil {
		return nil, err
	}

	return &angelOneClient{
		clientID:              clientID,
		apiKey:                apiKey,
		pin:                   pin,
		totpSecret:            totpSecret,
		angelOneIDBySymbol:    angelOneIDBySymbol,
		angelOneIDByIndexName: angelOneIDByIndexName,
	}, nil
}

func (c *angelOneClient) EquityLTP(ctx *gofr.Context, symbols []string) (map[string]float64, error) {
	ltpData := make(map[string]float64, len(symbols))

	for start := 0; start < len(symbols); start += batchSize {
		end := min(start+batchSize, len(symbols))

		batch := symbols[start:end]

		ltp, err := c.fetchEquityLTP(ctx, batch)
		if err != nil {
			return nil, err
		}

		maps.Copy(ltpData, ltp)

		time.Sleep((1 / rateLimitRPS) * time.Second)
	}

	return ltpData, nil
}

func (c *angelOneClient) fetchEquityLTP(ctx *gofr.Context, symbols []string) (map[string]float64, error) {
	apiName := "rest/secure/angelbroking/market/v1/quote"
	accessToken, err := c.getAccessToken(ctx)
	if err != nil {
		return nil, err
	}

	var angelOneIDs = make([]string, len(symbols))
	for _, symbol := range symbols {
		angelOneIDs = append(angelOneIDs, c.angelOneIDBySymbol[symbol])
	}

	payload := map[string]any{
		"mode": "LTP",
		"exchangeTokens": map[string][]string{
			"NSE": angelOneIDs,
		},
	}

	body, _ := json.Marshal(payload)

	headers := map[string]string{
		"Content-Type":  "application/json",
		"Authorization": "Bearer " + accessToken,
		"X-PrivateKey":  c.apiKey,
	}

	resp, err := ctx.GetHTTPService("angelone-api").PostWithHeaders(ctx, apiName, nil, body, headers)
	if err != nil {
		return nil, fmt.Errorf("failed POST %s, err: %v", apiName, err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)

		return nil, fmt.Errorf("non 200 resp POST %s, resp: %s", apiName, string(b))
	}

	var res struct {
		Data struct {
			Fetched []struct {
				SymbolToken string  `json:"symbolToken"`
				LTP         float64 `json:"ltp"`
			} `json:"fetched"`
		} `json:"data"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp POST %s, err: %s", apiName, err)
	}

	ltpByAngelOneID := make(map[string]float64, len(res.Data.Fetched))

	for _, quote := range res.Data.Fetched {
		ltpByAngelOneID[quote.SymbolToken] = quote.LTP
	}

	ltpData := make(map[string]float64, len(symbols))

	for _, symbol := range symbols {
		angelOneID := c.angelOneIDBySymbol[symbol]

		ltp, ok := ltpByAngelOneID[angelOneID]
		if !ok {
			ctx.Warnf("missing data for %s, POST %s", symbol, apiName)
			continue
		}

		ltpData[symbol] = ltp
	}

	return ltpData, nil
}

func (c *angelOneClient) EquityOHLCV(ctx *gofr.Context, symbols []string) (map[string]*OHLCVData, error) {
	ohlcData := make(map[string]*OHLCVData, len(symbols))

	for start := 0; start < len(symbols); start += batchSize {
		end := min(start+batchSize, len(symbols))

		batch := symbols[start:end]

		ohlc, err := c.fetchEquityOHLC(ctx, batch)
		if err != nil {
			return nil, err
		}

		maps.Copy(ohlcData, ohlc)

		time.Sleep((1 / rateLimitRPS) * time.Second)
	}

	return ohlcData, nil
}

func (c *angelOneClient) fetchEquityOHLC(ctx *gofr.Context, symbols []string) (map[string]*OHLCVData, error) {
	apiName := "rest/secure/angelbroking/market/v1/quote"
	accessToken, err := c.getAccessToken(ctx)
	if err != nil {
		return nil, err
	}

	var angelOneIDs = make([]string, len(symbols))
	for _, symbol := range symbols {
		angelOneIDs = append(angelOneIDs, c.angelOneIDBySymbol[symbol])
	}

	payload := map[string]any{
		"mode": "FULL",
		"exchangeTokens": map[string][]string{
			"NSE": angelOneIDs,
		},
	}

	body, _ := json.Marshal(payload)

	headers := map[string]string{
		"Content-Type":  "application/json",
		"Authorization": "Bearer " + accessToken,
		"X-PrivateKey":  c.apiKey,
	}

	resp, err := ctx.GetHTTPService("angelone-api").PostWithHeaders(ctx, apiName, nil, body, headers)
	if err != nil {
		return nil, fmt.Errorf("failed POST %s, err: %v", apiName, err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)

		return nil, fmt.Errorf("non 200 resp POST %s, resp: %s", apiName, string(b))
	}

	var res struct {
		Data struct {
			Fetched []struct {
				SymbolToken string  `json:"symbolToken"`
				LTP         float64 `json:"ltp"`
				Open        float64 `json:"open"`
				High        float64 `json:"high"`
				Low         float64 `json:"low"`
				TradeVolume int     `json:"tradeVolume"`
			} `json:"fetched"`
		} `json:"data"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp POST %s, err: %s", apiName, err)
	}

	ohlcByAngelOneID := make(map[string]*OHLCVData, len(res.Data.Fetched))

	for _, quote := range res.Data.Fetched {
		ohlcByAngelOneID[quote.SymbolToken] = &OHLCVData{
			Open:   quote.Open,
			High:   quote.High,
			Low:    quote.Low,
			Close:  quote.LTP,
			Volume: quote.TradeVolume,
		}
	}

	ohlcData := make(map[string]*OHLCVData, len(symbols))

	for _, symbol := range symbols {
		angelOneID := c.angelOneIDBySymbol[symbol]

		ohlc, ok := ohlcByAngelOneID[angelOneID]
		if !ok {
			ctx.Warnf("missing data for %s, POST %s", symbol, apiName)
			continue
		}

		ohlcData[symbol] = ohlc
	}

	return ohlcData, nil
}

func (c *angelOneClient) EquityHistoricalOHLCV(ctx *gofr.Context, symbol string, startDate, endDate time.Time) ([]*HistoricalOHLCV, error) {
	apiName := "rest/secure/angelbroking/historical/v1/getCandleData"
	accessToken, err := c.getAccessToken(ctx)
	if err != nil {
		return nil, err
	}

	headers := map[string]string{
		"Content-Type":  "application/json",
		"Authorization": "Bearer " + accessToken,
		"X-PrivateKey":  c.apiKey,
		"X-UserType":    "USER",
		"X-SourceID":    "WEB",
		"X-MACAddress":  "mac-address",
	}

	payload := map[string]any{
		"exchange":    "NSE",
		"symboltoken": c.angelOneIDBySymbol[symbol],
		"interval":    "ONE_DAY",
		"fromdate":    startDate.Format(time.DateOnly) + " 00:00",
		"todate":      endDate.Format(time.DateOnly) + " 00:00",
	}

	body, _ := json.Marshal(payload)

	time.Sleep((1 / rateLimitRPS) * time.Second)

	resp, err := ctx.GetHTTPService("angelone-api").PostWithHeaders(ctx, apiName, nil, body, headers)
	if err != nil {
		return nil, fmt.Errorf("failed POST %s, err: %v", apiName, err)
	}

	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)

		return nil, fmt.Errorf("non 200 resp POST %s, resp: %s", apiName, string(b))
	}

	defer resp.Body.Close()

	var res struct {
		Data [][]any `json:"data"`
	}

	err = json.NewDecoder(resp.Body).Decode(&res)
	if err != nil || len(res.Data) == 0 {
		return nil, fmt.Errorf("unexpected resp POST %s, err: %v", apiName, err)
	}

	var historicalData = make([]*HistoricalOHLCV, len(res.Data))

	for i := range res.Data {
		data := res.Data[i]

		if len(data) != 6 {
			continue
		}

		date, _ := time.Parse(time.RFC3339, data[0].(string))

		historicalData[i] = &HistoricalOHLCV{
			Date: date,
			OHLCVData: &OHLCVData{
				Open:   data[1].(float64),
				High:   data[2].(float64),
				Low:    data[3].(float64),
				Close:  data[4].(float64),
				Volume: int(data[5].(float64)),
			},
		}
	}

	return historicalData, nil
}

func (c *angelOneClient) IndexValue(ctx *gofr.Context, indexNames []string) (map[string]float64, error) {
	apiName := "rest/secure/angelbroking/market/v1/quote"
	accessToken, err := c.getAccessToken(ctx)
	if err != nil {
		return nil, err
	}

	var angelOneIDs = make([]string, len(indexNames))
	for _, indexName := range indexNames {
		angelOneIDs = append(angelOneIDs, c.angelOneIDByIndexName[getAngelOneIndexName(indexName)])
	}

	payload := map[string]any{
		"mode": "LTP",
		"exchangeTokens": map[string][]string{
			"NSE": angelOneIDs,
		},
	}

	body, _ := json.Marshal(payload)

	headers := map[string]string{
		"Content-Type":  "application/json",
		"Authorization": "Bearer " + accessToken,
		"X-PrivateKey":  c.apiKey,
	}

	resp, err := ctx.GetHTTPService("angelone-api").PostWithHeaders(ctx, apiName, nil, body, headers)
	if err != nil {
		return nil, fmt.Errorf("failed POST %s, err: %v", apiName, err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)

		return nil, fmt.Errorf("non 200 resp POST %s, resp: %s", apiName, string(b))
	}

	var res struct {
		Data struct {
			Fetched []struct {
				SymbolToken string  `json:"symbolToken"`
				LTP         float64 `json:"ltp"`
			} `json:"fetched"`
		} `json:"data"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp POST %s, err: %s", apiName, err)
	}

	valueByAngelOneID := make(map[string]float64, len(res.Data.Fetched))

	for _, quote := range res.Data.Fetched {
		valueByAngelOneID[quote.SymbolToken] = quote.LTP
	}

	valueData := make(map[string]float64, len(indexNames))

	for _, indexName := range indexNames {
		angelOneID := c.angelOneIDByIndexName[getAngelOneIndexName(indexName)]

		ltp, ok := valueByAngelOneID[angelOneID]
		if !ok {
			ctx.Warnf("missing data for %s, POST %s", indexName, apiName)
			continue
		}

		valueData[indexName] = ltp
	}

	return valueData, nil
}

func (c *angelOneClient) IndexOHLCV(ctx *gofr.Context, indexNames []string) (map[string]*OHLCVData, error) {
	apiName := "rest/secure/angelbroking/market/v1/quote"
	accessToken, err := c.getAccessToken(ctx)
	if err != nil {
		return nil, err
	}

	var angelOneIDs = make([]string, len(indexNames))
	for _, indexName := range indexNames {
		angelOneIDs = append(angelOneIDs, c.angelOneIDByIndexName[getAngelOneIndexName(indexName)])
	}

	payload := map[string]any{
		"mode": "FULL",
		"exchangeTokens": map[string][]string{
			"NSE": angelOneIDs,
		},
	}

	body, _ := json.Marshal(payload)

	headers := map[string]string{
		"Content-Type":  "application/json",
		"Authorization": "Bearer " + accessToken,
		"X-PrivateKey":  c.apiKey,
	}

	resp, err := ctx.GetHTTPService("angelone-api").PostWithHeaders(ctx, apiName, nil, body, headers)
	if err != nil {
		return nil, fmt.Errorf("failed POST %s, err: %v", apiName, err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)

		return nil, fmt.Errorf("non 200 resp POST %s, resp: %s", apiName, string(b))
	}

	var res struct {
		Data struct {
			Fetched []struct {
				SymbolToken string  `json:"symbolToken"`
				LTP         float64 `json:"ltp"`
				Open        float64 `json:"open"`
				High        float64 `json:"high"`
				Low         float64 `json:"low"`
				TradeVolume int     `json:"tradeVolume"`
			} `json:"fetched"`
		} `json:"data"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp POST %s, err: %s", apiName, err)
	}

	ohlcByAngelOneID := make(map[string]*OHLCVData, len(res.Data.Fetched))

	for _, quote := range res.Data.Fetched {
		ohlcByAngelOneID[quote.SymbolToken] = &OHLCVData{
			Open:   quote.Open,
			High:   quote.High,
			Low:    quote.Low,
			Close:  quote.LTP,
			Volume: quote.TradeVolume,
		}
	}

	ohlcData := make(map[string]*OHLCVData, len(indexNames))

	for _, indexName := range indexNames {
		angelOneID := c.angelOneIDByIndexName[getAngelOneIndexName(indexName)]

		ohlc, ok := ohlcByAngelOneID[angelOneID]
		if !ok {
			ctx.Warnf("missing data for %s, POST %s", indexName, apiName)
			continue
		}

		ohlcData[indexName] = ohlc
	}

	return ohlcData, nil
}

func (c *angelOneClient) IndexHistoricalOHLCV(ctx *gofr.Context, indexName string, startDate, endDate time.Time) ([]*HistoricalOHLCV, error) {
	apiName := "rest/secure/angelbroking/historical/v1/getCandleData"
	accessToken, err := c.getAccessToken(ctx)
	if err != nil {
		return nil, err
	}

	headers := map[string]string{
		"Content-Type":  "application/json",
		"Authorization": "Bearer " + accessToken,
		"X-PrivateKey":  c.apiKey,
		"X-UserType":    "USER",
		"X-SourceID":    "WEB",
		"X-MACAddress":  "mac-address",
	}

	payload := map[string]any{
		"exchange":    "NSE",
		"symboltoken": c.angelOneIDByIndexName[getAngelOneIndexName(indexName)],
		"interval":    "ONE_DAY",
		"fromdate":    startDate.Format(time.DateOnly) + " 00:00",
		"todate":      endDate.Format(time.DateOnly) + " 00:00",
	}

	body, _ := json.Marshal(payload)

	time.Sleep((1 / rateLimitRPS) * time.Second)

	resp, err := ctx.GetHTTPService("angelone-api").PostWithHeaders(ctx, apiName, nil, body, headers)
	if err != nil {
		return nil, fmt.Errorf("failed POST %s, err: %v", apiName, err)
	}

	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)

		return nil, fmt.Errorf("non 200 resp POST %s, resp: %s", apiName, string(b))
	}

	defer resp.Body.Close()

	var res struct {
		Data [][]any `json:"data"`
	}

	err = json.NewDecoder(resp.Body).Decode(&res)
	if err != nil || len(res.Data) == 0 {
		return nil, fmt.Errorf("unexpected resp POST %s, err: %v", apiName, err)
	}

	var historicalData = make([]*HistoricalOHLCV, len(res.Data))

	for i := range res.Data {
		data := res.Data[i]

		if len(data) != 6 {
			continue
		}

		date, _ := time.Parse(time.RFC3339, data[0].(string))

		historicalData[i] = &HistoricalOHLCV{
			Date: date,
			OHLCVData: &OHLCVData{
				Open:   data[1].(float64),
				High:   data[2].(float64),
				Low:    data[3].(float64),
				Close:  data[4].(float64),
				Volume: int(data[5].(float64)),
			},
		}
	}

	return historicalData, nil
}

func (c *angelOneClient) getAccessToken(ctx *gofr.Context) (string, error) {
	token, ok := c.accessToken.Load().(string)
	if ok && !c.isTokenExpired(token) {
		return token, nil
	}

	newToken, err := c.generateAccessToken(ctx)
	if err != nil {
		return "", err
	}

	c.accessToken.Store(newToken)

	return newToken, nil
}

func (c *angelOneClient) isTokenExpired(tokenString string) bool {
	var claims jwt.MapClaims

	_, _, err := jwt.NewParser().ParseUnverified(tokenString, &claims)
	if err != nil {
		return true
	}

	exp, err := claims.GetExpirationTime()
	if err != nil {
		return true
	}

	return exp.Before(time.Now().UTC())
}

func (c *angelOneClient) generateAccessToken(ctx *gofr.Context) (string, error) {
	headers := map[string]string{"Content-Type": "application/json", "X-UserType": "USER",
		"X-SourceID": "WEB", "X-MACAddress": "mac-address", "X-PrivateKey": c.apiKey}

	payload := map[string]string{
		"clientcode": c.clientID,
		"password":   c.pin,
		"totp":       c.generateTOTP(),
	}

	body, _ := json.Marshal(payload)

	resp, err := ctx.GetHTTPService("angelone-api").PostWithHeaders(ctx, "rest/auth/angelbroking/user/v1/loginByPassword", nil, body, headers)
	if err != nil {
		return "", errors.New("failed POST /rest/auth/angelbroking/user/v1/loginByPassword, err: " + err.Error())
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)

		return "", fmt.Errorf("non 200 resp POST /rest/auth/angelbroking/user/v1/loginByPassword, resp: %s", string(b))
	}

	var res struct {
		Message string `json:"message"`
		Data    struct {
			JWTToken string `json:"jwtToken"`
		} `json:"data"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return "", fmt.Errorf("unexpected resp POST /rest/auth/angelbroking/user/v1/loginByPassword: %w", err)
	}

	if res.Message != "SUCCESS" {
		return "", fmt.Errorf("failed to generate access token, msg: %s", res.Message)
	}

	return res.Data.JWTToken, nil
}

func (c *angelOneClient) generateTOTP() string {
	now := time.Now()

	// If less than 5 seconds remain in the current TOTP window, wait for the next window.
	remaining := 30 - (now.Unix() % 30)

	if remaining <= 5 {
		time.Sleep(time.Duration(remaining+1) * time.Second)
		now = time.Now()
	}

	key, _ := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(c.totpSecret)
	counter := uint64(now.Unix() / 30)

	var counterBytes [8]byte
	binary.BigEndian.PutUint64(counterBytes[:], counter)

	mac := hmac.New(sha1.New, key)
	mac.Write(counterBytes[:])
	hash := mac.Sum(nil)

	offset := hash[len(hash)-1] & 0x0f

	code := (uint32(hash[offset])&0x7f)<<24 |
		(uint32(hash[offset+1])&0xff)<<16 |
		(uint32(hash[offset+2])&0xff)<<8 |
		(uint32(hash[offset+3]) & 0xff)

	return fmt.Sprintf("%06d", code%1000000)
}

func getAngelOneIndexName(indexName string) string {
	switch indexName {
	case "NIFTY 50":
		return "NIFTY"
	case "NIFTY NEXT 50":
		return "NIFTYNXT50"
	case "NIFTY SMALL CAP 250":
		return "NIFTY SMLCAP 250"
	case "NIFTY MIDSMALLCAP 400":
		return "NIFTY MIDSML 400"
	default:
		return indexName
	}
}

func extractAngelOneIDSymbolMappings(logger logging.Logger) (map[string]string, error) {
	httpService := service.NewHTTPService("https://margincalculator.angelone.in", logger, nil)
	apiName := "OpenAPI_File/files/OpenAPIScripMaster.json"

	resp, err := httpService.Get(context.TODO(), apiName, nil)
	if err != nil {
		return nil, fmt.Errorf("failed GET /%s, err: %v", apiName, err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)

		return nil, fmt.Errorf("non 200 resp GET /%s, err: %s", apiName, body)
	}

	var res []struct {
		Token    string `json:"token"`
		Symbol   string `json:"symbol"`
		Name     string `json:"name"`
		Exchange string `json:"exch_seg"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp GET /%s, err: %v", apiName, err)
	}

	var symbolToAngelOneID = make(map[string]string)

	for _, scrip := range res {
		if scrip.Exchange == "NSE" &&
			(strings.HasSuffix(scrip.Symbol, "-EQ") ||
				strings.HasSuffix(scrip.Symbol, "-BE") ||
				strings.HasSuffix(scrip.Symbol, "-RR")) {
			symbolToAngelOneID[scrip.Name] = scrip.Token
		}
	}

	return symbolToAngelOneID, nil
}

func extractAngelOneIDIndexMappings(logger logging.Logger) (map[string]string, error) {
	httpService := service.NewHTTPService("https://margincalculator.angelone.in", logger, nil)
	apiName := "OpenAPI_File/files/OpenAPIScripMaster.json"

	resp, err := httpService.Get(context.TODO(), apiName, nil)
	if err != nil {
		return nil, fmt.Errorf("failed GET /%s, err: %v", apiName, err)
	}

	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)

		return nil, fmt.Errorf("non 200 resp GET /%s, err: %s", apiName, body)
	}

	var res []struct {
		Token          string `json:"token"`
		Symbol         string `json:"symbol"`
		Name           string `json:"name"`
		InstrumentType string `json:"instrumenttype"`
		Exchange       string `json:"exch_seg"`
	}

	if err = json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return nil, fmt.Errorf("unexpected resp GET /%s, err: %v", apiName, err)
	}

	var indexNameToAngelOneID = make(map[string]string)

	for _, scrip := range res {
		if scrip.Exchange == "NSE" && scrip.InstrumentType == "AMXIDX" {
			indexNameToAngelOneID[scrip.Name] = scrip.Token
		}
	}

	return indexNameToAngelOneID, nil
}
