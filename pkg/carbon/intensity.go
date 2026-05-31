package carbon

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

type IntensityFactor struct {
	Region         string
	GramsCO2PerKWh float64
	Source         string
	UpdatedAt      time.Time
}

type cachedFactor struct {
	factor    *IntensityFactor
	expiresAt time.Time
}

type IntensityProvider interface {
	GetIntensity(region string) (*IntensityFactor, error)
	Refresh() error
}

type APIIntensityProvider struct {
	apiURL    string
	apiKey    string
	client    *http.Client
	mu        sync.RWMutex
	cache     map[string]*cachedFactor
	ttl       time.Duration
	overrides map[string]*IntensityFactor
}

func NewAPIIntensityProvider(apiURL, apiKey string) *APIIntensityProvider {
	return &APIIntensityProvider{
		apiURL:    apiURL,
		apiKey:    apiKey,
		client:    &http.Client{Timeout: 10 * time.Second},
		cache:     make(map[string]*cachedFactor),
		ttl:       time.Hour,
		overrides: make(map[string]*IntensityFactor),
	}
}

func (p *APIIntensityProvider) GetIntensity(region string) (*IntensityFactor, error) {
	p.mu.RLock()
	if override, ok := p.overrides[region]; ok {
		p.mu.RUnlock()
		return override, nil
	}
	if cached, ok := p.cache[region]; ok && time.Now().Before(cached.expiresAt) {
		factor := cached.factor
		p.mu.RUnlock()
		return factor, nil
	}
	p.mu.RUnlock()

	factor, err := p.fetchFromAPI(region)
	if err != nil {
		p.mu.RLock()
		if cached, ok := p.cache[region]; ok {
			factor := cached.factor
			p.mu.RUnlock()
			return factor, nil
		}
		p.mu.RUnlock()
		return nil, fmt.Errorf("carbon intensity: failed to get factor for region %s: %w", region, err)
	}

	p.mu.Lock()
	p.cache[region] = &cachedFactor{
		factor:    factor,
		expiresAt: time.Now().Add(p.ttl),
	}
	p.mu.Unlock()

	return factor, nil
}

func (p *APIIntensityProvider) fetchFromAPI(region string) (*IntensityFactor, error) {
	url := fmt.Sprintf("%s/carbon-intensity/latest?zone=%s", p.apiURL, region)
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}
	if p.apiKey != "" {
		req.Header.Set("auth-token", p.apiKey)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("carbon intensity API returned status %d", resp.StatusCode)
	}

	var result struct {
		CarbonIntensity float64 `json:"carbonIntensity"`
		Zone            string  `json:"zone"`
		UpdatedAt       string  `json:"updatedAt"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	updatedAt, _ := time.Parse(time.RFC3339, result.UpdatedAt)

	return &IntensityFactor{
		Region:         result.Zone,
		GramsCO2PerKWh: result.CarbonIntensity,
		Source:         "electricitymap-api",
		UpdatedAt:      updatedAt,
	}, nil
}

func (p *APIIntensityProvider) Refresh() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cache = make(map[string]*cachedFactor)
	return nil
}

func (p *APIIntensityProvider) SetOverride(region string, factor *IntensityFactor) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.overrides[region] = factor
}

func (p *APIIntensityProvider) SetTTL(ttl time.Duration) {
	p.ttl = ttl
}

type StaticIntensityProvider struct {
	factors   map[string]*IntensityFactor
	overrides map[string]*IntensityFactor
	mu        sync.RWMutex
}

func NewStaticIntensityProvider() *StaticIntensityProvider {
	now := time.Now()
	return &StaticIntensityProvider{
		factors: map[string]*IntensityFactor{
			"EU": {Region: "EU", GramsCO2PerKWh: 8, Source: "static-default", UpdatedAt: now},
			"US": {Region: "US", GramsCO2PerKWh: 400, Source: "static-default", UpdatedAt: now},
			"CN": {Region: "CN", GramsCO2PerKWh: 550, Source: "static-default", UpdatedAt: now},
			"IN": {Region: "IN", GramsCO2PerKWh: 700, Source: "static-default", UpdatedAt: now},
			"BR": {Region: "BR", GramsCO2PerKWh: 150, Source: "static-default", UpdatedAt: now},
			"JP": {Region: "JP", GramsCO2PerKWh: 450, Source: "static-default", UpdatedAt: now},
			"AU": {Region: "AU", GramsCO2PerKWh: 600, Source: "static-default", UpdatedAt: now},
			"GB": {Region: "GB", GramsCO2PerKWh: 230, Source: "static-default", UpdatedAt: now},
			"DE": {Region: "DE", GramsCO2PerKWh: 350, Source: "static-default", UpdatedAt: now},
			"FR": {Region: "FR", GramsCO2PerKWh: 60, Source: "static-default", UpdatedAt: now},
		},
		overrides: make(map[string]*IntensityFactor),
	}
}

func (p *StaticIntensityProvider) GetIntensity(region string) (*IntensityFactor, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if override, ok := p.overrides[region]; ok {
		return override, nil
	}

	if factor, ok := p.factors[region]; ok {
		return factor, nil
	}

	return nil, fmt.Errorf("carbon intensity: no static factor for region %s", region)
}

func (p *StaticIntensityProvider) Refresh() error {
	return nil
}

func (p *StaticIntensityProvider) SetOverride(region string, factor *IntensityFactor) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.overrides[region] = factor
}
