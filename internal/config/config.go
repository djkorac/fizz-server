package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all configurable values for the fizz-server, read from
// environment variables with sensible defaults.
type Config struct {
	PepperSecret    string
	TrustedIPHeader string
	DBPath          string
	Addr            string
	DebugAddr       string
	GroupTTL        time.Duration
	UserTTL         time.Duration
	MaxGroupSize    int
	MaxConnsPerIP   int
	WSRateLimit     int
	RegisterRate    float64
	RegisterBurst   int
	GroupRate        float64
	GroupBurst      int
	ValidateRate    float64
	ValidateBurst   int
	WSUpgradeRate   float64
	WSUpgradeBurst  int
	WSAuthRate      float64
	WSAuthBurst     int
	TouchInterval   time.Duration
}

// Load reads all configuration from environment variables, applies defaults,
// validates required values, and returns the result. It returns an error on
// invalid or missing required values.
func Load(logger *slog.Logger) (Config, error) {
	pepperSecret := os.Getenv("FIZZ_PEPPER_SECRET")
	if len(pepperSecret) < 32 { //nolint:mnd
		return Config{}, fmt.Errorf("FIZZ_PEPPER_SECRET must be at least 32 characters (use a long random string for HMAC token hashing)")
	}

	trustedIPHeader := os.Getenv("FIZZ_REAL_IP_HEADER")
	if trustedIPHeader != "" {
		logger.Info("trusting header for client IP resolution", "header", trustedIPHeader)
	} else {
		logger.Info("using direct connection IP (RemoteAddr) for rate limiting")
	}

	dbPath := os.Getenv("FIZZ_DB_PATH")
	if dbPath == "" {
		dbPath = "fizz.db"
	}
	addr := os.Getenv("FIZZ_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	debugAddr := os.Getenv("FIZZ_DEBUG_ADDR")
	if debugAddr == "" {
		debugAddr = "127.0.0.1:9091"
	}

	var firstErr error
	mustInt := func(key string, def int) int {
		v, err := envInt(key, def)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		return v
	}
	mustFloat := func(key string, def float64) float64 {
		v, err := envFloat(key, def)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		return v
	}

	cfg := Config{
		PepperSecret:    pepperSecret,
		TrustedIPHeader: trustedIPHeader,
		DBPath:          dbPath,
		Addr:            addr,
		DebugAddr:       debugAddr,
		GroupTTL:        time.Duration(mustInt("FIZZ_GROUP_TTL_HOURS", 168)) * time.Hour,
		UserTTL:         time.Duration(mustInt("FIZZ_USER_TTL_HOURS", 168)) * time.Hour,
		MaxGroupSize:    mustInt("FIZZ_MAX_GROUP_SIZE", 50),
		MaxConnsPerIP:   mustInt("FIZZ_MAX_CONNS_PER_IP", 10),
		WSRateLimit:     mustInt("FIZZ_WS_RATE_LIMIT", 30),
		RegisterRate:    mustFloat("FIZZ_REGISTER_RATE_PER_MIN", 1),
		RegisterBurst:   mustInt("FIZZ_REGISTER_BURST", 2),
		GroupRate:       mustFloat("FIZZ_GROUP_RATE_PER_MIN", 10),
		GroupBurst:      mustInt("FIZZ_GROUP_BURST", 5),
		ValidateRate:    mustFloat("FIZZ_VALIDATE_RATE_PER_MIN", 10),
		ValidateBurst:   mustInt("FIZZ_VALIDATE_BURST", 3),
		WSUpgradeRate:   mustFloat("FIZZ_WS_UPGRADE_RATE_PER_MIN", 10),
		WSUpgradeBurst:  mustInt("FIZZ_WS_UPGRADE_BURST", 3),
		WSAuthRate:      mustFloat("FIZZ_WS_AUTH_RATE_PER_MIN", 5),
		WSAuthBurst:     mustInt("FIZZ_WS_AUTH_BURST", 3),
		TouchInterval:   time.Duration(mustInt("FIZZ_TOUCH_INTERVAL_MINUTES", 60)) * time.Minute,
	}
	if firstErr != nil {
		return Config{}, firstErr
	}
	return cfg, nil
}

func envFloat(key string, def float64) (float64, error) {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid %s: %w", key, err)
		}
		return f, nil
	}
	return def, nil
}

func envInt(key string, def int) (int, error) {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return 0, fmt.Errorf("invalid %s: %w", key, err)
		}
		return n, nil
	}
	return def, nil
}
