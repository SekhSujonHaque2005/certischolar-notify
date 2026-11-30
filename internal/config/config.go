package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime settings for the CertiScholar notification & mail engine.
type Config struct {
	HTTPPort             string
	RedisURL             string
	CoreInternalURL      string
	InternalEngineSecret string
	AllowHTTPOnly        bool

	StreamName      string
	ConsumerGroup   string
	ConsumerName    string
	DelayedZSet     string
	StatusRetryZSet string
	DLQStream       string
	ReconcileStream string
	KeyPrefix       string

	Concurrency           int
	MaxRetries            int
	BatchSize             int
	DispatchLockTTL       time.Duration
	HTTPWriteTimeout      time.Duration
	RedisPersistTimeout   time.Duration
	StreamBlockDuration   time.Duration
	AutoclaimInterval     time.Duration
	SchedulerPollInterval time.Duration
	OutboxReplayInterval  time.Duration

	BrevoAPIKey      string
	BrevoSenderEmail string
	BrevoSenderName  string
	BrevoBaseURL     string

	MailjetAPIKey      string
	MailjetSecretKey   string
	MailjetSenderEmail string
	MailjetSenderName  string
	MailjetBaseURL     string

	ResendAPIKey    string
	ResendFromEmail string
	ResendFromName  string
	ResendBaseURL   string

	SMSWebhookURL     string
	SMSAPIKey         string
	SMSSimulate       bool
	RequireSMSGateway bool
}

// Load reads configuration from environment variables (and optional .env in cwd)
// with Upstash-safe defaults.
func Load() (*Config, error) {
	loadDotEnv(".env")

	port := getEnv("PORT", "")
	if port == "" {
		port = getEnv("HTTP_PORT", "8081")
	}

	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "worker-local"
	}

	defaultFromEmail := getEnv("FROM_EMAIL", "noreply@certischolar.company")
	defaultFromName := getEnv("FROM_NAME", "CertiScholar")

	cfg := &Config{
		HTTPPort:             port,
		RedisURL:             strings.TrimSpace(getEnv("REDIS_URL", "")),
		CoreInternalURL:      strings.TrimRight(getEnv("CORE_INTERNAL_URL", getEnv("DJANGO_API_URL", "http://localhost:8000")), "/"),
		InternalEngineSecret: strings.TrimSpace(getEnv("INTERNAL_ENGINE_SECRET", "")),
		AllowHTTPOnly:        getEnvBool("NOTIFY_ALLOW_HTTP_ONLY", false),

		StreamName:      getEnv("STREAM_NAME", "certischolar:notify:dispatch"),
		ConsumerGroup:   getEnv("CONSUMER_GROUP", "certischolar-notify-workers"),
		ConsumerName:    getEnv("CONSUMER_NAME", "notify-"+hostname),
		DelayedZSet:     getEnv("DELAYED_ZSET", "certischolar:notify:delayed"),
		StatusRetryZSet: getEnv("STATUS_RETRY_ZSET", "certischolar:notify:status_retry"),
		DLQStream:       getEnv("DLQ_STREAM", "certischolar:notify:dlq"),
		ReconcileStream: getEnv("RECONCILE_STREAM", "certischolar:notify:reconcile"),
		KeyPrefix:       strings.TrimRight(getEnv("KEY_PREFIX", "certischolar:notify"), ":"),

		Concurrency:           getEnvInt("CONCURRENCY", 5),
		MaxRetries:            getEnvInt("MAX_RETRIES", 5),
		BatchSize:             getEnvInt("BATCH_SIZE", 10),
		DispatchLockTTL:       getEnvDuration("DISPATCH_LOCK_TTL", 90*time.Second),
		HTTPWriteTimeout:      getEnvDuration("HTTP_WRITE_TIMEOUT", 15*time.Second),
		RedisPersistTimeout:   getEnvDuration("REDIS_PERSIST_TIMEOUT", 5*time.Second),
		StreamBlockDuration:   getEnvDuration("STREAM_BLOCK_DURATION", 30*time.Second),
		AutoclaimInterval:     getEnvDuration("AUTOCLAIM_INTERVAL", 30*time.Second),
		SchedulerPollInterval: getEnvDuration("SCHEDULER_POLL_INTERVAL", 15*time.Second),
		OutboxReplayInterval:  getEnvDuration("OUTBOX_REPLAY_INTERVAL", 60*time.Second),

		BrevoAPIKey:      strings.TrimSpace(getEnv("BREVO_API_KEY", "")),
		BrevoSenderEmail: getFirstEnv(defaultFromEmail, "BREVO_SENDER_EMAIL", "BREVO_FROM_EMAIL"),
		BrevoSenderName:  getFirstEnv(defaultFromName, "BREVO_SENDER_NAME", "BREVO_FROM_NAME"),
		BrevoBaseURL:     strings.TrimRight(getEnv("BREVO_BASE_URL", "https://api.brevo.com/v3"), "/"),

		MailjetAPIKey:      strings.TrimSpace(getEnv("MAILJET_API_KEY", "")),
		MailjetSecretKey:   strings.TrimSpace(getEnv("MAILJET_SECRET_KEY", "")),
		MailjetSenderEmail: getFirstEnv(defaultFromEmail, "MAILJET_SENDER_EMAIL", "MAILJET_FROM_EMAIL"),
		MailjetSenderName:  getFirstEnv(defaultFromName, "MAILJET_SENDER_NAME", "MAILJET_FROM_NAME"),
		MailjetBaseURL:     strings.TrimRight(getEnv("MAILJET_BASE_URL", "https://api.mailjet.com/v3.1"), "/"),

		ResendAPIKey:    strings.TrimSpace(getEnv("RESEND_API_KEY", "")),
		ResendFromEmail: getFirstEnv(defaultFromEmail, "RESEND_FROM_EMAIL", "RESEND_SENDER_EMAIL"),
		ResendFromName:  getFirstEnv(defaultFromName, "RESEND_FROM_NAME", "RESEND_SENDER_NAME"),
		ResendBaseURL:   strings.TrimRight(getEnv("RESEND_BASE_URL", "https://api.resend.com"), "/"),

		SMSWebhookURL:     strings.TrimSpace(getEnv("SMS_WEBHOOK_URL", "")),
		SMSAPIKey:         strings.TrimSpace(getEnv("SMS_API_KEY", "")),
		SMSSimulate:       getEnvBool("SMS_SIMULATE", false),
		RequireSMSGateway: getEnvBool("REQUIRE_SMS_GATEWAY", false),
	}

	if cfg.Concurrency < 1 {
		cfg.Concurrency = 1
	}
	if cfg.BatchSize < 1 {
		cfg.BatchSize = 10
	}
	if cfg.MaxRetries < 1 {
		cfg.MaxRetries = 5
	}
	if cfg.RedisURL != "" && cfg.DispatchLockTTL <= cfg.HTTPWriteTimeout+cfg.RedisPersistTimeout {
		return nil, fmt.Errorf("DISPATCH_LOCK_TTL must exceed HTTP_WRITE_TIMEOUT plus REDIS_PERSIST_TIMEOUT")
	}
	if cfg.HTTPPort == "" {
		return nil, fmt.Errorf("HTTP_PORT must not be empty")
	}
	return cfg, nil
}

// ProcessedKey returns the Redis key used to record idempotent completion of an outbox ID.
func (c *Config) ProcessedKey(outboxID string) string {
	return c.KeyPrefix + ":processed:" + outboxID
}

// LockKey returns the distributed dispatch lock key for an outbox ID.
func (c *Config) LockKey(outboxID string) string {
	return c.KeyPrefix + ":lock:" + outboxID
}

// QuotaKey returns the daily exhaustion short-circuit key for a provider.
func (c *Config) QuotaKey(providerName string) string {
	return c.KeyPrefix + ":exhausted:" + providerName
}

func getFirstEnv(fallback string, keys ...string) string {
	for _, k := range keys {
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			return v
		}
	}
	return fallback
}

func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.Trim(strings.TrimSpace(v), `"'`)
		if k != "" && os.Getenv(k) == "" {
			_ = os.Setenv(k, v)
		}
	}
	_ = scanner.Err()
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return parsed
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}

func getEnvBool(key string, fallback bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return fallback
	}
}
