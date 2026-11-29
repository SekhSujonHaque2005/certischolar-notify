package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime settings for the CertiScholar notification & mail engine.
type Config struct {
	HTTPPort            string
	RedisURL            string
	CoreInternalURL     string
	InternalEngineSecret string

	StreamName    string
	ConsumerGroup string
	ConsumerName  string
	DelayedZSet   string
	DLQStream     string
	KeyPrefix     string

	Concurrency           int
	MaxRetries            int
	BatchSize             int
	DispatchLockTTL       time.Duration
	HTTPWriteTimeout      time.Duration
	RedisPersistTimeout   time.Duration
	StreamBlockDuration   time.Duration
	AutoclaimInterval     time.Duration
	SchedulerPollInterval time.Duration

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

	SMSWebhookURL string
	SMSAPIKey     string
}

// Load reads configuration from environment variables with Upstash-safe defaults.
func Load() (*Config, error) {
	port := getEnv("PORT", "")
	if port == "" {
		port = getEnv("HTTP_PORT", "8081")
	}

	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = "worker-local"
	}

	cfg := &Config{
		HTTPPort:             port,
		RedisURL:             strings.TrimSpace(getEnv("REDIS_URL", "")),
		CoreInternalURL:      strings.TrimRight(getEnv("CORE_INTERNAL_URL", getEnv("DJANGO_API_URL", "http://localhost:8000")), "/"),
		InternalEngineSecret: strings.TrimSpace(getEnv("INTERNAL_ENGINE_SECRET", getEnv("CORE_INTERNAL_SECRET", ""))),

		StreamName:    getEnv("STREAM_NAME", "certischolar:notify:dispatch"),
		ConsumerGroup: getEnv("CONSUMER_GROUP", "certischolar-notify-workers"),
		ConsumerName:  getEnv("CONSUMER_NAME", "notify-"+hostname),
		DelayedZSet:   getEnv("DELAYED_ZSET", "certischolar:notify:delayed"),
		DLQStream:     getEnv("DLQ_STREAM", "certischolar:notify:dlq"),
		KeyPrefix:     strings.TrimRight(getEnv("KEY_PREFIX", "certischolar:notify"), ":"),

		Concurrency:           getEnvInt("CONCURRENCY", 5),
		MaxRetries:            getEnvInt("MAX_RETRIES", 5),
		BatchSize:             getEnvInt("BATCH_SIZE", 10),
		DispatchLockTTL:       getEnvDuration("DISPATCH_LOCK_TTL", 90*time.Second),
		HTTPWriteTimeout:      getEnvDuration("HTTP_WRITE_TIMEOUT", 15*time.Second),
		RedisPersistTimeout:   getEnvDuration("REDIS_PERSIST_TIMEOUT", 5*time.Second),
		StreamBlockDuration:   getEnvDuration("STREAM_BLOCK_DURATION", 30*time.Second),
		AutoclaimInterval:     getEnvDuration("AUTOCLAIM_INTERVAL", 30*time.Second),
		SchedulerPollInterval: getEnvDuration("SCHEDULER_POLL_INTERVAL", 15*time.Second),

		BrevoAPIKey:      strings.TrimSpace(getEnv("BREVO_API_KEY", "")),
		BrevoSenderEmail: getEnv("BREVO_SENDER_EMAIL", "noreply@certischolar.company"),
		BrevoSenderName:  getEnv("BREVO_SENDER_NAME", "CertiScholar"),
		BrevoBaseURL:     strings.TrimRight(getEnv("BREVO_BASE_URL", "https://api.brevo.com/v3"), "/"),

		MailjetAPIKey:      strings.TrimSpace(getEnv("MAILJET_API_KEY", "")),
		MailjetSecretKey:   strings.TrimSpace(getEnv("MAILJET_SECRET_KEY", "")),
		MailjetSenderEmail: getEnv("MAILJET_SENDER_EMAIL", "noreply@certischolar.company"),
		MailjetSenderName:  getEnv("MAILJET_SENDER_NAME", "CertiScholar"),
		MailjetBaseURL:     strings.TrimRight(getEnv("MAILJET_BASE_URL", "https://api.mailjet.com/v3.1"), "/"),

		ResendAPIKey:    strings.TrimSpace(getEnv("RESEND_API_KEY", "")),
		ResendFromEmail: getEnv("RESEND_FROM_EMAIL", "noreply@certischolar.company"),
		ResendFromName:  getEnv("RESEND_FROM_NAME", "CertiScholar"),
		ResendBaseURL:   strings.TrimRight(getEnv("RESEND_BASE_URL", "https://api.resend.com"), "/"),

		SMSWebhookURL: strings.TrimSpace(getEnv("SMS_WEBHOOK_URL", "")),
		SMSAPIKey:     strings.TrimSpace(getEnv("SMS_API_KEY", "")),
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
