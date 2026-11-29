package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadSupportsFromAliasesAndDotEnv(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	err := os.WriteFile(envPath, []byte(
		"# test env\n"+
			"FROM_EMAIL=default@certischolar.company\n"+
			"FROM_NAME=Certischolar\n"+
			"BREVO_FROM_EMAIL=brevo@certischolar.company\n"+
			"MAILJET_FROM_EMAIL=mailjet@certischolar.company\n",
	), 0o600)
	if err != nil {
		t.Fatalf("write temp env: %v", err)
	}

	origWD, _ := os.Getwd()
	if err := os.Chdir(dir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	defer func() { _ = os.Chdir(origWD) }()

	for _, k := range []string{"FROM_EMAIL", "FROM_NAME", "BREVO_SENDER_EMAIL", "BREVO_FROM_EMAIL", "MAILJET_SENDER_EMAIL", "MAILJET_FROM_EMAIL", "RESEND_FROM_EMAIL", "RESEND_FROM_NAME"} {
		t.Setenv(k, "")
	}

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.BrevoSenderEmail != "brevo@certischolar.company" {
		t.Fatalf("expected BREVO_FROM_EMAIL override, got %q", cfg.BrevoSenderEmail)
	}
	if cfg.MailjetSenderEmail != "mailjet@certischolar.company" {
		t.Fatalf("expected MAILJET_FROM_EMAIL override, got %q", cfg.MailjetSenderEmail)
	}
	if cfg.ResendFromEmail != "default@certischolar.company" || cfg.BrevoSenderName != "Certischolar" {
		t.Fatalf("expected FROM_EMAIL/FROM_NAME fallback, got email=%q name=%q", cfg.ResendFromEmail, cfg.BrevoSenderName)
	}
}
