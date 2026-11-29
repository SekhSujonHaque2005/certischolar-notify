package privacy

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	// Matches 12-digit Aadhaar patterns with optional spaces or hyphens (e.g., 1234 5678 9012).
	aadhaarRe = regexp.MustCompile(`\b[2-9][0-9]{3}[\s\-]?[0-9]{4}[\s\-]?[0-9]{4}\b`)
	// Matches explicit sensitive academic/financial labels followed by figures.
	sensitiveFieldRe = regexp.MustCompile(`(?i)\b(aadhaar|aadhar|annual\s*income|family\s*income|cgpa|marks?\s*obtained|percentage\s*scored)\s*[:=]\s*[^\s,;]{1,24}`)
)

// ValidateOutboundContent enforces SRS FR-10.1 privacy: emails and SMS alerts must never
// embed raw Aadhaar numbers, student marks/CGPA figures, or household income figures.
func ValidateOutboundContent(fields ...string) error {
	for _, field := range fields {
		if field == "" {
			continue
		}
		if aadhaarRe.MatchString(field) {
			return fmt.Errorf("SRS FR-10.1 violation: outbound payload appears to contain an Aadhaar number")
		}
		if sensitiveFieldRe.MatchString(field) {
			return fmt.Errorf("SRS FR-10.1 violation: outbound payload appears to contain restricted marks, income, or Aadhaar data")
		}
	}
	return nil
}

// MaskRecipient obscures local parts or middle phone digits for structured logs.
func MaskRecipient(value string) string {
	v := strings.TrimSpace(value)
	if at := strings.IndexByte(v, '@'); at > 1 {
		return v[:2] + "***" + v[at:]
	}
	if len(v) >= 7 {
		return v[:3] + "****" + v[len(v)-2:]
	}
	return "***"
}
