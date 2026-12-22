package engine

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

const maxErrorTextBytes = 16 * 1024

func recordableText(text string) string {
	kept := cutAtRune(text, maxErrorTextBytes+utf8.UTFMax)
	recordable := strings.ReplaceAll(strings.ToValidUTF8(kept, "\uFFFD"), "\x00", "\uFFFD")
	if len(kept) == len(text) && len(recordable) <= maxErrorTextBytes {
		return recordable
	}
	marker := fmt.Sprintf("... [truncated from %d bytes]", len(text))
	return cutAtRune(recordable, maxErrorTextBytes-len(marker)) + marker
}

func cutAtRune(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for back := range utf8.UTFMax {
		if utf8.RuneStart(text[limit-back]) {
			return text[:limit-back]
		}
	}
	return text[:limit]
}
