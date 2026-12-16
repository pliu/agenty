package session

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

type Options struct {
	Binding  Binding `json:"-"`
	Policy   string  `json:"policy"`
	Provider string  `json:"provider"`
	Model    string  `json:"model"`
	Mode     string  `json:"mode"`
	Title    string  `json:"title"`
}

const (
	MaxTitleRunes = 80
	MaxKeyBytes   = 128
)

var ErrInvalidOptions = errors.New("invalid session options")

// PromptTitle derives a default session title from its first prompt.
func PromptTitle(text string) string {
	title := []rune(strings.Join(strings.Fields(text), " "))
	return string(title[:min(len(title), MaxTitleRunes)])
}

func validTitle(title string) bool {
	return utf8.RuneCountInString(title) <= MaxTitleRunes && !strings.ContainsRune(title, 0)
}

func (opts *Options) Normalize() error {
	if opts.Mode == "" {
		opts.Mode = ModeInteractive
	}
	if opts.Mode != ModeInteractive && opts.Mode != ModeOneShot {
		return fmt.Errorf("%w: expected interactive or one-shot", ErrInvalidOptions)
	}
	if opts.Policy == "" {
		opts.Policy = PolicyAsk
		if opts.Mode == ModeOneShot {
			opts.Policy = PolicyBypass
		}
	}
	if opts.Policy != PolicyAsk && !(opts.Mode == ModeOneShot && opts.Policy == PolicyBypass) {
		return fmt.Errorf("%w: expected ask, or bypass for one-shot only", ErrInvalidOptions)
	}
	opts.Model = strings.TrimSpace(opts.Model)
	opts.Title = strings.TrimSpace(opts.Title)
	if len(opts.Model) > 128 || !validTitle(opts.Title) || strings.ContainsRune(opts.Model, 0) {
		return fmt.Errorf("%w: invalid model or title", ErrInvalidOptions)
	}
	return nil
}
