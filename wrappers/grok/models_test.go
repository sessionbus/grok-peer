// SPDX-License-Identifier: MIT

package grok

import (
	"slices"
	"testing"
)

func TestModelCatalogRequiresAuthenticatedOutput(t *testing.T) {
	const table = "Default model: grok-4.6\n\nAvailable models:\n  * grok-4.6 (default)\n  - grok-4.5\n"
	for _, test := range []struct {
		name   string
		prefix string
	}{
		{name: "unauthenticated", prefix: "You are not authenticated.\n\n"},
		{name: "conflicting authentication", prefix: "You are logged in with grok.com.\nYou are not authenticated.\n\n"},
		{name: "unknown diagnostic", prefix: "You are logged in with another service.\n\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if models, err := parseModelCatalog(test.prefix + table); err == nil || models != nil {
				t.Fatalf("expected the catalog to be refused: %v, %v", models, err)
			}
		})
	}
	for _, test := range []struct {
		name   string
		prefix string
	}{
		{name: "bare table"},
		{name: "signed-in account", prefix: "You are logged in with grok.com.\n\n"},
		{name: "API key", prefix: "You are using XAI_API_KEY.\n\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if models, err := parseModelCatalog(test.prefix + table); err != nil || !slices.Equal(models, []string{"grok-4.6", "grok-4.5"}) {
				t.Fatalf("native model table: %v, %v", models, err)
			}
		})
	}
}
