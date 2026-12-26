// SPDX-License-Identifier: MIT

package grok

import (
	"slices"
	"testing"
)

func TestModelCatalogRequiresAuthenticatedOutput(t *testing.T) {
	const table = "Default model: grok-4.6\n\nAvailable models:\n  * grok-4.6 (default)\n  - grok-4.5\n"
	if models, err := parseModelCatalog("You are not authenticated.\n\n" + table); err == nil || models != nil {
		t.Fatalf("logged-out placeholder table accepted: %v, %v", models, err)
	}
	if models, err := parseModelCatalog(table); err != nil || !slices.Equal(models, []string{"grok-4.6", "grok-4.5"}) {
		t.Fatalf("native model table: %v, %v", models, err)
	}
}
