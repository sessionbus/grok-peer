// SPDX-License-Identifier: MIT

package grok

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/sessionbus/peer-common/modelcatalog"
)

func (*Wrapper) Models(ctx context.Context) ([]string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return nil, err
	}
	path := grokExecutable(nativeEnvironment(), cwd)
	output, err := modelcatalog.Output(modelcatalog.Command(ctx, path, "models"))
	if err != nil {
		return nil, err
	}
	return parseModelCatalog(string(output))
}

func parseModelCatalog(output string) ([]string, error) {
	var models []string
	isCatalog := false
	for line := range strings.SplitSeq(output, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case line == "":
		case !isCatalog && (line == "You are logged in with grok.com." || line == "You are using XAI_API_KEY."):
		case strings.HasPrefix(line, "Default model:") && !isCatalog:
		case line == "Available models:" && !isCatalog:
			isCatalog = true
		case isCatalog && (strings.HasPrefix(line, "- ") || strings.HasPrefix(line, "* ")):
			id := strings.TrimSuffix(line[2:], " (default)")
			if id == "" || strings.ContainsAny(id, " \t") {
				return nil, errors.New("invalid Grok model ID")
			}
			models = append(models, id)
		default:
			return nil, errors.New("Grok did not return an authenticated model catalog")
		}
	}
	if !isCatalog {
		return nil, errors.New("Grok model catalog missing")
	}
	return models, nil
}
