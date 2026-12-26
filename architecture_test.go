// SPDX-License-Identifier: MIT

package sessionbus_peers_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const (
	peersModule             = "github.com/sessionbus/grok-peer"
	sdkModule               = "github.com/antst/sessionbus/bus/sdk/go"
	sdkVersion              = "v0.5.17-0.20261226121051-2bd87143bc51"
	citationCount           = 20
	citationReachabilitySHA = "9acd760a81edb9647e9154f34c3bc236cf4b68b2756d7fbf8885e3feb778b170"
	factsHeader             = "> Historical source note: citations to pre-split Sessionbus paths resolve in\n> the Forgejo `ai/sessionbus` repository through its `legacy-*` branches.\n> Citations to product source resolve in the external repository and full\n> commit recorded by the split archive manifest. Host evidence paths are\n> immutable external artifacts, not repository paths."
)

func TestRepositoryBoundary(t *testing.T) {
	allowed := map[string]bool{
		".forgejo": true, ".git": true,
		".github": true, ".gitignore": true,
		".golangci.yml": true, "AGENTS.md": true, "LICENSE": true, "README.md": true,
		"RELEASE_VERSION":      true,
		"architecture_test.go": true, "version_test.go": true, "cmd": true,
		"docs": true, "go.mod": true, "go.sum": true, "grok": true,
		"scripts": true, "wrappers": true,
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !allowed[entry.Name()] {
			t.Errorf("path is outside the peers boundary: %s", entry.Name())
		}
	}
	for _, path := range []string{"internal", "wrappers/host", "wrappers/mcp", "scripts/cleanup-legacy", ".claude-plugin", "bus", "integrations", "deploy", "examples", ".specify", ".agents", ".codex-plugin", "hooks", "skills", "go.work", "go.work.sum", "Makefile"} {
		if _, err := os.Stat(filepath.FromSlash(path)); !os.IsNotExist(err) {
			t.Errorf("legacy or cross-repository path remains: %s", path)
		}
	}
	wantCommands := []string{"grok-peer"}
	gotCommands := directoryNames(t, "cmd")
	if !equalStrings(gotCommands, wantCommands) {
		t.Errorf("peer command roots = %v, want %v", gotCommands, wantCommands)
	}
	if got := directoryNames(t, "wrappers"); !equalStrings(got, []string{"grok"}) {
		t.Errorf("wrapper roots = %v, want [grok]", got)
	}
	if _, err := os.Stat(".github/workflows/release.yml"); !os.IsNotExist(err) {
		t.Fatal("initial peers root must not contain a release workflow")
	}
}

func TestModuleAndImportBoundary(t *testing.T) {
	module := read(t, "go.mod")
	if !bytes.Contains(module, []byte("module "+peersModule+"\n")) || !bytes.Contains(module, []byte(sdkModule+" "+sdkVersion+"\n")) {
		t.Fatalf("go.mod violates the peers module shape:\n%s", module)
	}
	if !bytes.Contains(module, []byte("github.com/sessionbus/peer-common v0.0.0-20261226133025-a2f50ba45947\n")) {
		t.Fatal("shared support must use the reviewed immutable module version")
	}
	if bytes.Contains(module, []byte("replace ")) {
		t.Fatal("peers go.mod contains a filesystem replacement")
	}
	for _, path := range []string{"go.work", "go.work.sum"} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s must not be committed", path)
		}
	}
	checkGoImports(t, ".", func(path, imported string) {
		if strings.HasPrefix(imported, "github.com/antst/sessionbus-peers") {
			t.Errorf("%s retains old monorepo import %s", path, imported)
		}
		if strings.HasPrefix(imported, "github.com/antst/sessionbus/bus/internal/") {
			t.Errorf("%s imports daemon internal package %s", path, imported)
		}
		if strings.HasPrefix(imported, "github.com/antst/sessionbus/") && imported != sdkModule && !strings.HasPrefix(imported, sdkModule+"/") {
			t.Errorf("%s imports non-SDK Sessionbus package %s", path, imported)
		}
		if strings.HasPrefix(imported, "github.com/antst/sessionbus/wrappers/") {
			t.Errorf("%s retains pre-split wrapper import %s", path, imported)
		}
	})
	command := exec.Command("go", "list", "-m", "all")
	command.Env = append(os.Environ(), "GOWORK=off")
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("independent peers module graph: %v\n%s", err, output)
	}
	for _, line := range bytes.Split(bytes.TrimSpace(output), []byte{'\n'}) {
		if bytes.Equal(line, []byte("github.com/antst/sessionbus")) {
			t.Fatalf("module graph contains the daemon root:\n%s", output)
		}
	}
}

func TestFactsHeadersAndReachabilityAudit(t *testing.T) {
	entries, err := os.ReadDir("docs/products")
	if err != nil {
		t.Fatal(err)
	}
	citationPattern := regexp.MustCompile("`([0-9a-f]{7,40}:[^`\\s]+)`")
	citations := make([]string, 0, citationCount)
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".md" {
			continue
		}
		path := filepath.Join("docs/products", entry.Name())
		body := read(t, path)
		lines := bytes.Split(body, []byte{'\n'})
		if len(lines) < 8 || len(lines[0]) == 0 || !bytes.Equal(bytes.Join(lines[2:7], []byte{'\n'}), []byte(factsHeader)) {
			t.Errorf("facts header is absent or misplaced: %s", path)
		}
		for _, match := range citationPattern.FindAllSubmatch(body, -1) {
			citations = append(citations, string(match[1]))
		}
	}
	sort.Strings(citations)
	digest := sha256.Sum256([]byte(strings.Join(citations, "\n") + "\n"))
	if len(citations) != citationCount || hex.EncodeToString(digest[:]) != citationReachabilitySHA {
		t.Fatalf("historical citations differ from the resolved split archive audit: count=%d sha256=%s", len(citations), hex.EncodeToString(digest[:]))
	}
}

func TestFormerBrandGuardForProductFacts(t *testing.T) {
	err := filepath.WalkDir("docs/products", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || filepath.Ext(path) != ".md" {
			return err
		}
		cleaned, cleanErr := removeHistoricalExceptions(read(t, path))
		if cleanErr != nil {
			t.Errorf("%s: %v", path, cleanErr)
			return nil
		}
		if containsFormerBrand(cleaned) {
			t.Errorf("former brand remains outside a fenced capture, evidence path, or commit-qualified citation: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestSPDXAndLicenseCoverage(t *testing.T) {
	if !bytes.Contains(read(t, "LICENSE"), []byte("MIT License")) {
		t.Fatal("root MIT license is missing")
	}
	if err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if ignoredDirectory(path) {
				return filepath.SkipDir
			}
			return nil
		}
		body := read(t, path)
		if bytes.Contains(body, []byte("SPDX-License-Identifier: "+"GPL")) {
			t.Errorf("GPL SPDX identifier remains in peers tree: %s", path)
		}
		if filepath.Ext(path) == ".go" && firstOrSecondLine(body) != "// SPDX-License-Identifier: MIT" {
			t.Errorf("Go source lacks MIT SPDX header: %s", path)
		}
		if filepath.Ext(path) == ".mjs" && firstOrSecondLine(body) != "// SPDX-License-Identifier: MIT" {
			t.Errorf("JavaScript source lacks MIT SPDX header: %s", path)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		"docs/designs/grok-0.5.0/legacy-lane-skill/scripts/lane-preflight",
	} {
		if firstOrSecondLine(read(t, path)) != "# SPDX-License-Identifier: MIT" {
			t.Errorf("shell source lacks MIT SPDX header: %s", path)
		}
	}
}

func TestRepositoryURLsAndRemovedPaths(t *testing.T) {
	for _, root := range []string{"grok", "scripts", "wrappers/README.md"} {
		if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if ignoredDirectory(path) {
					return filepath.SkipDir
				}
				return nil
			}
			body := read(t, path)
			if bytes.Contains(body, []byte("github.com/antst/sessionbus.git")) || bytes.Contains(body, []byte("integrations/opencode")) {
				t.Errorf("active peer asset points to pre-split repository path: %s", path)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRetainedManifestCommandReachability(t *testing.T) {
	// The plugin carries no helper definition: Grok reads a plugin's only in the leader,
	// with the environment of whichever launch started it. The installer registers the
	// helper in the user's Grok config instead.
	for _, path := range []string{"grok/.mcp.json", "grok/scripts"} {
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Errorf("Grok plugin still carries a helper definition: %s (%v)", path, err)
		}
	}
	skills, err := filepath.Glob("grok/skills/*/SKILL.md")
	if err != nil || len(skills) != 1 || skills[0] != "grok/skills/sessionbus/SKILL.md" {
		t.Fatalf("Grok generic skill inventory = %v (%v)", skills, err)
	}
	var plugin struct{ Name, Version string }
	if err := json.Unmarshal(read(t, "grok/.grok-plugin/plugin.json"), &plugin); err != nil {
		t.Fatal(err)
	}
	if plugin.Name != "sessionbus" || plugin.Version != "0.5.0" {
		t.Errorf("Grok native plugin identity changed: %#v", plugin)
	}
	if !bytes.Contains(read(t, "cmd/grok-peer/main.go"), []byte("grok.PrivateAlias")) {
		t.Error("Grok private alias must dispatch through the same binary")
	}
}

func TestGrokPackageAndInstallerBoundary(t *testing.T) {
	pack := read(t, "scripts/package-product")
	installer := read(t, "scripts/release/install-product")
	for _, exact := range []string{`case "$product" in grok) ;;`, `cp -R "$product/." "$stage/plugin/"`, `ln -s "$product-peer" "$stage/$product-peer-mcp"`, `cp "$product/README.md" "$stage/README.md"`} {
		if !bytes.Contains(pack, []byte(exact)) {
			t.Errorf("Grok archive recipe lacks %q", exact)
		}
	}
	// The helper's registration: only the managed marker is interpolated, by the client
	// which loads the session; the other seven Sessionbus names are constant empty.
	registration := `grok mcp add sessionbus -s user -e 'SESSIONBUS_GROK_MANAGED=${SESSIONBUS_GROK_MANAGED}' -e SESSIONBUS_GROUPS= -e SESSIONBUS_SESSION_NAME= -e SESSIONBUS_SOCKET= -e SESSIONBUS_LANE_SOCKET= -e SESSIONBUS_LAUNCH_TOKEN= -e SESSIONBUS_SESSION_ID= -e SESSIONBUS_LOCAL_KEY= -- "$root/grok-peer-mcp"`
	for _, exact := range []string{`case "$product" in grok) ;;`, `ln -sfn grok-peer "$root/grok-peer-mcp"`, `grok plugin uninstall sessionbus --keep-data`, `grok plugin install "$root/plugin" --trust`, registration} {
		if !bytes.Contains(installer, []byte(exact)) {
			t.Errorf("Grok archive installer lacks %q", exact)
		}
	}
	if bytes.Count(installer, []byte("${")) != 1 || bytes.Index(installer, []byte(registration)) < bytes.Index(installer, []byte(`grok plugin install "$root/plugin" --trust`)) {
		t.Error("Grok archive installer must register the helper last, with the managed marker as its only reference")
	}
	for _, removed := range []string{"internal/", "wrappers/pi", "wrappers/omp", "wrappers/pifamily", "docs/products/", "npm ", "qwen", "kilo", "opencode", "omp-peer", "pi-peer", "package-claude", "package-codex"} {
		if bytes.Contains(pack, []byte(removed)) || bytes.Contains(installer, []byte(removed)) {
			t.Errorf("Grok packaging references removed target %q", removed)
		}
	}
	if !bytes.Contains(read(t, "scripts/install-grok.sh"), []byte("https://github.com/sessionbus/grok-peer/releases/latest")) {
		t.Error("Grok bootstrap does not resolve releases from this repository")
	}
}

func TestReadmeIsTheSourceInstallAuthority(t *testing.T) {
	readme := read(t, "README.md")
	for _, exact := range []string{"scripts/package-product grok ./dist", "grok/README.md", "scripts/install-grok.sh", "`grok-peer-mcp`", "github.com/sessionbus/grok-peer", "docs/migration/FUNCTIONALITY-CHECKLIST.md"} {
		if !bytes.Contains(readme, []byte(exact)) {
			t.Errorf("README lacks %q", exact)
		}
	}
}

func checkGoImports(t *testing.T, root string, check func(string, string)) {
	t.Helper()
	if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if ignoredDirectory(path) {
				return filepath.SkipDir
			}
			return nil
		}
		if filepath.Ext(path) != ".go" {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, specification := range file.Imports {
			imported, err := strconv.Unquote(specification.Path.Value)
			if err != nil {
				return err
			}
			check(path, imported)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func ignoredDirectory(path string) bool {
	base := filepath.Base(path)
	return base == ".git" || base == "node_modules" || base == "dist" || base == "bin"
}

func removeHistoricalExceptions(body []byte) ([]byte, error) {
	evidence := regexp.MustCompile(`/home/antst/agentbus-evidence/[^\x60\s]+`)
	citation := regexp.MustCompile("`[0-9a-f]{7,40}:[^`]+`")
	cleaned := make([]byte, 0, len(body))
	fenced := false
	for _, line := range bytes.Split(body, []byte{'\n'}) {
		if bytes.HasPrefix(bytes.TrimSpace(line), []byte("```")) {
			fenced = !fenced
			continue
		}
		if fenced {
			continue
		}
		line = evidence.ReplaceAll(line, nil)
		line = citation.ReplaceAll(line, nil)
		cleaned = append(cleaned, line...)
		cleaned = append(cleaned, '\n')
	}
	if fenced {
		return nil, os.ErrInvalid
	}
	return cleaned, nil
}

func containsFormerBrand(body []byte) bool {
	lower := bytes.ToLower(body)
	for _, former := range [][]byte{
		[]byte("agent" + "bus"), []byte("agent" + "_sessions"),
		[]byte("agent" + "-sessions"),
	} {
		if bytes.Contains(lower, former) {
			return true
		}
	}
	words := bytes.Join(bytes.Fields(body), []byte{' '})
	return bytes.Contains(words, []byte("Agent "+"Sessions"))
}

func directoryNames(t *testing.T, path string) []string {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			names = append(names, entry.Name())
		}
	}
	sort.Strings(names)
	return names
}

func firstOrSecondLine(body []byte) string {
	lines := bytes.SplitN(body, []byte{'\n'}, 3)
	if len(lines) > 0 && bytes.HasPrefix(lines[0], []byte("#!")) && len(lines) > 1 {
		return string(lines[1])
	}
	if len(lines) > 0 {
		return string(lines[0])
	}
	return ""
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return body
}
