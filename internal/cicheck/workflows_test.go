package cicheck

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const (
	checkoutRef = "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"
	setupGoRef  = "actions/setup-go@b7ad1dad31e06c5925ef5d2fc7ad053ef454303e"

	gitleaksImage = "ghcr.io/gitleaks/gitleaks@sha256:c00b6bd0aeb3071cbcb79009cb16a60dd9e0a7c60e2be9ab65d25e6bc8abbb7f"
	truffleImage  = "ghcr.io/trufflesecurity/trufflehog@sha256:deb2af10659a488a14d262a323addcde099d99827a1cf1dc4e93c17915c39f08"
)

var (
	commitPinnedUse = regexp.MustCompile(`^[^@[:space:]]+@[0-9a-f]{40}$`)
	usesLine        = regexp.MustCompile(`(?m)^\s*uses:\s*([^\s#]+)`)
	writePermission = regexp.MustCompile(`(?m)^\s*[a-z-]+:\s*write\s*(?:#.*)?$`)
	digestImage     = regexp.MustCompile(`ghcr\.io/[^\s]+@sha256:[0-9a-f]{64}`)
)

func TestWorkflowGuardrails(t *testing.T) {
	root := projectRoot(t)
	ci := readWorkflow(t, root, "ci.yml")
	security := readWorkflow(t, root, "security.yml")

	checkCommonWorkflow(t, "ci.yml", ci, 1)
	checkCommonWorkflow(t, "security.yml", security, 2)
	checkGoWorkflow(t, ci)
	checkSecurityWorkflow(t, security)
}

func checkCommonWorkflow(t *testing.T, name, workflow string, jobs int) {
	t.Helper()

	for _, required := range []string{
		"  pull_request:\n",
		"  push:\n",
		"      - main\n",
		"  workflow_dispatch:\n",
		"permissions:\n  contents: read\n",
		"  cancel-in-progress: true\n",
	} {
		mustContain(t, name, workflow, required)
	}
	mustCount(t, name, workflow, "    runs-on: ubuntu-latest\n", jobs)
	mustCount(t, name, workflow, "    timeout-minutes:", jobs)

	for _, forbidden := range []string{
		"pull_request_target",
		"${{ secrets.",
		"${{ github.token }}",
		"@main",
		"@master",
		":latest",
	} {
		mustNotContain(t, name, workflow, forbidden)
	}
	if writePermission.MatchString(workflow) {
		t.Fatalf("%s grants a write permission", name)
	}

	uses := usesLine.FindAllStringSubmatch(workflow, -1)
	if len(uses) == 0 {
		t.Fatalf("%s contains no actions", name)
	}
	for _, match := range uses {
		if !commitPinnedUse.MatchString(match[1]) {
			t.Fatalf("%s action is not pinned to a full commit SHA: %q", name, match[1])
		}
	}
}

func checkGoWorkflow(t *testing.T, workflow string) {
	t.Helper()

	for _, required := range []string{
		"  group: ci-${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}\n",
		"      GOTOOLCHAIN: local\n",
		"      HECATON_POSTGRES_TEST_DSN_FILE: \"\"\n",
		"      OPENAI_API_KEY: \"\"\n",
		"          fetch-depth: 1\n",
		"          persist-credentials: false\n",
		"          cache: true\n",
		"          cache-dependency-path: go.sum\n",
		"          check-latest: false\n",
		"          go-version-file: go.mod\n",
		"        run: go mod verify\n",
		"gofmt -l",
		"        run: go vet ./...\n",
		"        run: go test -race -count=1 ./...\n",
		"go build -trimpath -o \"${build_dir}/codex-gateway\" ./cmd/codex-gateway",
		"go build -trimpath -o \"${build_dir}/reliability-harness\" ./cmd/reliability-harness",
	} {
		mustContain(t, "ci.yml", workflow, required)
	}
	mustCount(t, "ci.yml", workflow, checkoutRef, 1)
	mustCount(t, "ci.yml", workflow, setupGoRef, 1)
	mustCount(t, "ci.yml", workflow, "persist-credentials: false", 1)
	if len(usesLine.FindAllStringSubmatch(workflow, -1)) != 2 {
		t.Fatal("ci.yml must use only checkout and setup-go")
	}
}

func checkSecurityWorkflow(t *testing.T, workflow string) {
	t.Helper()

	for _, required := range []string{
		"  schedule:\n",
		"    - cron: \"17 4 * * 0\"\n",
		"  group: security-${{ github.workflow }}-${{ github.event.pull_request.number || github.ref }}\n",
		"            --read-only \\\n",
		"            --cap-drop=ALL \\\n",
		"            --security-opt=no-new-privileges:true \\\n",
		"            --user \"$(id -u):$(id -g)\" \\\n",
		"            --env HOME=/tmp \\\n",
		"            --volume \"${GITHUB_WORKSPACE}:/repo:ro\" \\\n",
	} {
		mustContain(t, "security.yml", workflow, required)
	}
	mustCount(t, "security.yml", workflow, checkoutRef, 2)
	mustCount(t, "security.yml", workflow, "fetch-depth: 0", 2)
	mustCount(t, "security.yml", workflow, "persist-credentials: false", 2)
	mustCount(t, "security.yml", workflow, "--read-only", 2)
	mustCount(t, "security.yml", workflow, "--cap-drop=ALL", 2)
	mustCount(t, "security.yml", workflow, "--security-opt=no-new-privileges:true", 2)
	mustCount(t, "security.yml", workflow, "--pids-limit=256", 2)
	mustCount(t, "security.yml", workflow, "--user \"$(id -u):$(id -g)\"", 2)
	mustCount(t, "security.yml", workflow, "--volume \"${GITHUB_WORKSPACE}:/repo:ro\"", 2)
	mustCount(t, "security.yml", workflow, "--network=none", 1)
	mustCount(t, "security.yml", workflow, gitleaksImage, 1)
	mustCount(t, "security.yml", workflow, truffleImage, 1)

	images := digestImage.FindAllString(workflow, -1)
	if len(images) != 2 {
		t.Fatalf("security.yml must contain exactly two digest-pinned scanner images; got %d", len(images))
	}
	if len(usesLine.FindAllStringSubmatch(workflow, -1)) != 2 {
		t.Fatal("security.yml must use only the two checkout steps")
	}

	gitleaksStart := strings.Index(workflow, "  gitleaks:\n")
	truffleStart := strings.Index(workflow, "  trufflehog:\n")
	if gitleaksStart < 0 || truffleStart <= gitleaksStart {
		t.Fatal("security.yml must contain ordered Gitleaks and TruffleHog jobs")
	}
	gitleaksJob := workflow[gitleaksStart:truffleStart]
	truffleJob := workflow[truffleStart:]
	for _, required := range []string{gitleaksImage, "--network=none", "detect --source /repo --redact --verbose --no-banner"} {
		mustContain(t, "Gitleaks job", gitleaksJob, required)
	}
	for _, required := range []string{truffleImage, "git file:///repo --only-verified --fail --no-update --no-color"} {
		mustContain(t, "TruffleHog job", truffleJob, required)
	}
	mustNotContain(t, "TruffleHog job", truffleJob, "--network=none")
	for _, forbidden := range []string{"GITHUB_TOKEN", "--privileged", "--env-file", ":latest"} {
		mustNotContain(t, "security.yml", workflow, forbidden)
	}
}

func projectRoot(t *testing.T) string {
	t.Helper()

	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	for {
		if info, statErr := os.Stat(filepath.Join(dir, "go.mod")); statErr == nil && !info.IsDir() {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("could not locate project root containing go.mod")
		}
		dir = parent
	}
}

func readWorkflow(t *testing.T, root, name string) string {
	t.Helper()

	data, err := os.ReadFile(filepath.Join(root, ".github", "workflows", name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(data)
}

func mustContain(t *testing.T, name, value, required string) {
	t.Helper()
	if !strings.Contains(value, required) {
		t.Fatalf("%s is missing required invariant %q", name, required)
	}
}

func mustNotContain(t *testing.T, name, value, forbidden string) {
	t.Helper()
	if strings.Contains(value, forbidden) {
		t.Fatalf("%s contains forbidden value %q", name, forbidden)
	}
}

func mustCount(t *testing.T, name, value, needle string, want int) {
	t.Helper()
	if got := strings.Count(value, needle); got != want {
		t.Fatalf("%s contains %q %d times; want %d", name, needle, got, want)
	}
}
