#!/usr/bin/env bash

set -euo pipefail
umask 077

if [[ "$#" -ne 0 ]]; then
  printf 'usage: %s\n' "$0" >&2
  exit 2
fi

for required_command in docker git go gofmt rg shasum; do
  if ! command -v "${required_command}" >/dev/null 2>&1; then
    printf 'required command is unavailable: %s\n' "${required_command}" >&2
    exit 1
  fi
done

script_directory="$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repository_root="$(git -C "${script_directory}" rev-parse --show-toplevel)"
cd "${repository_root}"

if [[ "$(git rev-parse --show-toplevel)" != "${repository_root}" ]]; then
  printf 'certificate runner is not inside the expected Git repository\n' >&2
  exit 1
fi

# The certificate is intentionally fake-only. Remove ambient state that could
# activate a live model, persistent PostgreSQL test, or developer Codex login.
unset OPENAI_API_KEY RESPONSES_OPENAI_API_KEY RESPONSES_OPENAI_API_KEY_FILE
unset GATEWAY_API_TOKEN POSTGRES_DSN POSTGRES_DSN_FILE PGPASSWORD PGUSER
unset HECATON_POSTGRES_TEST_DSN_FILE CODEX_HOME
unset HECATON_RESPONSES_CERTIFICATE HECATON_RESPONSES_CERTIFICATE_HOLD

required_go_version="$(awk '$1 == "go" { print $2; exit }' go.mod)"
bootstrap_go_version="$(GOTOOLCHAIN=local go env GOVERSION)"
if [[ "${bootstrap_go_version}" != "go${required_go_version}" ]]; then
  bootstrap_go_path="$(GOTOOLCHAIN=local go env GOPATH)"
  bootstrap_go_os="$(GOTOOLCHAIN=local go env GOHOSTOS)"
  bootstrap_go_arch="$(GOTOOLCHAIN=local go env GOHOSTARCH)"
  cached_toolchain_bin="${bootstrap_go_path}/pkg/mod/golang.org/toolchain@v0.0.1-go${required_go_version}.${bootstrap_go_os}-${bootstrap_go_arch}/bin"
  if [[ ! -x "${cached_toolchain_bin}/go" ]]; then
    printf 'required Go %s is not installed or cached; refusing to download it\n' "${required_go_version}" >&2
    exit 1
  fi
  PATH="${cached_toolchain_bin}:${PATH}"
  export PATH
fi
export GOTOOLCHAIN=local
if [[ "$(go env GOVERSION)" != "go${required_go_version}" ]]; then
  printf 'selected Go toolchain does not match go.mod requirement %s\n' "${required_go_version}" >&2
  exit 1
fi

docker_server_os="$(docker version --format '{{.Server.Os}}')"
docker_server_arch="$(docker version --format '{{.Server.Arch}}')"
docker_client_version="$(docker version --format '{{.Client.Version}}')"
docker_server_version="$(docker version --format '{{.Server.Version}}')"
if [[ "${docker_server_os}" != "linux" ]]; then
  printf 'Docker server OS is %s, want linux\n' "${docker_server_os}" >&2
  exit 1
fi
case "${docker_server_arch}" in
  amd64 | arm64) ;;
  *)
    printf 'unsupported Docker server architecture: %s\n' "${docker_server_arch}" >&2
    exit 1
    ;;
esac

started_at="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
run_stamp="$(date -u '+%Y%m%dT%H%M%SZ' | tr '[:upper:]' '[:lower:]')"
source_revision="$(git rev-parse HEAD)"
short_revision="$(git rev-parse --short=12 HEAD)"
evidence_root="${repository_root}/artifacts/responses-certificate"
evidence_directory="${evidence_root}/${run_stamp}-${short_revision}"
context_directory="${evidence_directory}/context"
binary_directory="${evidence_directory}/bin"
mkdir -p "${evidence_root}"
if [[ -e "${evidence_directory}" ]]; then
  printf 'refusing to overwrite evidence: %s\n' "${evidence_directory}" >&2
  exit 1
fi
mkdir -m 0700 "${evidence_directory}" "${context_directory}" "${binary_directory}"

source_state=clean
if [[ -n "$(git status --porcelain=v1 --untracked-files=all)" ]]; then
  source_state=dirty
fi
image_tag="hecaton-responses-certificate:${run_stamp}-${short_revision}"
container_name="hecaton-responses-certificate-${run_stamp}-${short_revision}"

cat >"${evidence_directory}/metadata.txt" <<EOF
certificate=Hecaton 200 simultaneous direct Responses connections
started_at=${started_at}
source_revision=${source_revision}
source_state=${source_state}
go_version=$(go version)
host=$(uname -srm)
docker_client_version=${docker_client_version}
docker_server_version=${docker_server_version}
docker_server_os=${docker_server_os}
docker_server_arch=${docker_server_arch}
cpu_limit=4
memory_limit_bytes=8589934592
rss_gate_bytes=4294967296
network=none
openai=fake
codex=fake
EOF
git status --short --branch >"${evidence_directory}/source-status.txt"

: >"${evidence_directory}/source-SHA256SUMS"
while IFS= read -r -d '' source_path; do
  shasum -a 256 "${source_path}" >>"${evidence_directory}/source-SHA256SUMS"
done < <(git ls-files --cached --others --exclude-standard -z)

cat >"${evidence_directory}/commands.txt" <<EOF
go mod verify
non-mutating gofmt check over rg --files -g '*.go'
go vet ./...
go test -race -count=1 ./...
go build -trimpath ./cmd/codex-gateway
go build -trimpath ./cmd/reliability-harness
CGO_ENABLED=0 GOOS=linux GOARCH=${docker_server_arch} go test -c ./internal/httpapi
docker build --network=none --pull=false --provenance=false -f tools/responses-certificate/Dockerfile
docker run --rm --network none --read-only --cpus=4 --memory=8g --memory-swap=8g --pids-limit=2048 --ulimit nofile=2048:2048 --cap-drop ALL --security-opt no-new-privileges
EOF

{
  printf '$ go mod verify\n'
  go mod verify
  printf '$ non-mutating gofmt check\n'
  unformatted="$(gofmt -l $(rg --files -g '*.go'))"
  if [[ -n "${unformatted}" ]]; then
    printf 'unformatted Go files:\n%s\n' "${unformatted}" >&2
    exit 1
  fi
  printf '$ go vet ./...\n'
  go vet ./...
  printf '$ go test -race -count=1 ./...\n'
  go test -race -count=1 ./...
  printf '$ build both commands\n'
  go build -trimpath -o "${binary_directory}/codex-gateway" ./cmd/codex-gateway
  go build -trimpath -o "${binary_directory}/reliability-harness" ./cmd/reliability-harness
  printf '$ compile static Linux certificate test\n'
  CGO_ENABLED=0 GOOS=linux GOARCH="${docker_server_arch}" go test -c \
    -o "${context_directory}/service.test" ./internal/httpapi
} 2>&1 | tee "${evidence_directory}/verification.log"

docker build --network=none --pull=false --provenance=false \
  --iidfile "${evidence_directory}/image-id.txt" \
  -f tools/responses-certificate/Dockerfile \
  -t "${image_tag}" "${context_directory}" \
  2>&1 | tee "${evidence_directory}/docker-build.log"

docker run --rm --name "${container_name}" --network none --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,size=64m,mode=1777 \
  --cpus=4 --memory=8g --memory-swap=8g --pids-limit=2048 \
  --ulimit nofile=2048:2048 --cap-drop ALL \
  --security-opt no-new-privileges \
  -e HECATON_RESPONSES_CERTIFICATE=1 \
  -e HECATON_RESPONSES_CERTIFICATE_HOLD=1s \
  "${image_tag}" \
  -test.run '^(TestResponsesHybridPublicHandlerAdmitsTwoHundredMixedClientsWithoutQueueing|TestResponsesHybridClientCancellationReleasesSlotWithoutCodexOrWorkspace)$' \
  -test.count=1 -test.timeout=2m -test.v \
  2>&1 | tee "${evidence_directory}/certificate.log"

certificate_log="${evidence_directory}/certificate.log"
grep -F -- '--- PASS: TestResponsesHybridPublicHandlerAdmitsTwoHundredMixedClientsWithoutQueueing' "${certificate_log}" >/dev/null
grep -F -- '--- PASS: TestResponsesHybridClientCancellationReleasesSlotWithoutCodexOrWorkspace' "${certificate_log}" >/dev/null
grep -F 'public certificate: clients=200 JSON=100 SSE=100' "${certificate_log}" | grep -F 'manager_submitted=0' >/dev/null
grep -F 'public readiness: before=ready after=ready' "${certificate_log}" >/dev/null
grep -F 'container certificate peak/drain:' "${certificate_log}" | grep -F 'oom=0/0 oom_kill=0/0' >/dev/null
grep -F 'PASS' "${certificate_log}" >/dev/null

finished_at="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
cat >>"${evidence_directory}/metadata.txt" <<EOF
finished_at=${finished_at}
result=pass
image_tag=${image_tag}
EOF

(
  cd "${evidence_directory}"
  : >SHA256SUMS
  while IFS= read -r evidence_path; do
    shasum -a 256 "${evidence_path}" >>SHA256SUMS
  done < <(find . -type f ! -name SHA256SUMS -print | LC_ALL=C sort)
  shasum -a 256 -c SHA256SUMS >/dev/null
)

printf 'certificate passed\nevidence: %s\n' "${evidence_directory}"
