# Third-party software

The [replay](../web/) ships HTML, CSS, JavaScript, inline SVG and generated traces. It loads no external libraries. The streaming lab builds a Go executable and connects it to four separate services.

## Worker image

The [Dockerfile](../Dockerfile) builds `./cmd/stream` with Go 1.25.7 and `CGO_ENABLED=0`. See [third-party-notices.txt](third-party-notices.txt) for the license texts and additional source notices for the executable.

| Code in the build | Version | License |
| --- | --- | --- |
| [Go runtime and standard library](https://github.com/golang/go/tree/go1.25.7) | 1.25.7 | BSD-3-Clause, with file-specific notices |
| [Packages supplied with Go](https://github.com/golang/go/blob/go1.25.7/src/vendor/modules.txt) | x/crypto v0.39.0, x/net v0.41.0, x/sys v0.33.0, x/text v0.26.0 | BSD-3-Clause |
| [twmb/franz-go](https://github.com/twmb/franz-go/tree/v1.19.5) | v1.19.5 | BSD-3-Clause |
| [twmb/franz-go/pkg/kmsg](https://github.com/twmb/franz-go/tree/pkg/kmsg/v1.11.2/pkg/kmsg) | v1.11.2 | BSD-3-Clause |
| [klauspost/compress](https://github.com/klauspost/compress/tree/v1.18.0) | v1.18.0 | BSD-3-Clause, with MIT and BSD-2-Clause components |
| [pierrec/lz4/v4](https://github.com/pierrec/lz4/tree/v4.1.22) | v4.1.22 | BSD-3-Clause, with BSD-2-Clause xxHash attribution |

The [module checksums](../go.sum) also cover [golang.org/x/crypto v0.38.0](https://github.com/golang/crypto/tree/v0.38.0) (BSD-3-Clause). That module is absent from the executable's dependency list. Go supplies the `x/crypto` packages used by its own standard library.

The build stage uses [golang:1.25.7-alpine](https://github.com/docker-library/golang) (image recipes under BSD-3-Clause). The final `scratch` stage includes the Relay license and third-party notices. It also copies the binary and Alpine's [Mozilla CA certificate bundle](https://github.com/alpinelinux/aports/blob/master/main/ca-certificates/APKBUILD). Alpine lists MPL-2.0 AND MIT for the package. The builder image determines the package revision.

## Separate services

[Compose](../compose.yaml) pulls these images independently. Licenses below describe the named upstream projects. Each image also carries its own dependencies.

| Image | Upstream license |
| --- | --- |
| `apache/kafka:4.1.2` | [Apache-2.0](https://github.com/apache/kafka/blob/4.1.2/LICENSE) |
| `clickhouse/clickhouse-server:25.3.6.56` | [Apache-2.0](https://github.com/ClickHouse/ClickHouse/blob/v25.3.6.56-lts/LICENSE) |
| `prom/prometheus:v3.5.0` | [Apache-2.0](https://github.com/prometheus/prometheus/blob/v3.5.0/LICENSE) |
| `grafana/grafana:12.1.1` | [AGPL-3.0-only by default, with listed exceptions](https://github.com/grafana/grafana/blob/v12.1.1/LICENSING.md) |

## Provisioning, testing and publication

- [Terraform](https://github.com/hashicorp/terraform/blob/v1.10.5/LICENSE) 1.10.5 (BUSL-1.1) runs in CI. The [module](../deploy/terraform/main.tf) accepts Terraform ≥1.7 and <2.0 and pins the [Grafana provider](https://github.com/grafana/terraform-provider-grafana/blob/v5.3.0/LICENSE) to 5.3.0 (MPL-2.0).
- The browser check uses [Python](https://github.com/python/cpython/blob/3.12/LICENSE) 3.12 (PSF-2.0), [Playwright](https://github.com/microsoft/playwright-python/blob/v1.56.0/LICENSE) 1.56.0 (Apache-2.0) and its [Chromium](https://github.com/chromium/chromium/blob/main/LICENSE) [141.0.7390.37 build](https://github.com/microsoft/playwright/blob/v1.56.0/packages/playwright-core/browsers.json) (BSD-3-Clause with additional component licenses).
- Local checks use [GNU Make](https://www.gnu.org/software/make/) and [Bash](https://www.gnu.org/software/bash/) (GPL-3.0-or-later for current releases). The drills also use [Docker Compose](https://github.com/docker/compose) v2 (Apache-2.0), [curl](https://github.com/curl/curl/blob/master/COPYING) (curl) and [jq](https://github.com/jqlang/jq/blob/master/COPYING) (MIT for jq code). Host versions vary.
- The [workflows](../.github/workflows/) reference MIT-licensed GitHub actions [checkout v6](https://github.com/actions/checkout/tree/v6), [setup-go v6](https://github.com/actions/setup-go/tree/v6), [setup-python v6](https://github.com/actions/setup-python/tree/v6), [configure-pages v5](https://github.com/actions/configure-pages/tree/v5), [upload-pages-artifact v4](https://github.com/actions/upload-pages-artifact/tree/v4) and [deploy-pages v4](https://github.com/actions/deploy-pages/tree/v4), plus [setup-terraform v3](https://github.com/hashicorp/setup-terraform/tree/v3) (MPL-2.0).

## Recheck after upgrades

Run from the repository root with the Go version in the Dockerfile. Compare the resulting module versions with this page and review the upstream license files for changes.

```sh
go mod verify
CGO_ENABLED=0 go list -deps -f '{{.ImportPath}}' ./cmd/stream
CGO_ENABLED=0 go build -mod=readonly -trimpath -o /tmp/relay-stream ./cmd/stream
go version -m /tmp/relay-stream
```
