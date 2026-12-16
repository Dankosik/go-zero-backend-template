# Stage 2 build comparison

[Decision](../docs/decisions/010-build.md) · [Acceptance](repository.md) · [Image contract](../build/README.md)

## What ran

On 16 December 2026 the comparison used [one checkout](https://github.com/Dankosik/go-zero-backend-template/tree/0040fe4926d9d6811660b45b9100f2d0a6d3020f), Go 1.27.5, Docker 29.8.2 on macOS arm64, Linux amd64 images, Buildx 0.38.1, the pinned BuildKit v0.35.2 and ko v0.19.2. The workloads were Standalone (REST), Quotes (REST plus an RPC client) and Rates (zrpc). Runtime checks used amd64 emulation. No image was published to an external registry.

### Equivalent output

Use the same revision, `SOURCE_DATE_EPOCH=1797413881`, module URL, pinned Distroless base, `CGO_ENABLED=0` and `-mod=readonly -pgo=off -trimpath -buildvcs=false`. Compare the executable and the runnable platform manifest separately from the index that carries provenance.

| Command | ELF SHA-256, all paths | Executable manifest SHA-256, sequential and Bake |
| --- | --- | --- |
| Quotes | `30684e6964839baa3a5b744f3419d407883357fdb039ed8d8b333132353fb026` | `3264c4524dd2a15927c8dc62845bb962c23d8e51a2576b1cc48161d4296b9862` |
| Rates | `a4e970e19bde74481317d674faa7197d4089216b24783bf6cb29e1b03e64bcea` | `e8d021f9395d1a249a43b2cceed4251af6187451eb7910ff1a8100ff9b78cae0` |
| Standalone | `41aa3c95e5aebc4a361dd6c3ec51ae752973913e120359517c536a8bf4aa39a2` | `952ac06defec4f1cc8363f5829d50156cfca40ea781231beb3fa07275c2a7cbd` |

The sequential control and a Bake prototype writing to disposable registries matched on contexts, configs, root filesystem IDs, executable manifests, Go build metadata and smoke outcomes. Both ran the security checks. The index digests differed. The SLSA statements agreed after checking the subject digest and accounting for run names, timestamps, IDs, Dockerfile session and dependency order. A separate export using the [final HCL](../build/docker-bake.hcl) produced the same three executable digests above. For an actual candidate keep and verify the exact original index, including its attestation.

### Runtime and inputs

* All three ko images had a static Go executable, CA bundle and UID/GID 65532. All exited 1 when started with the real config mounted and no arguments. The [ko implementation](https://github.com/ko-build/ko/blob/v0.19.2/pkg/build/gobuild.go#L1213-L1215) clears the default arguments. It installed `/ko-app/<command>` where the repository requires `/app -f /config/service.yaml`.
* In an isolated experiment, supplying `-f /config/service.yaml` explicitly passed all eight service probes. Standalone and Rates each passed healthy and drain. Quotes passed healthy, loss and recovery of Rates and drain with an active request. This override would violate the Compose contract. The full candidate gate was never claimed for ko.
* A synthetic `kodata/example.env` in a scratch copy entered the ko image under `/var/run/ko` via [static asset handling](https://ko.build/features/static-assets/). Curated contexts excluded it and reproduced the original clean ko manifests. Keep input selection even with a Go-native builder.
* The ko OCI layout held three executable manifests. A separate Standalone run with [SPDX enabled](https://ko.build/features/sboms/) produced an external SPDX document. Neither run included the BuildKit SLSA v1 statement required here. The ko compiler ran on the host with cached modules and `GOPROXY=off`. The Dockerfile also pins the builder and disables network access during compilation.

## Warm export experiment

Use `go run ./dev/repo context S/C DIR linux/amd64` per command and copy the shared Dockerfile and ignore file into each context before timing. Use the same warm builder for three sequential `docker buildx build` calls and one `docker buildx bake` batch. Disable SBOM and provenance in both timed paths. Use gzip, timestamp rewriting and one untarred OCI layout per command. Use a single `ko build` for the three command packages from the module with `--push=false --sbom=none --image-user=65532:65532 --platform=linux/amd64 --oci-layout-path=result/oci` and the flags and base above. Use an empty Docker config and a warm Go cache. ko writes one layout with three manifests.

Hyperfine 2.0.0 ran three warmups and seven measurements per path in fixed order with a fresh output directory each time. All values are seconds per three-service batch.

| Batch | Median with prototype Bake JSON | Median with checked-in HCL | HCL series range |
| --- | ---: | ---: | ---: |
| Sequential Buildx | 4.881 | 5.148 | 4.782–6.989 |
| Bake | 2.595 | 2.949 | 2.443–4.730 |
| ko | 13.407 | 15.302 | 14.637–16.964 |

These results describe one machine. The second series overlapped local verification. The inputs, caches, exporters and network behavior of ko and BuildKit differ. This timing excludes discovery, context construction, cold builds, scanning, signing, transfer and smoke tests. It cannot predict hosted CI duration. A concurrent trial under load hit a container wait timeout. An isolated rerun passed with the original deadline. Watch memory and timeouts as the matrix grows.

## Product regression check

Export `example.org/measure` outside the checkout, add the same `meter` API in both versions, compare the service trees, build for Linux amd64 and check named test events. The initial comparison against the same source baseline reduced the fresh export from 90 to 85 files. Physical Go, Python and shell lines under `dev` fell from 5,263 to 4,742 including tests, and from 3,725 to 3,389 excluding Go tests. The new 30-line Bake file lives under `build`. These counts describe the experiment, including the then-current CI driver. They are not acceptance thresholds.

The service trees were identical. Both binaries hashed to `7f2eddaacf58f7003113dd8e18d0e48b9ff7b1024ce35027a91fe7748cdb17c2`. Four exporter-specific test events stayed behind in the template. The product retained all 32 repository CLI cases. Removing the CLI tests broke required-case validation. Disabling private-asset rejection broke the embedded-asset test. Repeat `just verify-product` after any distribution change and use a complete native run for release evidence.
