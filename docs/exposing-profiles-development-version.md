# Exposing the OTLP Profiles Development Version

Follow-up to [Versioning OTLP Profiles](./versioning-otlp-profiles.md).

## Problem

[opentelemetry-proto#857](https://github.com/open-telemetry/opentelemetry-proto/pull/857) records the current OTLP Profiles development version in a top-level comment in [`profiles.proto`](https://github.com/open-telemetry/opentelemetry-proto/blob/5d8ff08e6fed2f0eaa8dcbe54e5507881fd14678/opentelemetry/proto/profiles/v1development/profiles.proto#L44):

```protobuf
// Current OTLP Profiles development version: 1.
```

Because this is just a comment, it does not end up in generated bindings or descriptors.

In the OpenTelemetry Collector, [`profiles_version.go`](https://github.com/open-telemetry/opentelemetry-collector/blob/d5c9ed0cfd154c0842f180fe01c2e18da00ebd4b/pdata/internal/otlp/profiles_version.go#L10) hardcodes the version:

```go
const ProfilesDevelopmentVersion = "1"
```

Nothing checks this constant against the proto. When a breaking change lands (such as [opentelemetry-proto#786](https://github.com/open-telemetry/opentelemetry-proto/pull/786)), a Renovate bump or manual schema update can pass Collector CI without updating `ProfilesDevelopmentVersion`.

Other SDKs, exporters, and backends face the same gap if they want to read or test the version matching their generated bindings.

## Proposal

`proto3` has no top-level constants, so add a temporary, append-only enum to `opentelemetry/proto/profiles/v1development/profiles.proto`:

```protobuf
enum ProfilesDevelopmentVersion {
  PROFILES_DEVELOPMENT_VERSION_UNSPECIFIED = 0;
  PROFILES_DEVELOPMENT_VERSION_1 = 1;
}
```

The enum is not used in any message field. Its highest numeric value is the current development version, and `UNSPECIFIED` (`0`) is never used. Each incompatible schema change appends `PROFILES_DEVELOPMENT_VERSION_<N> = <N>` (incrementing by one without modifying or removing existing values). Like the request metadata, the enum is removed when switching from `v1development` to `v1` at Release Candidate.

With this enum, a Collector test can check that `ProfilesDevelopmentVersion` matches upstream:

```go
func TestProfilesDevelopmentVersionMatchesProto(t *testing.T) {
	var latest int32
	for v := range gootlpprofiles.ProfilesDevelopmentVersion_name {
		latest = max(latest, v)
	}
	assert.Equal(t, strconv.Itoa(int(latest)), otlp.ProfilesDevelopmentVersion)
}
```

### Tradeoffs

**Pros:**

- Works in every language directly from `protoc` with no custom build glue.
- Confined to `v1development` and removed when moving to `v1`, so nothing leaks into stable OTLP.
- Catches both wire-breaking and semantic-only version bumps, with no false positives on compatible releases.

**Cons:**

- Uses an enum as a workaround for `proto3` lacking constants.
- Emits an unused public enum type (plus `UNSPECIFIED = 0`) in every generated language binding (for example, a standalone `ProfilesDevelopmentVersion.java` with `java_multiple_files = true`).

## Alternatives Considered

### Generate a Go constant in `opentelemetry-proto-go`

Parse the `profiles.proto` comment in `opentelemetry-proto-go`'s `Makefile` during `make protobuf` and emit `const DevelopmentVersion = "N"` in `otlp/profiles/v1development` and `slim/otlp/profiles/v1development`.

**Pros:**

- Keeps `.proto` clean with no extra public types.
- Catches both wire and semantic bumps, with no false positives on compatible releases.

**Cons:**

- Only covers Go; other language bindings would each need custom build glue outside `protoc`.
- Adds a non-`protoc` generated file to `opentelemetry-proto-go`, where all package code currently comes directly from `protoc`.

### YAML registry (Weaver) or Thrift IDL in `opentelemetry-proto`

Define protocol constants outside `.proto` in `opentelemetry-proto` using a YAML registry with [Weaver](https://github.com/open-telemetry/weaver) (similar to `semantic-conventions`) or an Apache Thrift IDL (which supports first-class constants), and generate native constants for each language.

**Pros:**

- Keeps `.proto` files clean and works across all languages.
- Supports arbitrary string constants, which could be useful if OTLP later has broader, long-lived needs for well-known metadata keys and values.

**Cons:**

- Heavy tooling overhead for a single temporary `v1development` integer that goes away at `v1`.
- Downstream language repos (such as `opentelemetry-proto-go`, Java, Python, etc.) compile `.proto` files independently via `protoc`; every downstream repo would need to adopt the new generator or IDL in its build pipeline.
- Placing the registry in `semantic-conventions` instead of `opentelemetry-proto` would decouple the version from `profiles.proto`'s release and dependency-update cadence.

### Pin the Go module version in a Collector test

Add a Collector test that checks the imported `go.opentelemetry.io/proto/slim/otlp/profiles/v1development` version via `runtime/debug.ReadBuildInfo()` and fails whenever it changes.

**Pros:**

- No changes needed in `opentelemetry-proto` or `opentelemetry-proto-go`.
- Catches every upgrade, including semantic-only breaking changes.

**Cons:**

- Fails on compatible and doc-only releases too, since `opentelemetry-proto-go` bumps its unstable modules on every release.
- Still relies on someone manually checking `profiles.proto` rather than verifying the version directly.
- Only covers the Collector.

### Other Protobuf workarounds

- **Single mutable enum value (`CURRENT = N`):** Changing the number of a single `PROFILES_DEVELOPMENT_VERSION_CURRENT` value in place is slightly simpler to read, but mutating enum numbers is unconventional in Protobuf and drops prior values that multi-version servers may want to reference.
- **Dummy message field:** `proto3` does not allow custom defaults (`[default = N]`), so a dummy field would have to encode the version in its name or tag number and would leak into real message structs and schemas.
- **`reserved` name on a message:** Keeps generated APIs clean, but reading it requires protobuf reflection and string parsing, which does not work when descriptors are stripped.
- **Custom `FileOptions` extension:** Requires importing `google/protobuf/descriptor.proto`, allocating a public extension number, and either reflection or a custom `protoc` plugin across downstream repos (and conflicts in `opentelemetry-proto-go` where canonical and slim descriptors coexist).
