# Shared implementation and Flink runtime lines

One source branch builds five distributions with the Maven group and artifact
`com.aliyun.odps:flink-connector-maxcompute`. The Maven version combines the
Connector release and Flink runtime line as `<connector-release>-<flink-line>`.
[Apache Flink externalized connector versioning](https://flink.apache.org/2023/08/04/announcing-three-new-apache-flink-connectors-the-new-connector-versioning-strategy-and-externalization/#versioning)

| Module | First Maven version | Pinned Flink dependency | Verification JDK |
| --- | --- | --- | --- |
| `flink/1.16` | `1.0.0-1.16` | 1.16.3 | 17 |
| `flink/1.17` | `1.0.0-1.17` | 1.17.2 | 17 |
| `flink/1.18` | `1.0.2-1.18` | 1.18.1 | 17 |
| `flink/1.20` | `1.0.0-1.20` | 1.20.4 | 17 |
| `flink/2.4` | Unreleased | 2.4.0 RC2 | 17 |

## Flink 2.4 preview

Use this module with new jobs on [Apache Flink 2.4.0 RC2](https://github.com/apache/flink/tree/release-2.4.0-rc2).
The candidate and final release use the same Maven coordinates. While the candidate is
in Apache staging, use an isolated repository for this build only.

```sh
(
  export MAVEN_ARGS="-Pflink-2.4-rc2 -Dmaven.repo.local=$(mktemp -d)"
  python3 tools/verify-matrix.py --flink-line 2.4
  python3 tools/run-emulator-tests.py --flink-line 2.4 --clean -- -Pcoverage-check
)
```

The first command builds and checks `flink/2.4/target/*-2.4-shaded.jar`.
The Emulator command cleans the target, so copy the verified JAR first if needed.
The profile is defined in `tools/maven-central-settings.xml`. For a manual build, use
the same `MAVEN_ARGS` and run the following command in the repository root.

```sh
mvn -s tools/maven-central-settings.xml -gs tools/maven-central-settings.xml \
  -Ppublic -pl flink/2.4 -am clean verify
```

After Flink 2.4.0 is on Maven Central, omit the candidate profile, start with a fresh
cache and rerun the matrix. Tag builds use Central only. Never publish against RC artifacts.

The SQL identifier, options and default coordinated writer remain unchanged. Recompile
DataStream applications with matching Flink dependencies. Application code that refers
to Flink's old `Sink.InitContext` or `SinkFunction.Context` types must use
`WriterInitContext` or the relocated `functions.sink.legacy.SinkFunction.Context`
on 2.4. Test recovery on the target runtime. Flink
[does not guarantee state compatibility across 1.x and 2.x](https://nightlies.apache.org/flink/flink-docs-release-2.0/release-notes/flink-2.0/).
Keep a replay and deduplication plan for append jobs.

## Source layout

```text
src/
  main/
    java/                         # Shared Storage, shuffle, Source/Sink/Catalog
    resources/                    # SPI and connector resources
    shims/
      flink-1.16-1.18/java/        # Shared by Flink 1.16, 1.17 and 1.18
      flink-1.20/java/             # WriterInitContext and cache-view ABI adapter
      flink-1.x/api/               # 1.x task, lifecycle, checkpoint and catalog bridge
      flink-2.4/                   # 2.4 adapters and runtime bridge
  test/                           # Shared regressions and fixtures
flink/
  1.16/pom.xml
  1.17/pom.xml
  1.18/pom.xml
  1.20/pom.xml
  2.4/pom.xml
```

Each Maven distribution module under `flink/` compiles the same `src/main/java` and
`src/test/java` against its own Flink dependencies. The parent declares the shared
source and resource directories. Build-helper adds the selected production and test shims.
Flink 2.4 moved a number of legacy types. Its Maven module copies the shared sources
into `target/flink-api` and substitutes qualified type names there. Edit the original
sources under `src`. Keep runtime behavior in typed shims. Tests use the same name
mapping as the production sources.

Storage API v2 session ownership, Arrow batching, asynchronous flush/backpressure and cleanup live in the `org.apache.flink.odps.storage` package. It imports no Flink APIs; record conversion is injected through an encoder. The shared assignment algorithm, partition/bucket keys, statistics, assignment model and runtime protocol live in `org.apache.flink.odps.sink.shuffle`. Existing package names and serialVersionUID values are retained.

The file-cache seam adapts credit-count versus boolean availability and the listener callback signature. No write, shuffle or recovery algorithm is copied into version directories. No runtime reflection selects an adapter. Flink dependencies remain provided; the public profile packages and relocates the SDK and retains SPI/legal resources. SDK-side commons-compress, commons-lang3 and slf4j-api resolution is pinned to the existing reviewed baseline across all supported runtimes.

## Build and verify

Until 2.4.0 is on Central, set the [preview Maven arguments](#flink-24-preview)
before running the complete matrix. Individual 1.x builds use Central as usual.

```sh
# All supported lines: clean compile, offline/MiniCluster recovery, sources/javadoc,
# independent shaded-jar consumer, dependency/legal closure and result JSON.
python3 tools/verify-matrix.py

# One line, suitable for a CI matrix cell.
python3 tools/verify-matrix.py --flink-line 1.16

# Faster development loop for one target.
mvn -s tools/maven-central-settings.xml -gs tools/maven-central-settings.xml \
  -Ppublic -pl flink/1.17 -am clean verify

# Loopback Emulator: same selected runtime and existing SQL/fault suites.
python3 tools/run-emulator-tests.py --flink-line 1.20 --clean -- -Pcoverage-check
python3 tools/report-readiness.py --flink-line 1.20
```

Each child writes to its own `flink/<line>/target/`. For example, the 1.16 shaded
candidate is `flink/1.16/target/flink-connector-maxcompute-1.0.3-1.16-shaded.jar`.
Install the JAR that matches the cluster's Flink runtime.
See the [source build and cluster installation guide](../README.md#build-from-source)
for the Maven commands and their output paths.

The matrix runner retains logs and a JSON receipt under `.verification/matrix/`, outside Maven clean directories. It rejects missing/skipped/failed regressions, absent MiniCluster recovery, absent Storage lifecycle tests, wrong runtime/artifact identity and divergent shared class hashes. The distributed consumer loads the actual jar with provided Flink dependencies, not target/classes or the unshaded SDK.

JaCoCo instruments all Connector-owned `org.apache.flink.odps.*` classes and the repository's `com.aliyun.odps.type.TypeInfoParser` compatibility class. It does not instrument third-party planner internals: Flink 1.17 Calcite reflects over declared metadata-handler methods and rejects JaCoCo's extra synthetic method. The production coverage report and 80% gate retain all Connector packages. Catalog grammar and metadata-emitter contracts verify nested/invalid types, changelog projection and restored offsets; the offline planner-bootstrap regression exercises each runtime.

## Compatibility limits

Version adapters preserve the existing append at-least-once and primary-key final-value semantics. Extracting the common writer adds no recoverable Flink committer and establishes no new exactly-once guarantee. Existing partial-column validation remains in the shared factory.

JDK 17 is the tested build/runtime baseline for this change. Java 8 bytecode does not prove Java 8/11 runtime compatibility. Matching serializer class names does not prove cross-Flink savepoint upgrades; topology UIDs, state restoration and upgrade paths require separate acceptance. Flink 1.14 and 2.0 are outside this implementation.

Local compilation, offline/MiniCluster recovery, Emulator contracts, online CI, real cloud service behavior and artifact publication are separate results. The existing bundled-binary redistribution and real-service release gates still apply.
