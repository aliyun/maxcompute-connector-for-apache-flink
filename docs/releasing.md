# Open-source and Maven release procedure

## Source publication

The connector source is published at
[aliyun/maxcompute-connector-for-apache-flink](https://github.com/aliyun/maxcompute-connector-for-apache-flink).
The initial public commit contains a reviewed source snapshot without predecessor
repository history. Source publication does not publish Maven Central artifacts.
Run `python3 tools/check-source.py` and Gitleaks before pushing, then verify the
CI results for all runtime lines at the exact public commit. Keep credentials, local export
receipts, private CI configuration and binary build outputs outside the source tree.

## Bundled binary and Maven publication

The next Maven release uses one new source tag for the parent POM and five
connector modules. Submit all six coordinates in the same Central deployment.
Require a fresh build of all five lines with Flink 2.4.0 from Maven Central.
Do not enable the preview profile for release builds or reuse its local cache.
Version 1.0.3 was released for 1.x only. Replace `V` below with the new release version.
The shaded classifier is the deployable Flink connector for each runtime.

| Artifact in `com.aliyun.odps` | Version |
| --- | --- |
| `flink-connector-maxcompute-parent` | `V` |
| `flink-connector-maxcompute` | `V-1.16` |
| `flink-connector-maxcompute` | `V-1.17` |
| `flink-connector-maxcompute` | `V-1.18` |
| `flink-connector-maxcompute` | `V-1.20` |
| `flink-connector-maxcompute` | `V-2.4` |

1. Review copyright, source provenance, the source whitelist and third-party
   redistribution obligations. Resolve every `review-required` entry in
   `licenses/third-party.json`. Retain exact corresponding-source and notice
   evidence in the review, including the
   [archived JavaCsv 2.0 source](../licenses/net.sourceforge.javacsv_javacsv_2.0/source-provenance.txt).
2. Select the actual public repository and release version/tag. Export the reviewed
   commit with `python3 tools/export-public.py --ref <commit> --output <new-directory>`.
   The exporter omits Git history and legacy fixed-environment examples, records file
   hashes, and never pushes. Rebuild this exported tree with a clean Maven repository,
   run `tools/check-public.py --flink-line <line>` for all runtime lines,
   inspect source/javadoc jars and review the final diff.
3. Before enabling tag-based releases, configure a tag ruleset restricting creation
   of release tags (`v*.*.*`) to release maintainers and preventing tag updates and
   deletions. Restrict the `maven-central` environment to release tags and keep its
   credentials environment-scoped. Treat pushing a release tag as authorization
   to publish to both channels.
4. Configure the Central token as `CENTRAL_USERNAME` and `CENTRAL_PASSWORD` environment
   secrets.
   Store one signing key in `GPG_PRIVATE_KEY` and its passphrase in `GPG_PASSPHRASE`.
   Verify key validity and public-key distribution. CI pins the primary signing
   fingerprint; update the verification pin together with an authorized key rotation.
   The Maven GPG plugin reads its passphrase from
   `MAVEN_GPG_PASSPHRASE`.
5. The signing/publishing profile requires the public SCM URL, exact tag, signing
   fingerprint, JDK 17, release dependencies and all test skip flags
   set to false. `release-artifacts` attaches sources and Javadoc jars.
   `public` supplies the distributed-jar gate.

```sh
mvn -Ppublic,release-artifacts,release \
  -Dconnector.scm.url="$PUBLIC_SOURCE_URL" \
  -Dconnector.scm.connection="scm:git:$PUBLIC_SOURCE_URL.git" \
  -Dconnector.scm.tag="$RELEASE_TAG" \
  -Dgpg.keyname="$SIGNING_KEY_FINGERPRINT" clean verify
for line in 1.16 1.17 1.18 1.20 2.4; do
  python3 tools/check-public.py --release --flink-line "$line"
done
```

6. After explicit publishing authorization, push the exact `vMAJOR.MINOR.PATCH` tag
   for the reviewed commit on `main`. The [release workflow](../.github/workflows/release.yml)
   runs the [connector CI workflow](../.github/workflows/ci.yml), including source,
   distributed-jar and Docker Emulator checks for all five Flink lines, before staging.
7. The same run verifies the signatures of every staged POM and JAR and checks all
   six coordinates before requesting publication (`autoPublish=false`). It waits for
   Central to report `PUBLISHED` and compares public downloads with the staged bytes.
   Only then does it publish the GitHub Release with generated notes and `SHA256SUMS`.
   See [testing](testing.md) for separate real-service suites and consumer checks.

If publication or the GitHub Release job fails, rerun the **failed jobs** on the
same run, not the whole workflow. This reuses the verified deployment and checksums
without re-uploading Maven artifacts. A GitHub Release draft left by a failed run is
completed on retry. Never move a release tag or overwrite a published Maven version.

Prepared configuration, successful local tests and an internal MR are candidate
milestones. Signing identity, Central rights, public repository/tag, published artifacts
and consumer execution are separate release evidence.

Primary references:
- [Maven Shade service/resource transformation](https://maven.apache.org/plugins/maven-shade-plugin/examples/resource-transformers.html)
- [Central publishing with Maven](https://central.sonatype.org/publish/publish-portal-maven/)
- [Maven GPG signing](https://maven.apache.org/plugins/maven-gpg-plugin/sign-mojo.html)

Shaded namespace migration: dependency classes now use the valid Java package
`flink.connector.odps.*`. The old `flink-connector-odps.*` prefix produced invalid
ServiceLoader provider names even after descriptors were merged. Applications
using old shaded class names or serialized dependency classes need compatibility
review before replacing an existing internal deployment; no old-state migration
acceptance is claimed by the candidate tests. Connector-facing package names are unchanged.

## Version 1.0.3

- Acknowledge bounded file-cache commits only to writers that contributed to the session.
- Retry the original Tunnel session before replacing it. A replacement session waits
  for all original writers to replay, even if they have already ended input.
- Treat stale commit retries during checkpoint reset as cancelled, not successful.

The Java SDK stays at `0.62.0-public`. Append delivery remains at least once.
This release does not change the Tunnel adapter's `CLOSED` status mapping.

## Version 1.0.2

Version 1.0.1 was staged but never published to Maven Central; all of its changes
below ship in 1.0.2 together with the SDK upgrade and the upsert session change.

- Upgrade the MaxCompute Java SDK dependency to 0.62.0-public.
- Reuse Netty event loops for coordinator-created upsert sessions instead of
  creating a separate thread group per session.
- Preserve input parallelism while normalizing dynamic partition values. This removes
  an unintended rebalance that could reorder a primary key's updates and deletes.
- Keep cached-writer checkpoint acknowledgements monotonic so later or delayed
  acknowledgements cannot strand an earlier mailbox wait.
- Let ended cached writers with fully committed input finish without waiting for
  acknowledgements gated by a later checkpoint. Pending or restored data still
  follows the commit protocol, and shared sessions retain their checkpoint generation.
- Coordinated Insert waits yield to the Flink mailbox, allowing session acknowledgements
  and checkpoint work to progress. Existing migration and recovery limits still apply.
- Add opt-in real-service PK changelog scenarios and activate their Maven profile in all
  runtime modules. The release keeps the existing options and checkpoint formats.
- Build and verify a dedicated connector distribution against Flink 1.18.1.
