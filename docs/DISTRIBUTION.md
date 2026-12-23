# Candidate packages and recovery

The candidate targets macOS arm64 and Linux amd64 and arm64. Linux executables are statically linked against musl. Install the system CA certificates for the upstream TLS client. A missing or invalid CA bundle can prevent startup even with a loopback upstream. The Linux image includes a pinned public CA bundle. The macOS package is for local testing and has no notarized installer.

## Verify and install

Use a trusted copy of SHA256SUMS. A checksum verifies integrity only. To check a single file from the candidate directory on macOS or Linux, choose its actual name.

```sh
package=muxwing-0.1.0-rc.2-linux-arm64.tar.gz
grep -F "  $package" SHA256SUMS | shasum -a 256 -c -
tar -xzf "$package"
cd "${package%.tar.gz}"
./muxwing --version
./muxwing --check -c examples/demo.yaml
```

Follow the README for the loopback test. The candidate suffix identifies the package. The executable reports the Cargo base version. Verify the package digest when selecting a build.

## Run a Linux image

Load the archive for the host architecture. Prepare a private `conf/muxwing.yaml` from the upstream example with an endpoint reachable **from the container**. Set the two environment variables in your runtime or use mounted secret files. Give numeric UID 65532 read access to the configuration. Mount the entire directory so atomic replacements are visible. No mock service or credential is included in the image.

```sh
docker load -i muxwing-0.1.0-rc.2-linux-arm64.image.tar
docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  -p 127.0.0.1:8080:8080 -v "$PWD/conf:/etc/muxwing:ro" \
  -v muxwing-state:/var/lib/muxwing --tmpfs /tmp \
  -e MUXWING_API_KEY -e MUXWING_UPSTREAM_KEY muxwing:0.1.0-rc.2
```

The image listens on all interfaces inside the container. Keep the host binding private. Use separate network controls and TLS termination before granting remote access. The demo on the host listens only on its own loopback interface.

## Upgrade and roll back

1. Retain the previous verified executable or image, active configuration and required credential references. Stop new requests, let existing streams finish and stop the gateway. Back up the state directory while the process is stopped.
2. Unpack the new version in a different directory. Run `--check` with the intended configuration. Switch the service to the new executable or image with the same configuration and state mounts.
3. Check `/health/ready`, an allowed model and a synthetic inference. On failure stop the replacement and select the previous executable and configuration. If state migration is involved, restore the matching offline backup before restarting. Reconcile jobs submitted after backup separately. Never blindly resubmit unknown work.

Local video state persists in `videos.sqlite`. Job metadata, provider references, media links and optional fallback inputs can contain sensitive data. SQLite does not encrypt this database. Use a private directory on an encrypted volume and protect the backups. Keep one standalone process per state directory. The local capacity and circuit counters reset when it exits.

## Build and distribution status

The tag workflow prepares artifacts and checksums only. It creates no public release. The packaging scripts use Python 3.11 or later, a locked Cargo cache and a release build for the specified target.

Muxwing is licensed under [Apache-2.0](../LICENSE). The archive contains `LICENSE` and `THIRD-PARTY.txt` at its root. In Linux images both files are under `/usr/share/doc/muxwing/`.

Each package includes THIRD-PARTY.txt with runtime crate license declarations and bundled notices. The Linux trust bundle comes from the [curl CA extract](https://curl.se/docs/caextract.html) of [Mozilla's certificate data](https://github.com/mozilla-firefox/firefox/tree/release/security/nss/lib/ckfw/builtins). See the [Mozilla Public License 2.0](https://www.mozilla.org/MPL/2.0/). Its expected SHA-256 is pinned in the packaging script. Review this pin when refreshing trust roots. Complete a separate review of native components and third-party rights before distribution.
