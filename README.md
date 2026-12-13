<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/wordmark-dark.svg">
    <img src="assets/wordmark.svg" alt="Koma" width="320">
  </picture>
</p>

## Table of Contents

- [Features](#features)
- [Benchmark against Suwayomi Server](#benchmark-against-suwayomi-server)
  - [Idle memory after restore](#idle-memory-after-restore)
- [Quickstart](#quickstart)
  - [Pre-built Binaries](#pre-built-binaries)
    - [Example settings](#example-settings)
  - [Docker](#docker)
    - [Docker Compose with a bind mount](#docker-compose-with-a-bind-mount)
    - [Rootless Podman](#rootless-podman)
  - [Nix / NixOS](#nix--nixos)
  - [Building from Source](#building-from-source)
- [Extensions](#extensions)
  - [APK extensions (JVM bridge)](#apk-extensions-jvm-bridge)
  - [Byparr and FlareSolverr](#byparr-and-flaresolverr)
- [License](#license)

# Koma Server

Standalone Rust manga server with Suwayomi GraphQL, REST, OPDS, and WebUI wire compatibility and a WebAssembly (`wasm32-wasip2`) extension runtime.

> **Note:** Koma Server is an independent Rust rewrite and is not affiliated with or endorsed by the Suwayomi project.

## Features

- Single native binary with no JVM required
- Compatible with existing Suwayomi WebUI and Suwayomi-compatible clients (GraphQL, REST, OPDS, KOReader sync, `.tachibk` backups, trackers)
- Sandboxed WebAssembly (`wasm32-wasip2`) extension host
- Optional JVM bridge for existing Tachiyomi/Mihon APK extensions, started only when you install one
- Embedded libSQL / Turso storage with H2 migration support

## Benchmark against Suwayomi Server

For the Linux runs, both servers ran one at a time on the same x86-64 Ubuntu 24.04 VPS with 2 vCPUs and 3.6 GiB of RAM. Suwayomi used Zulu OpenJDK 25.0.5.1 from its Linux release. Each run started with an empty data directory, then restored the same 2.2 MiB `.tachibk` library backup. The benchmark used loopback only, with the WebUI disabled and settings and client data excluded from restore. [Koma Server v0.1.0](https://github.com/koma-reader/koma-server/releases/tag/v0.1.0) · [Suwayomi Server v2.4.2373](https://github.com/Suwayomi/Suwayomi-Server/releases/tag/v2.4.2373)

**Fresh** starts with 0 manga and 0 chapters. **Restored** contains 299 manga in the library and 76,594 chapter records. Both servers reported those same counts in all three trials. The table reports the median across trials for each metric.

| Metric | Library state | Koma Server | Suwayomi Server (JVM) |
| --- | --- | ---: | ---: |
| Startup to first successful query | Fresh | **0.11 s** | 8.18 s |
| Backup restore time | Fresh to restored | **2.45 s** | 8.18 s |
| Idle CPU | Fresh | **<0.1%** | 2.7% |
| Idle CPU | Restored | **<0.1%** | 2.7% |
| Idle memory (process RSS) | Fresh | **40 MiB** | 450 MiB |
| Idle memory (process RSS) | Restored | **137 MiB** | 644 MiB |
| GraphQL latency (p50 / p95) | Fresh | **0.30 / 0.33 ms** | 21.42 / 43.49 ms |
| GraphQL latency (p50 / p95) | Restored | **0.95 / 1.07 ms** | 15.28 / 28.90 ms |

Koma started and restored faster and used less idle memory.

### Idle memory after restore

A separate scaling run used the same releases and VPS. The 2× and 3× backups contain synthetic copies with distinct URLs. Both servers restored 299, 598, and 897 library manga and 76,594, 153,188, and 229,782 chapters at the three sizes. Each point is the median of three trials, with process RSS sampled during the first 10 seconds after a successful restore, before library queries.

Koma Server is the lower line (**137, 201, and 216 MiB**). Suwayomi Server is the upper line (618, 697, and 807 MiB).

```mermaid
xychart-beta
    title "Idle memory after restore"
    x-axis "Library size" ["1×", "2×", "3×"]
    y-axis "Process RSS (MiB)" 0 --> 900
    line [137, 201, 216]
    line [618, 697, 807]
```

## Quickstart

### Pre-built Binaries

No installer, no Java, nothing else to set up. Grab one file, run it, read manga.

**1. Download** the file for your computer from the [latest release](https://github.com/koma-reader/koma-server/releases):

| Your computer | File to grab |
|---|---|
| Windows (most PCs) | `koma-server-…-x86_64-pc-windows-msvc.zip` |
| Windows on ARM (Surface Pro X, Snapdragon laptops) | `koma-server-…-aarch64-pc-windows-msvc.zip` |
| Mac with Apple chip (M1 and newer) | `koma-server-…-aarch64-apple-darwin.tar.gz` |
| Mac with Intel chip | `koma-server-…-x86_64-apple-darwin.tar.gz` |
| Linux PC or server | `koma-server-…-x86_64-unknown-linux-gnu.tar.gz` |
| Raspberry Pi 4/5, ARM Linux | `koma-server-…-aarch64-unknown-linux-gnu.tar.gz` |

**2. Unzip it and start Koma:**

- **Windows:** double-click `koma-server.exe`. If Windows says "Windows protected your PC", click **More info → Run anyway** (the app isn't code-signed yet).
- **Mac:** open Terminal in the folder and run `xattr -d com.apple.quarantine koma-server && ./koma-server` (the first command tells macOS the download is OK).
- **Linux:** `./koma-server`

**3. That's it.** Your browser opens Koma by itself. If it doesn't, go to <http://localhost:4567>.

Good to know:

- Keep the Koma window open while you read; closing it stops the server.
- Want to read on your phone or tablet? Open `http://<your-computer's-IP>:4567` from any device on the same Wi-Fi, or use [Mihon](https://mihon.app) with the [Suwayomi extension](https://github.com/Suwayomi/tachiyomi-extension).
- Your library and settings live in `%LOCALAPPDATA%\Tachidesk` (Windows), `~/Library/Application Support/Tachidesk` (Mac) or `~/.local/share/Tachidesk` (Linux), so an existing Suwayomi setup is picked up as is.
- Don't want the browser to pop up every time? Set `server.initialOpenInBrowserEnabled = false` (see below).

#### Example settings

Start Koma Server with a data directory of your choice. It creates `server.conf` in that directory on first startup.

```bash
./koma-server -Dsuwayomi.tachidesk.config.server.rootDir=./koma-data
```

Edit `./koma-data/server.conf` to change the port, save downloaded chapters as CBZ files, and check for library updates every 24 hours.

```hocon
server.port = 8085
server.downloadAsCbz = true
server.globalUpdateInterval = 24.0
```

After restarting, open `http://localhost:8085`. To override a file setting for one run, pass a `-D` flag. This starts the same instance on port `8086`.

```bash
./koma-server \
  -Dsuwayomi.tachidesk.config.server.rootDir=./koma-data \
  -Dsuwayomi.tachidesk.config.server.port=8086
```

See the [configuration reference](config/assets/server-reference.conf) for more settings.

### Docker

Koma runs as `koma` (UID/GID `999:999`) and writes to `/data`. A named volume works with both rootful and rootless Docker.

```bash
docker run -d \
  --name koma-server \
  -p 4567:4567 \
  -v koma-data:/data \
  ghcr.io/koma-reader/koma-server:edge
```

#### Docker Compose with a bind mount

The container user needs write access to `./data`. On Linux with rootful Docker and no user namespace remapping, prepare a new directory before starting Compose.

```bash
mkdir ./data
sudo chown 999:999 ./data
```

```yaml
services:
  koma-server:
    image: ghcr.io/koma-reader/koma-server:edge
    container_name: koma-server
    ports:
      - "4567:4567"
    volumes:
      - ./data:/data
    restart: unless-stopped
```

With rootless Docker, container IDs map to different host IDs. Use the named volume in the first example to avoid changing host permissions.

#### Rootless Podman

Map your host user to `999:999` inside the container so Koma can write to a directory you own.

```bash
mkdir -p ./data
podman run -d \
  --name koma-server \
  --userns=keep-id:uid=999,gid=999 \
  -p 4567:4567 \
  -v ./data:/data \
  ghcr.io/koma-reader/koma-server:edge
```

On SELinux systems, use `-v ./data:/data:Z` if this directory is private to Koma.

### Nix / NixOS

Run directly:

```bash
nix run github:koma-reader/koma-server
```

Or add the flake input to your NixOS configuration and enable `services.koma-server`:

```nix
{
  inputs.koma-server.url = "github:koma-reader/koma-server";

  outputs = { nixpkgs, koma-server, ... }: {
    nixosConfigurations.my-host = nixpkgs.lib.nixosSystem {
      modules = [
        koma-server.nixosModules.default
        {
          services.koma-server = {
            enable = true;
            port = 4567;
          };
        }
      ];
    };
  };
}
```

### Building from Source

Requires Rust (stable, edition 2024):

```bash
cargo build --release --manifest-path app/Cargo.toml --bin koma-server
./target/release/koma-server
```

## Extensions

Koma Server does not bundle any content sources or third-party extension repositories. You can add compatible WebAssembly extension stores from the WebUI under **Settings → Browse → Extension repositories**.

### APK extensions (JVM bridge)

Stores that publish Tachiyomi/Mihon APK extensions work too. The bridge is opt-in by use: nothing JVM-related is downloaded or started until you install an APK extension.

- **First APK install:** Koma downloads a Java 21 runtime (Adoptium), the extension host jar and the Suwayomi runtime jar into `<rootDir>/bin/`. Later installs reuse them.
- **Lifecycle:** the JVM starts on the first call to an APK source and stops after `server.extensionHostIdleMinutes` idle minutes (default 10), so memory goes back down when you are not browsing those sources.
- **Your own Java:** set `server.extensionHostJava` to a Java 21+ install to skip the runtime download.
- **Prefer WebAssembly:** when a signed store offers a WebAssembly build of an installed APK that covers all of its sources, Koma replaces the APK automatically and keeps your library. Set `server.extensionPreferWasm = false` to keep APKs and get the WebAssembly build offered as an update instead.
- **Limits:** sources that need a WebView are not supported.

### Byparr and FlareSolverr

Run [Byparr](https://github.com/ThePhaseless/Byparr) or [FlareSolverr](https://github.com/FlareSolverr/FlareSolverr) separately. In **Settings → Server → Cloudflare**, enable FlareSolverr and enter the base URL for either service. Koma adds `/v1` automatically. Both WASM and APK sources use these settings.

| Deployment | Example base URL |
| --- | --- |
| Koma and solver on the same machine | `http://127.0.0.1:8191` |
| Docker Compose on a shared network | `http://byparr:8191` or `http://flaresolverr:8191`, using the service name |
| Koma in Docker Desktop and solver on the host | `http://host.docker.internal:8191` |

Use a trusted endpoint. Solver requests can include source URLs, cookies and POST data. Keep port 8191 private. Koma contacts only the configured service and reports connection failures.

Byparr 3.1.1 navigates with GET and ignores FlareSolverr session names and TTLs. Enable **response fallback** if a source needs the returned page when no clearance cookie is available. Byparr reports HTTP 200 even for some error pages, so leave fallback off unless needed. Koma rejects a Byparr GET page as a substitute for a POST response. FlareSolverr retains its native POST and session support.

Changing solver or SOCKS proxy settings refreshes a running APK host once per save. New calls wait while existing calls finish, for up to 120 seconds. After that limit, unfinished calls fail and the host restarts. Koma reloads extensions before resuming requests. If startup fails, the next request retries. An inactive host stays stopped until needed.

## License

Licensed under the [Mozilla Public License 2.0](LICENSE).
