# CloudChip OS — Pure Rust Android APK + Internet Compute "Chip"

A local-first Android OS shell written in **Rust** (`egui`/`eframe 0.32` + `GameActivity`), where the UI renders natively on your phone while compute jobs stream in real time over **WebSockets** to a hardened Rust **Cloud Chip** server.

## What's Upgraded in v2
- **Android Soft Keyboard & IME Support:** Upgraded `eframe` to `0.32` and switched from `NativeActivity` to `GameActivity` (`androidx.games:games-activity`) via `cargo-ndk` + Gradle.
- **Real-Time WebSocket Streaming (`/v1/ws`):** Streams `stdout` and `stderr` line-by-line as jobs execute, with mid-run **Cancel** support and automatic HTTP `/v1/execute` fallback.
- **Hardened Cloud Chip Sandbox:** Strips all host environment secrets (`env_clear()`) before spawning child processes, caps output at 64 KB, enforces strict timeouts, mounts a persistent `/workspace` volume, and includes one-line `gVisor` (`runsc`) support.
- **Dynamic Runtime Discovery:** `/health` advertises installed runtimes and host architecture so the APK updates its launcher automatically.
- **Automated APK Builds:** GitHub Actions compiles `libcloud_chip_os.so` (`arm64-v8a`) and packages a ready-to-install `app-debug.apk` on every push.

## 1. Download the Built APK
Open the **Actions** tab in this repository, click the latest **Build CloudChip OS APK** workflow run, and download the `CloudChipOS-arm64-apk` artifact.

## 2. Deploy the Cloud "Chip" Server
On any Linux VPS (Oracle Cloud Free Tier, Hetzner, DigitalOcean, Fly.io, or your PC):

```bash
cd cloud-chip
export CHIP_API_KEY="replace-with-a-long-random-secret"
docker compose up -d --build
```

Put HTTPS (Caddy, Nginx, Cloudflare Tunnel, or Tailscale) in front of port `8080`, then enter the URL and `CHIP_API_KEY` inside **Chip Config** on your phone.

## 3. Test Locally on Desktop
```bash
cd android-apk-rust
cargo run
```
