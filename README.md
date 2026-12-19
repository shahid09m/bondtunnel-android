# BondTunnel for Android 📱

Bonds **WiFi + mobile data at the same time** into one faster, more reliable connection.
Works with the Python relay server in `../bondtunnel/` (same encrypted protocol).

```
apps ─► 127.0.0.1:1080 (local proxy in this app) ──📶 WiFi   ──┐
                                                               ├─► your VPS (server.py) ─► internet
                                                 ──📡 Mobile ──┘
```

## 1. Run the server (on a VPS with a public IP)

```
pip install cryptography
python server.py --ports 6001 6002 --key "YOUR LONG SECRET" --stats 2
```

Open **UDP 6001 and 6002** in the VPS firewall. The key must be the same in the app (8+ characters, longer is better).

## 2. Get the APK (no PC needed)

1. Create a **private** GitHub repository.
2. Put the contents of this folder in the repo root (`app/`, `.github/`, `build.gradle.kts`, ...).
3. Push to `main`. GitHub Actions runs `.github/workflows/build-apk.yml`.
4. Open the repo's **Releases** page, download `BondTunnel.apk` from the release named *Latest build*, and install it
   (Android asks you to allow installs from your browser or the GitHub app).

The build first runs unit tests that check the app's encryption against packets made by the Python server.
If the build fails, open the failed run in the Actions tab and send me the error text.

## 3. Use it

1. Turn on **both WiFi and mobile data**.
2. Open the app, enter the server address, the two ports, the key, then tap **Start**.
3. The status shows both links (WiFi / Mobile) with live speed and latency.
4. Tap **Speed test** to compare a direct download with a bonded one.
5. Send apps through the local proxy `127.0.0.1:1080`:
   - **Chrome and most apps:** Settings > WiFi > your network > Proxy > Manual > host `127.0.0.1`, port `1080`.
   - **Firefox / Telegram:** SOCKS5 proxy `127.0.0.1`, port `1080`.

## What's inside

| File | Job |
|---|---|
| `Protocol.kt` | Kotlin port of `bond.py`: chunks, per-link congestion windows, reordering, retransmit, failover |
| `Crypto.kt` | ChaCha20-Poly1305 packets, same key derivation as Python |
| `NetworkBinder.kt` | Requests WiFi and mobile networks together and binds one UDP socket to each |
| `ProxyServer.kt` | Local SOCKS5 + HTTP proxy that feeds bonded sessions |
| `BondService.kt` | Foreground service so it keeps running with the screen off |
| `MainActivity.kt` | Settings, live stats, speed test |

## Known limits (v0.1)

- 🧱 **Only proxied traffic is bonded.** Apps that ignore proxy settings (many games) are not covered. A full VPN (`VpnService` + tun2socks) is the next step.
- 🧪 **Not yet tested on a real phone.** The protocol logic matches the tested Python code and the crypto is verified against it, but this Kotlin was written without an Android build environment, so expect a few fixes.
- 📉 Loss recovery is timeout-based, so very lossy links are slow (same as the Python version).
- 🔁 No replay protection yet. Debug-signed APK, not for the Play Store.
- 🔋 Keeping two radios busy uses more battery and mobile data.
