# BondTunnel server

Relay that the Android app connects to. Needs a machine with a public IP (e.g. Oracle Cloud Always Free).

## One-command install (as root / with sudo)

```
curl -fsSL https://raw.githubusercontent.com/shahid09m/bondtunnel-android/main/server/install.sh | sudo bash
```

It installs Python, downloads the server, opens the firewall, creates a background service that
restarts automatically, and prints the **server address, ports and key** to enter in the app.

Your own key and ports (optional): `... | sudo bash -s -- "MyKey12345" 6001 6002`

Oracle Cloud: also add an Ingress Rule (UDP, 6001-6002, source 0.0.0.0/0) in the VCN security list.

## Handy commands

```
sudo systemctl status bondtunnel
sudo journalctl -u bondtunnel -f      # live log with per-link traffic
sudo cat /etc/bondtunnel.env          # shows the key
sudo systemctl restart bondtunnel
```

## Uninstall

```
sudo systemctl disable --now bondtunnel
sudo rm -rf /opt/bondtunnel /etc/bondtunnel.env /etc/systemd/system/bondtunnel.service
```
