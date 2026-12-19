#!/usr/bin/env bash
# BondTunnel server installer (Ubuntu / Debian / Oracle Linux / Rocky / Fedora).
#
#   curl -fsSL https://raw.githubusercontent.com/shahid09m/bondtunnel-android/main/server/install.sh | sudo bash
#
# Optional:  ... | sudo bash -s -- "MyOwnKey12345" 6001 6002
# With no key given, a random one is generated and printed at the end.
set -euo pipefail

KEY="${1:-}"
P1="${2:-6001}"
P2="${3:-6002}"
RAW="https://raw.githubusercontent.com/shahid09m/bondtunnel-android/main/server"
DIR=/opt/bondtunnel

if [ "$(id -u)" -ne 0 ]; then
  echo "Please run with sudo (see the command at the top of this script)."; exit 1
fi

if [ -z "$KEY" ]; then
  KEY="$(head -c 256 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 32)"
fi
if ! [[ "$KEY" =~ ^[A-Za-z0-9_.-]{8,}$ ]]; then
  echo "The key must be 8+ characters using only letters, numbers, dot, dash, underscore."; exit 1
fi

echo "==> Installing packages"
if command -v apt-get >/dev/null 2>&1; then
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -y
  apt-get install -y python3 python3-venv python3-pip curl iptables iptables-persistent
elif command -v dnf >/dev/null 2>&1; then
  dnf install -y python3 python3-pip curl iptables
elif command -v yum >/dev/null 2>&1; then
  yum install -y python3 python3-pip curl iptables
else
  echo "Unsupported system: need apt, dnf or yum."; exit 1
fi

echo "==> Checking Python version"
PY=python3
if ! $PY -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' 2>/dev/null; then
  echo "System Python is too old, installing a newer one"
  if command -v dnf >/dev/null 2>&1; then
    dnf install -y python3.11 python3.11-pip || dnf install -y python3.9 python3.9-pip
    for c in python3.11 python3.9; do command -v $c >/dev/null 2>&1 && { PY=$c; break; }; done
  fi
  if ! $PY -c 'import sys; sys.exit(0 if sys.version_info >= (3, 8) else 1)' 2>/dev/null; then
    echo "Could not get Python 3.8+. Tell me the output of: cat /etc/os-release"; exit 1
  fi
fi
echo "Using $($PY --version)"

echo "==> Downloading BondTunnel server"
mkdir -p "$DIR"
curl -fsSL "$RAW/bond.py"   -o "$DIR/bond.py"
curl -fsSL "$RAW/server.py" -o "$DIR/server.py"

echo "==> Creating Python environment (takes a minute)"
$PY -m venv "$DIR/venv"
"$DIR/venv/bin/pip" install --quiet --upgrade pip
"$DIR/venv/bin/pip" install --quiet cryptography

echo "==> Saving key"
umask 077
printf 'BOND_KEY=%s\n' "$KEY" > /etc/bondtunnel.env
chmod 600 /etc/bondtunnel.env
umask 022

echo "==> Opening UDP $P1-$P2 in the machine firewall"
if command -v iptables >/dev/null 2>&1; then
  iptables -C INPUT -p udp --dport "$P1:$P2" -j ACCEPT 2>/dev/null || iptables -I INPUT -p udp --dport "$P1:$P2" -j ACCEPT
  if command -v netfilter-persistent >/dev/null 2>&1; then netfilter-persistent save || true; fi
  if [ -d /etc/sysconfig ] && command -v service >/dev/null 2>&1; then service iptables save 2>/dev/null || true; fi
fi
if command -v firewall-cmd >/dev/null 2>&1 && systemctl is-active --quiet firewalld; then
  firewall-cmd --permanent --add-port="$P1-$P2/udp"
  firewall-cmd --reload
fi

echo "==> Creating background service"
cat > /etc/systemd/system/bondtunnel.service <<EOF
[Unit]
Description=BondTunnel server
After=network-online.target
Wants=network-online.target

[Service]
EnvironmentFile=/etc/bondtunnel.env
ExecStart=$DIR/venv/bin/python $DIR/server.py --listen 0.0.0.0 --ports $P1 $P2 --stats 10
Restart=always
RestartSec=3
User=nobody

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now bondtunnel
sleep 2

if systemctl is-active --quiet bondtunnel; then
  STATUS="RUNNING"
else
  STATUS="NOT RUNNING - see: journalctl -u bondtunnel -n 30"
fi
IP="$(curl -fsS --max-time 5 https://ifconfig.me 2>/dev/null || echo '<your server public IP>')"

cat <<EOF

=====================================================
 BondTunnel server: $STATUS
=====================================================
 Server address : $IP
 UDP ports      : $P1 (WiFi link), $P2 (mobile link)
 Key            : $KEY

 Enter these three values in the app, then tap Start.

 STILL TO DO (Oracle only): in the Oracle web console add an
 Ingress Rule  ->  Source 0.0.0.0/0, Protocol UDP, Ports $P1-$P2
 (Networking > VCN > Subnet > Security List).

 Useful commands:
   sudo systemctl status bondtunnel
   sudo journalctl -u bondtunnel -f       (live log / link stats)
   sudo systemctl restart bondtunnel
=====================================================
EOF
