#!/bin/bash
# Pinned install-time firewall; no scientific package or model pins are changed.
set -euo pipefail
if ! command -v sfw >/dev/null 2>&1; then
    curl -fLsS --retry 3 https://github.com/SocketDev/sfw-free/releases/download/v1.15.4/sfw-free-linux-x86_64 -o /tmp/open-binder-design-sfw
    echo 'cf9f55b8343e1ef6e6dcccdb09b99c70c0430a22ed7d0079286eccddeaf72670  /tmp/open-binder-design-sfw' | sha256sum -c -
    install -m 755 /tmp/open-binder-design-sfw /usr/local/bin/sfw
fi
for f in /etc/apt/sources.list /etc/apt/sources.list.d/*.list /etc/apt/sources.list.d/*.sources; do
    if [ -f "$f" ]; then sed -i 's|http://|https://|g' "$f"; fi
done
