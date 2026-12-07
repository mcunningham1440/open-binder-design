#!/bin/bash
set -euo pipefail
ROLE=${1:?controller or workspace}
case "$ROLE" in controller|workspace) ;; *) exit 2 ;; esac
cat > /etc/systemd/system/open-binder-design-archive.service <<UNIT
[Unit]
Description=Periodic Open Binder Design artifact and SQLite backup
[Service]
Type=oneshot
Nice=10
CPUWeight=10
IOWeight=10
IOSchedulingClass=idle
WorkingDirectory=/opt/open-binder-design/project
ExecStart=/opt/open-binder-design/$([ "$ROLE" = controller ] && echo venv || echo service-venv)/bin/python -m infra.runtime.archive $([ "$ROLE" = controller ] && echo --controller || true)
UMask=0077
UNIT
cat > /etc/systemd/system/open-binder-design-archive.timer <<'UNIT'
[Unit]
Description=Back up campaign state five minutes after the previous backup
[Timer]
OnBootSec=5min
OnUnitInactiveSec=5min
[Install]
WantedBy=timers.target
UNIT
if [ "$ROLE" = controller ]; then
# Installation has stopped the predecessor; frozen runs use their original source.
rm -f /etc/systemd/system/open-binder-design-evaluation@.service
rm -f /etc/systemd/system/multi-user.target.wants/open-binder-design-evaluation@*.service
cat > /etc/systemd/system/open-binder-design-campaign@.service <<'UNIT'
[Unit]
Description=Unattended Open Binder Design campaign %i
After=network-online.target
StartLimitIntervalSec=600
StartLimitBurst=3
[Service]
User=open-binder-design
WorkingDirectory=/opt/open-binder-design/project
ExecStart=/opt/open-binder-design/venv/bin/python -m infra.runtime.supervisor .open-binder-design/supervisors/%i/config.json
Restart=on-failure
RestartSec=10
KillMode=control-group
TimeoutStopSec=30
UMask=0077
[Install]
WantedBy=multi-user.target
UNIT
cat > /etc/systemd/system/open-binder-design-evaluation-queue.service <<'UNIT'
[Unit]
Description=Portable final evaluation queue
After=network-online.target
StartLimitIntervalSec=600
StartLimitBurst=3
[Service]
WorkingDirectory=/opt/open-binder-design/project
ExecStart=/opt/open-binder-design/venv/bin/python -m infra.runtime.evaluation.worker
Restart=on-failure
RestartSec=10
KillMode=control-group
TimeoutStopSec=30
UMask=0077
[Install]
WantedBy=multi-user.target
UNIT
fi
systemctl daemon-reload
systemctl enable --now open-binder-design-archive.timer
