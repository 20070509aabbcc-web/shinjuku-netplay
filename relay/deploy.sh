#!/bin/sh
# Run ON the VPS as root: installs the relay as a systemd service.
set -e
mkdir -p /opt/shinjuku-relay
cp relay.py /opt/shinjuku-relay/relay.py
cp shinjuku-relay.service /etc/systemd/system/shinjuku-relay.service
systemctl daemon-reload
systemctl enable --now shinjuku-relay
systemctl status shinjuku-relay --no-pager | head -5
echo "Relay up on port 42069. Open 42069/tcp in the VPS firewall/security group if the provider has one."
