#!/usr/bin/env bash
# Points the DuckDNS name at this instance's current public IP.
#
# Why: an EC2 instance without an Elastic IP gets a new public IP every time it is stopped
# and started, however that happens (the console, ec2ctl.py, an AWS maintenance event). The
# DuckDNS name then points at a dead address and the site is down until someone notices.
# Run from a systemd timer 30 s after every boot and every 15 minutes, this keeps the name
# right with nobody having to remember.
#
# Reads DUCKDNS_DOMAIN (the part before .duckdns.org) and DUCKDNS_TOKEN from the
# environment; the systemd unit loads them from /opt/market-data-gateway/.env. The token is
# never printed, and it is passed to curl on stdin, not on the command line, so it does not
# show up in the process list either.
set -euo pipefail

DOMAIN=${DUCKDNS_DOMAIN:?DUCKDNS_DOMAIN is not set (the part before .duckdns.org)}
TOKEN=${DUCKDNS_TOKEN:?DUCKDNS_TOKEN is not set (from your duckdns.org account page)}
IMDS=${IMDS_URL:-http://169.254.169.254}
API=${DUCKDNS_API:-https://www.duckdns.org}
LOOKUP_HOST=${DNS_LOOKUP_HOST:-$DOMAIN.duckdns.org}
ATTEMPTS=${ATTEMPTS:-12}
WAIT_SECONDS=${WAIT_SECONDS:-10}

# Both end up in a URL, so they must be plain names. A DuckDNS token is a UUID.
[[ "$DOMAIN" =~ ^[a-z0-9-]+$ ]] || { echo "DUCKDNS_DOMAIN must be the bare subdomain, e.g. my-gateway"; exit 1; }
[[ "$TOKEN" =~ ^[A-Za-z0-9-]+$ ]] || { echo "DUCKDNS_TOKEN has unexpected characters"; exit 1; }

# IMDSv2: a session token first, then the address. New instances require v2 by default.
public_ip() {
  local session
  session=$(curl -sf -m 3 -X PUT "$IMDS/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 60") || return 1
  curl -sf -m 3 -H "X-aws-ec2-metadata-token: $session" "$IMDS/latest/meta-data/public-ipv4"
}

resolved_ip() {
  if command -v getent > /dev/null; then
    getent ahostsv4 "$LOOKUP_HOST" | awk 'NR == 1 { print $1 }'
  else
    dig +short "$LOOKUP_HOST" | head -1
  fi
}

# At boot the network, and with it the metadata service, can take a few seconds to answer.
ip=""
for _ in $(seq 1 "$ATTEMPTS"); do
  ip=$(public_ip || true)
  [ -n "$ip" ] && break
  sleep "$WAIT_SECONDS"
done
if ! [[ "$ip" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]]; then
  echo "Could not get this instance's public IPv4 from the instance metadata service (got '${ip}')."
  exit 1
fi

current=$(resolved_ip || true)
if [ "$current" = "$ip" ]; then
  echo "$DOMAIN.duckdns.org already points at $ip"
  exit 0
fi

for _ in $(seq 1 "$ATTEMPTS"); do
  answer=$(curl -s -m 15 -K - <<< "url = \"$API/update?domains=$DOMAIN&token=$TOKEN&ip=$ip\"" || true)
  case "$answer" in
    OK)
      echo "$DOMAIN.duckdns.org updated: ${current:-unresolved} -> $ip"
      exit 0 ;;
    KO)
      # Not worth retrying: KO means a wrong token, or a domain this account does not own.
      echo "DuckDNS refused the update (KO). Check DUCKDNS_TOKEN and DUCKDNS_DOMAIN in .env."
      exit 1 ;;
  esac
  sleep "$WAIT_SECONDS"
done
echo "Could not reach DuckDNS after $ATTEMPTS attempts."
exit 1
