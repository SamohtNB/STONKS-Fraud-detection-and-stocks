#!/usr/bin/env bash
# Run from the lab folder: bash tools/check_prereqs.sh
ok=1
check() { # name, pass(0/1), detail, fix
  if [ "$2" = "1" ]; then echo "[ OK ] $1 - $3"; else echo "[FAIL] $1 - $3"; echo "       Fix: $4"; ok=0; fi
}

if [ "$(uname)" = "Darwin" ]; then
  ram_gb=$(( $(sysctl -n hw.memsize) / 1073741824 ))
else
  ram_gb=$(( $(awk '/MemTotal/ {print $2}' /proc/meminfo) / 1048576 ))
fi
[ "$ram_gb" -ge 8 ] && r=1 || r=0
check "RAM" $r "${ram_gb} GB installed" "8 GB minimum, 16 GB recommended"

free_gb=$(df -Pk . | awk 'NR==2 {print int($4/1048576)}')
[ "$free_gb" -ge 10 ] && r=1 || r=0
check "Free disk" $r "${free_gb} GB free" "Free at least 10 GB"

if command -v docker >/dev/null 2>&1; then
  check "Docker CLI" 1 "found" ""
  engine=$(docker info --format '{{.ServerVersion}}' 2>/dev/null)
  [ -n "$engine" ] && r=1 || r=0
  check "Docker engine" $r "version: ${engine:-not running}" "Start Docker Desktop and wait until it is running"
  if [ -n "$engine" ]; then
    mem_gb=$(docker info --format '{{.MemTotal}}' | awk '{printf "%.1f", $1/1073741824}')
    awk "BEGIN{exit !($mem_gb >= 5.5)}" && r=1 || r=0
    check "Memory for Docker" $r "${mem_gb} GB" "Give Docker 6 GB (see PREREQUISITES.md step 2)"
    docker compose version >/dev/null 2>&1 && r=1 || r=0
    check "Docker Compose" $r "available" "Update Docker Desktop"
  fi
else
  check "Docker CLI" 0 "not found" "Install Docker Desktop, then restart this terminal"
fi

for port in 5432 8888 4040 29092 3000 6379 8000; do
  if (command -v lsof >/dev/null 2>&1 && lsof -iTCP:$port -sTCP:LISTEN >/dev/null 2>&1) \
     || (command -v ss >/dev/null 2>&1 && ss -ltn "sport = :$port" 2>/dev/null | grep -q LISTEN); then
    check "Port $port" 0 "in use" "Close the program using it, or stop the lab if it is already running"
  else
    check "Port $port" 1 "free" ""
  fi
done

curl -fsI --max-time 10 https://repo1.maven.org >/dev/null 2>&1 && r=1 || r=0
check "Internet" $r "repo1.maven.org" "Needed for the first build"

[ $ok -eq 1 ] && echo && echo "All checks passed." || { echo; echo "Some checks failed: fix them before class."; exit 1; }
