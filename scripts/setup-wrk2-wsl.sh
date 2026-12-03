#!/usr/bin/env bash
# Build wrk2 from source inside WSL and install it to ~/.local/bin/wrk2.
#
# Why this script exists: the wrk2 package commonly found in Linux distros (and
# the prebuilt binary some images ship) is built against LuaJIT 2.0.3. On modern
# binutils that combination fails to embed wrk.lua's bytecode ("string table [3]
# is corrupt") and the resulting binary panics with
#   PANIC: unprotected error in call to Lua API (attempt to index a nil value)
# before sending a single request. Building wrk2 against LuaJIT 2.1 fixes it.
#
# Usage (from Windows):
#   wsl -e bash scripts/setup-wrk2-wsl.sh
#   npm run bench:latency -- --wrk-cmd "wsl $HOME/.local/bin/wrk2"
#
# Requires: git, make, gcc, libssl-dev, zlib1g-dev. On Ubuntu:
#   sudo apt-get install -y build-essential git libssl-dev zlib1g-dev

set -euo pipefail

DEST="${HOME}/.local/bin/wrk2"
SRC="${HOME}/.cache/wrk2-build"

# A working wrk2 must not panic on startup. The broken LuaJIT-2.0.3 build still
# advertises -R in --help, so a help check is not enough.
wrk2_works() {
  local bin="$1"
  [ -x "$bin" ] || return 1
  "$bin" -t1 -c1 -d1s -R10 http://127.0.0.1:1 2>&1 | grep -q 'PANIC' && return 1
  return 0
}

if wrk2_works "$DEST"; then
  echo "wrk2 already works: $DEST"
  exit 0
fi
if wrk2_works "$(command -v wrk2 2>/dev/null || true)"; then
  echo "wrk2 already works: $(command -v wrk2)"
  exit 0
fi

for tool in git make gcc; do
  command -v "$tool" >/dev/null 2>&1 || {
    echo "missing $tool; install build-essential git first" >&2
    exit 1
  }
done

mkdir -p "$(dirname "$DEST")" "$(dirname "$SRC")"
rm -rf "$SRC"

echo "==> cloning wrk2"
git clone --depth 1 https://github.com/giltene/wrk2.git "$SRC" >/dev/null

echo "==> building LuaJIT 2.1"
git clone --depth 1 https://github.com/LuaJIT/LuaJIT.git "$SRC/luajit21" >/dev/null
make -C "$SRC/luajit21" -j"$(nproc)" >/dev/null

# wrk2 uses the Lua 5.1 alias `luaL_reg`, removed in LuaJIT 2.1.
sed -i 's/struct luaL_reg/struct luaL_Reg/g' "$SRC/src/script.c"

echo "==> building wrk2"
make -C "$SRC" -j"$(nproc)" \
  LDIR="$SRC/luajit21/src" \
  LIBS="$SRC/luajit21/src/libluajit.a -lpthread -lm -lcrypto -lssl -ldl" \
  >/dev/null

install -m 0755 "$SRC/wrk" "$DEST"
echo "==> installed $DEST"

if wrk2_works "$DEST"; then
  echo "OK"
else
  echo "build did not produce a working wrk2" >&2
  exit 1
fi
