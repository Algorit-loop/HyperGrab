# Source this file (Git Bash):  source ./env.sh
# Activates the project-local toolchain. Nothing is installed outside this folder.
HG_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export RUSTUP_HOME="$HG_ROOT/.toolchain/rustup"
export CARGO_HOME="$HG_ROOT/.toolchain/cargo"
export NPM_CONFIG_CACHE="$HG_ROOT/.toolchain/npm-cache"
if [ -d "$HG_ROOT/.toolchain/node" ]; then
  export PATH="$HG_ROOT/.toolchain/node:$CARGO_HOME/bin:$PATH"
else
  export PATH="$CARGO_HOME/bin:$PATH"
fi
if [ -d "$HG_ROOT/.toolchain/aria2" ]; then
  export PATH="$HG_ROOT/.toolchain/aria2:$PATH"
fi
# Keep temp files (test fixtures, tempdirs) inside the project as well.
export TMP="$HG_ROOT/.tmp" TEMP="$HG_ROOT/.tmp"
mkdir -p "$TMP"
