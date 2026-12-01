#!/bin/bash

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)" || exit 1
data_dir="${1:-$script_dir/../data}"
MSYS2_ARG_CONV_EXCL='/command;/dataDir' exec "$script_dir/../target/debug/rustproto" \
    /command EnsureKemKey /dataDir "$data_dir"
