#!/usr/bin/env bash
# Test matrix of the functions compiled to C++ headers (pthash --compile):
#   single, partitioned and dense partitioned functions x their encoders, and x the bucketers
#   x minimal or not x uint64_t or string keys
#   x the index and key tables appended to the header, or in their own headers.
# Each function is compiled with test/check_compiled.cpp, which checks all keys.
#
# usage: test/compiled_matrix.sh path/to/build
# env:   CXX, CXXFLAGS     compiler and flags of the headers. Defines changing the types,
#                          as -DPTHASH_ENABLE_LARGE_BUCKET_ID_TYPE, must match the build.
#        TYPES             default: "single partitioned dense"
#        JOBS              parallel jobs, default: nproc
#        KEEP=1            keep the work directory

ROOT=$(cd "$(dirname "$0")/.." && pwd)

one() {
    local name=$1 type=$2 encoder=$3 bucketer=$4 minimal=$5 keys=$6 tables=$7
    local n=20000 dir="$WORK/$name"
    mkdir -p "$dir"
    local args=(-n "$n" -l 5 -a 0.97 -e "$encoder" -b "$bucketer" -q 0 -s 1234567890 -t 1
                -o "$dir/f.hpp")
    local defs=(-DHEADER="\"$dir/f.hpp\"" -DWITH_INDEX -DWITH_KEYS)
    local keys_file="$dir/pthash.input-cache.n=$n.bin"
    case $type in
        partitioned) args+=(-p 5000) ;;
        dense) args+=(--dense) ;;
    esac
    [ "$minimal" = 1 ] && args+=(--minimal)
    if [ "$keys" = string ]; then
        keys_file=$WORK/strings.txt
        args+=(-i "$keys_file")
        defs+=(-DSTRING_KEYS)
    else
        args+=(--cache-input)  # the random keys, for the check
    fi
    if [ "$tables" = appended ]; then
        args+=(--ordered --keys "$dir/f.hpp")
    else
        args+=(--keys-index "$dir/index.hpp" --keys "$dir/keys.hpp")
        defs+=(-DINDEX_HEADER="\"$dir/index.hpp\"" -DKEYS_HEADER="\"$dir/keys.hpp\"")
    fi
    local log="$dir/log"
    {
        echo "build ${args[*]}"
        # an unknown encoder is no error, but there is no header
        (cd "$dir" && "$BUILD" "${args[@]}") && [ -s "$dir/f.hpp" ] ||
            { echo "FAIL: build"; false; } &&
        $CXX -std=c++17 $CXXFLAGS "${INCS[@]}" "${defs[@]}" -o "$dir/check" \
            "$ROOT/test/check_compiled.cpp" || { echo "FAIL: compile"; false; } &&
        "$dir/check" "$keys_file" "$n" "$minimal" || { echo "FAIL: check"; false; }
    } > "$log" 2>&1
    local status=$?
    # one file per job, as the parallel outputs would interleave
    if [ $status = 0 ]; then
        echo "ok   $name: $(tail -n 1 "$log")"
        [ "${KEEP:-}" = 1 ] || rm -rf "$dir"
    else
        echo "FAIL $name"
        tail -n 30 "$log" | sed 's/^/     /'
    fi > "$WORK/$name.result"
    return $status
}

INCS=(-I"$ROOT/include" -I"$ROOT/external/bits/include"
      -I"$ROOT/external/bits/external/essentials/include" -I"$ROOT/external/mm_file/include"
      -I"$ROOT/external/xxHash")

if [ "${1:-}" = --one ]; then
    shift
    one "$@"
    exit
fi

if [ $# != 1 ] || [ ! -x "$1" ]; then
    echo "usage: $0 path/to/build" >&2
    exit 2
fi
export ROOT
export BUILD=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
export CXX=${CXX:-c++}
export CXXFLAGS=${CXXFLAGS:--O1 -g -Wall -Wextra -Wno-missing-braces -Wno-unused-function -march=native -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer}
export WORK=$(mktemp -d "${TMPDIR:-/tmp}/pthash-compiled.XXXXXX")
TYPES=${TYPES:-single partitioned dense}
JOBS=${JOBS:-$(nproc)}

# distinct string keys
awk 'BEGIN { for (i = 0; i < 20000; i++) printf "key-%d-%08x\n", i, (i * 2654435761) % 4294967296 }' \
    > "$WORK/strings.txt"

for type in $TYPES; do
    # bucketer:encoders: all encoders with one bucketer, and the other bucketers
    if [ "$type" = dense ]; then
        variants="opt:C,C-int,D,D-int,R,R-int,EF uniform:D-int skew:D-int"
    else
        variants="skew:C,C-C,D,D-D,R,R-R,EF,PC uniform:D-D opt:D-D"
    fi
    for variant in $variants; do
        bucketer=${variant%%:*}
        encoders=${variant#*:}
        for encoder in ${encoders//,/ }; do
            for minimal in 1 0; do
                for keys in uint64 string; do
                    for tables in appended separate; do
                        echo "$type-$encoder-$bucketer-m$minimal-$keys-$tables $type $encoder $bucketer $minimal $keys $tables"
                    done
                done
            done
        done
    done
done | xargs -P "$JOBS" -L 1 bash "$0" --one

cat "$WORK"/*.result
total=$(cat "$WORK"/*.result | grep -c '^ok\|^FAIL')
failed=$(cat "$WORK"/*.result | grep -c '^FAIL')
echo "$((total - failed)) of $total compiled functions ok"
if [ "${KEEP:-}" = 1 ] || [ "$failed" != 0 ]; then echo "kept $WORK"; else rm -rf "$WORK"; fi
[ "$failed" = 0 ] && [ "$total" -gt 0 ]
