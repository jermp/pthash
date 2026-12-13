#!/usr/bin/env bash
# Lookup benchmark of the functions compiled to C++ headers (static), against the same
# functions loaded from their serialization (load), and mapped (mmap).
# All with the same harness test/bench_compiled.cpp, the best of RUNS lookups of all keys.
# Prints a markdown table. Run it on an idle machine.
#
# usage: script/run_static_benchmark.sh path/to/build
#        build should be a Release build.
# env:   N            number of 64-bit random keys, default: 1000000
#        TYPES        default: "single partitioned dense"
#        CXX, CXXFLAGS for the benchmarks, default: -O3 -march=native.
#                     Defines changing the types, as -DPTHASH_ENABLE_LARGE_BUCKET_ID_TYPE,
#                     must match the build.
#        RUNS         default: 10
#        KEEP=1       keep the work directory

ROOT=$(cd "$(dirname "$0")/.." && pwd)
N=${N:-1000000}
TYPES=${TYPES:-single partitioned dense}
CXX=${CXX:-c++}
CXXFLAGS=${CXXFLAGS:--O3 -march=native}
RUNS=${RUNS:-10}

if [ $# != 1 ] || [ ! -x "$1" ]; then
    echo "usage: $0 path/to/build" >&2
    exit 2
fi
BUILD=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
WORK=$(mktemp -d "${TMPDIR:-/tmp}/pthash-bench.XXXXXX")
INCS=(-I"$ROOT/include" -I"$ROOT/external/bits/include"
      -I"$ROOT/external/bits/external/essentials/include" -I"$ROOT/external/mm_file/include"
      -I"$ROOT/external/xxHash")

json() {  # json name < line
    sed -n "s/.*\"$1\": \"\{0,1\}\([^\",}]*\).*/\1/p"
}
now() {
    date +%s.%N
}
div() {
    echo "$1 / $2" | bc -l
}

echo "n = $N keys, $CXX $CXXFLAGS, $(uname -m), best of $RUNS runs"
echo
echo "| function | encoder | bits/key | load ns/key | mmap ns/key | static ns/key | static/load | load µs | mmap µs | static load µs | header KiB | compile s |"
echo "|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|"
failed=0
for type in $TYPES; do
    case $type in
        single) args=(-b skew); encoders="C C-C D D-D R R-R EF PC" ;;
        partitioned) args=(-b skew -p 100000); encoders="C C-C D D-D R R-R EF PC" ;;
        dense) args=(-b opt --dense); encoders="C C-int D D-int R R-int EF" ;;
    esac
    for encoder in $encoders; do
        name=$type-$encoder
        dir=$WORK/$name
        mkdir -p "$dir"
        if ! (cd "$dir" && "$BUILD" -n "$N" -l 5 -a 0.97 -e "$encoder" -q 0 -t 1 --minimal \
                "${args[@]}" --cache-input -o f.hpp) > "$dir/log" 2>&1 || [ ! -s "$dir/f.hpp" ]; then
            echo "| $type | $encoder | build failed: $(tail -n 1 "$dir/log") |"
            failed=1
            continue
        fi
        bits=$(grep '^{' "$dir/log" | tail -n 1 | json bits_per_key)
        function_type=$(sed -n 's/^inline const \(.*\) pthash_function = .*/\1/p' "$dir/f.hpp")
        start=$(now)
        if ! $CXX -std=c++17 $CXXFLAGS "${INCS[@]}" -DHEADER="\"$dir/f.hpp\"" \
                -DFUNCTION_TYPE="$function_type" -o "$dir/bench" \
                "$ROOT/test/bench_compiled.cpp" > "$dir/cc.log" 2>&1; then
            echo "| $type | $encoder | compile failed: $(grep -m 1 error "$dir/cc.log") |"
            failed=1
            continue
        fi
        compile=$(echo "$(now) - $start" | bc)
        if ! result=$("$dir/bench" "$dir/pthash.input-cache.n=$N.bin" "$N" "$RUNS" "$dir/f.bin" 2>&1); then
            echo "| $type | $encoder | bench failed: $result |"
            failed=1
            continue
        fi
        s=$(json static_nanosec_per_key <<< "$result")
        l=$(json load_nanosec_per_key <<< "$result")
        printf "| %s | %s | %.2f | %.2f | %.2f | %.2f | %.2f | %.1f | %.1f | %.1f | %d | %.1f |\n" \
            "$type" "$encoder" "$bits" "$l" "$(json mmap_nanosec_per_key <<< "$result")" "$s" \
            "$(div "$s" "$l")" "$(div "$(json load_nanosec <<< "$result")" 1000)" \
            "$(div "$(json mmap_nanosec <<< "$result")" 1000)" \
            "$(div "$(json static_load_nanosec <<< "$result")" 1000)" \
            $(( $(stat -c %s "$dir/f.hpp") / 1024 )) "$compile"
        [ "${KEEP:-}" = 1 ] || rm -rf "$dir"
    done
done
if [ "${KEEP:-}" = 1 ]; then echo "kept $WORK"; else rm -rf "$WORK"; fi
exit $failed
