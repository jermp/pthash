/*
    Lookup benchmark of a function compiled to a C++ header by pthash --compile (static),
    against the same function loaded from its serialization (load), and mapped (mmap).
    The serialization is the image of the header, written to a file.

    Compiled by script/run_static_benchmark.sh with
      -DHEADER='"f.hpp"' -DFUNCTION_TYPE='pthash::single_phf<...>'  the type of f in the header
    usage: bench_compiled keys_file num_keys runs tmp_file
      keys_file: the binary file of pthash --cache-input
    Prints the best of the runs as json.
*/
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

#include HEADER

typedef essentials::timer<std::chrono::high_resolution_clock, std::chrono::nanoseconds> timer;

template <typename Lookup>
double nanosec_per_key(std::vector<uint64_t> const& keys, Lookup lookup) {
    timer t;
    t.start();
    for (auto key : keys) {
        uint64_t p = lookup(key);
        essentials::do_not_optimize_away(p);
    }
    t.stop();
    return t.elapsed() / keys.size();
}

int main(int argc, char** argv) {
    if (argc != 5) {
        std::cerr << "usage: " << argv[0] << " keys_file num_keys runs tmp_file\n";
        return 2;
    }
    const uint64_t num_keys = std::stoull(argv[2]);
    const uint64_t runs = std::stoull(argv[3]);
    char const* filename = argv[4];

    std::vector<uint64_t> keys(num_keys);
    {
        std::ifstream input(argv[1], std::ios::binary);
        uint64_t seed;
        input.read(reinterpret_cast<char*>(&seed), sizeof(seed));
        input.read(reinterpret_cast<char*>(keys.data()), num_keys * sizeof(uint64_t));
        if (!input) {
            std::cerr << "ERROR: cannot read " << num_keys << " keys\n";
            return 1;
        }
    }
    {
        std::ofstream out(filename, std::ios::binary);
        out.write(reinterpret_cast<char const*>(pthash_function_image),
                  sizeof(pthash_function_image));
    }

    /* the static function is loaded before main(): time its loading again */
    timer t;
    t.start();
    {
        FUNCTION_TYPE image_loaded = pthash::load_image<FUNCTION_TYPE>(pthash_function_image);
        uint64_t p = image_loaded(keys[0]);
        essentials::do_not_optimize_away(p);
    }
    t.stop();
    const double static_load = t.elapsed();

    FUNCTION_TYPE loaded;
    t.reset();
    t.start();
    essentials::load(loaded, filename);
    t.stop();
    const double load = t.elapsed();

    FUNCTION_TYPE mapped;
    t.reset();
    t.start();
    essentials::mmap(mapped, filename);
    t.stop();
    const double mmap = t.elapsed();

    double best_static = 0, best_load = 0, best_mmap = 0;
    for (uint64_t r = 0; r != runs; ++r) {  // interleaved, for the same conditions
        double s = nanosec_per_key(keys, [](uint64_t key) { return pthash_unordered_lookup(key); });
        double l = nanosec_per_key(keys, [&](uint64_t key) { return loaded(key); });
        double m = nanosec_per_key(keys, [&](uint64_t key) { return mapped(key); });
        if (r == 0 or s < best_static) best_static = s;
        if (r == 0 or l < best_load) best_load = l;
        if (r == 0 or m < best_mmap) best_mmap = m;
    }
    for (auto key : keys) {
        if (loaded(key) != pthash_unordered_lookup(key) or mapped(key) != loaded(key)) {
            std::cerr << "ERROR: different positions of key " << key << ": static "
                      << pthash_unordered_lookup(key) << ", loaded " << loaded(key)
                      << ", mapped " << mapped(key) << '\n';
            return 1;
        }
    }
    std::remove(filename);
    // fixed: no exponents for the shell
    std::cout << std::fixed << "{\"static_nanosec_per_key\": " << best_static
              << ", \"load_nanosec_per_key\": " << best_load
              << ", \"mmap_nanosec_per_key\": " << best_mmap
              << ", \"static_load_nanosec\": " << static_load << ", \"load_nanosec\": " << load
              << ", \"mmap_nanosec\": " << mmap << "}\n";
    return 0;
}
