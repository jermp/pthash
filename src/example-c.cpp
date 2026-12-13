#include <fstream>
#include <iostream>

#include "parser.hpp"
#include "pthash.hpp"
#include "util.hpp"

/*
    Builds a function and compiles it to the C++ header pthash-example.hpp, with its index
    table and key table, as pthash --compile --ordered --keys. The keys are written to
    pthash-example-keys.dat, both for example-inc.
*/

template <typename Function>
int compile_example(std::vector<uint64_t> const& keys, pthash::build_configuration const& config) {
    using namespace pthash;
    Function f;
    std::cout << "building the function..." << std::endl;
    f.build_in_internal_memory(keys.begin(), keys.size(), config);
    double bits_per_key = static_cast<double>(f.num_bits()) / f.num_keys();
    std::cout << "function uses " << bits_per_key << " [bits/key]" << std::endl;
    if (!check(keys.begin(), f)) return 1;

    const std::string header("pthash-example.hpp");
    std::cout << "compiling the function to " << header << std::endl;
    std::ofstream out(header);
    compile_header(out, "example-c");
    compile_function<uint64_t>(out, f);

    /* the index table for the order-preserving pthash_lookup() */
    key_index_table index;
    index.build(keys.begin(), keys.size(), f);
    compile_index<uint64_t>(out, index, "pthash", false);

    /* the key table for pthash_find(), to detect keys not in the set */
    key_table<uint64_t> table;
    table.build(keys.begin(), keys.size(), f);
    compile_keys<uint64_t>(out, table, "pthash", false);
    out.close();

    const std::string keys_filename("pthash-example-keys.dat");
    std::cout << "writing the keys to " << keys_filename << std::endl;
    std::ofstream keys_file(keys_filename);
    for (auto key : keys) keys_file << key << '\n';
    return 0;
}

int main(int argc, char** argv) {
    using namespace pthash;
    cmd_line_parser::parser parser(argc, argv);
    parser.add("avg_partition_size", "Average partition size (default: 0, a single function).",
               "-p", false);
    parser.add("dense_partitioning", "Activate dense partitioning.", "--dense", false, true);
    if (!parser.parse()) return 1;

    static const uint64_t num_keys = 10000;
    static const uint64_t seed = 1234567890;
    std::cout << "generating input data..." << std::endl;
    std::vector<uint64_t> keys = distinct_uints<uint64_t>(num_keys, seed);

    build_configuration config;
    config.seed = seed;
    config.lambda = 5;
    config.alpha = 0.97;
    config.minimal = true;
    config.verbose = false;
    config.num_threads = 1;
    config.avg_partition_size =
        parser.parsed("avg_partition_size") ? parser.get<uint64_t>("avg_partition_size") : 0;
    config.dense_partitioning = parser.get<bool>("dense_partitioning");

    if (config.dense_partitioning) {
        if (config.avg_partition_size == 0) config.avg_partition_size = 1000;
        return compile_example<dense_partitioned_phf<xxhash_128, opt_bucketer, R_int, true>>(
            keys, config);
    }
    if (config.avg_partition_size != 0) {
        return compile_example<
            partitioned_phf<xxhash_128, skew_bucketer, dictionary_dictionary, true>>(keys,
                                                                                     config);
    }
    return compile_example<single_phf<xxhash_128, skew_bucketer, dictionary_dictionary, true>>(
        keys, config);
}
