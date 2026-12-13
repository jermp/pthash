/*
    Checks a function compiled to C++ headers by pthash --compile, against all its keys.
    Compiled by test/compiled_matrix.sh with:
      -DHEADER='"f.hpp"'               the compiled function, with appended tables or not
      -DINDEX_HEADER='"index.hpp"'     the index table in its own header (--keys-index)
      -DKEYS_HEADER='"keys.hpp"'       the key table in its own header (--keys)
      -DWITH_INDEX, -DWITH_KEYS        check pthash_lookup, pthash_find
      -DSTRING_KEYS                    the keys are the lines of a file, else 64-bit keys
                                       of the binary file of pthash --cache-input
    usage: check_compiled keys_file num_keys minimal
*/
#include <fstream>
#include <iostream>
#include <string>
#include <unordered_set>
#include <vector>

#include HEADER
#ifdef INDEX_HEADER
#include INDEX_HEADER
#endif
#ifdef KEYS_HEADER
#include KEYS_HEADER
#endif

#ifdef STRING_KEYS
typedef std::string key_type;
static std::vector<key_type> read_keys(char const* filename, uint64_t num_keys) {
    std::vector<key_type> keys;
    std::ifstream input(filename);
    for (std::string line; keys.size() != num_keys and std::getline(input, line);) {
        keys.push_back(line);
    }
    return keys;
}
static key_type absent_key(key_type const& key) { return key + '\x01'; }
#else
typedef uint64_t key_type;
static std::vector<key_type> read_keys(char const* filename, uint64_t num_keys) {
    std::vector<key_type> keys(num_keys);
    std::ifstream input(filename, std::ios::binary);
    uint64_t seed;
    input.read(reinterpret_cast<char*>(&seed), sizeof(seed));
    input.read(reinterpret_cast<char*>(keys.data()), num_keys * sizeof(uint64_t));
    if (!input) keys.clear();
    return keys;
}
static key_type absent_key(key_type const& key) { return key + 1; }
#endif

int main(int argc, char** argv) {
    if (argc != 4) {
        std::cerr << "usage: " << argv[0] << " keys_file num_keys minimal\n";
        return 2;
    }
    const uint64_t num_keys = std::stoull(argv[2]);
    const bool minimal = std::stoi(argv[3]);
    const std::vector<key_type> keys = read_keys(argv[1], num_keys);
    if (keys.size() != num_keys) {
        std::cerr << "ERROR: only " << keys.size() << " of " << num_keys << " keys\n";
        return 1;
    }

    uint64_t errors = 0;
    auto error = [&](uint64_t i, std::string const& what, uint64_t value) {
        if (errors++ < 10) std::cerr << "ERROR: key " << i << ": " << what << " " << value << '\n';
    };
    std::unordered_set<uint64_t> positions;
    for (uint64_t i = 0; i != num_keys; ++i) {
        const uint64_t p = pthash_unordered_lookup(keys[i]);
        if ((minimal and p >= num_keys) or !positions.insert(p).second) error(i, "position", p);
#ifdef WITH_INDEX
        const uint64_t index = pthash_lookup(keys[i]);
        if (index != i) error(i, "pthash_lookup", index);
#endif
#ifdef WITH_KEYS
        const uint64_t found = pthash_find(keys[i]);
        if (found != p) error(i, "pthash_find", found);
#endif
    }

    uint64_t num_absent = 0;
#ifdef WITH_KEYS
    /* keys not in the set: the false-positives of the function */
    const std::unordered_set<key_type> set(keys.begin(), keys.end());
    for (uint64_t i = 0; i != num_keys; ++i) {
        const key_type key = absent_key(keys[i]);
        if (set.count(key)) continue;
        ++num_absent;
        if (pthash_find(key) != pthash_not_found) error(i, "pthash_find of absent key", 0);
    }
#endif
    std::cout << num_keys << " keys, " << num_absent << " absent keys, " << errors
              << " errors\n";
    return errors ? 1 : 0;
}
