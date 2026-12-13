#include <fstream>
#include <iostream>
#include <unordered_set>
#include <vector>

#include "pthash-example.hpp"  // compiled by example-c

/*
    Checks the function compiled by example-c, included as C++ header, against its keys:
    no files to load, the function is static data of the program.
*/

int main() {
    std::ifstream keys_file("pthash-example-keys.dat");
    std::vector<uint64_t> keys;
    for (uint64_t key; keys_file >> key;) keys.push_back(key);
    if (keys.empty()) {
        std::cerr << "ERROR: no keys, run example-c first" << std::endl;
        return 1;
    }

    uint64_t errors = 0;
    std::unordered_set<uint64_t> positions;
    for (uint64_t i = 0; i != keys.size(); ++i) {
        const uint64_t key = keys[i];
        const uint64_t p = pthash_unordered_lookup(key);
        const uint64_t index = pthash_lookup(key);
        const uint64_t found = pthash_find(key);
        if (i < 10) {
            std::cout << "key " << key << ": position " << p << ", index " << index << std::endl;
        }
        if (p >= keys.size() or !positions.insert(p).second or index != i or found != p) {
            if (errors++ < 10) {
                std::cerr << "ERROR: key " << key << " at " << i << ": position " << p
                          << ", index " << index << ", found " << found << std::endl;
            }
        }
    }

    /* keys not in the set: false-positives of the function, detected by the key table */
    const std::unordered_set<uint64_t> set(keys.begin(), keys.end());
    uint64_t num_absent = 0;
    for (uint64_t key = 0; num_absent != 1000; ++key) {
        if (set.count(key)) continue;
        ++num_absent;
        if (pthash_find(key) != pthash_not_found) {
            if (errors++ < 10) std::cerr << "ERROR: found absent key " << key << std::endl;
        }
    }

    std::cout << keys.size() << " keys, " << num_absent << " absent keys, " << errors
              << " errors" << std::endl;
    return errors ? 1 : 0;
}
