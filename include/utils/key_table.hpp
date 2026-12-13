#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "compact_vector.hpp"
#include "elias_fano.hpp"

namespace pthash {

/*
    Tables by the positions of a function f, built with one pass over its keys:

    - key_index_table: the index of each key in the input, for an order-preserving lookup,
      as compact_vector of ceil(log2(num_keys)) bits per position.

    - key_table<Key>: the keys, to detect the false-positives of f, i.e. keys not in its set.
      uint64_t keys as compact_vector of the bits of the largest key per position.
      String keys concatenated, with their start offsets as elias_fano.
      The free positions of a non-minimal f hold the first key, which f maps elsewhere.

    The key iterators are dereferenced once per key, as lines_iterator reads on dereference.
*/

/* the range of the positions of f */
template <typename Function>
uint64_t num_positions(Function const& f) {
    return Function::minimal ? f.num_keys() : f.table_size();
}

struct key_index_table {
    template <typename Iterator, typename Function>
    void build(Iterator keys, uint64_t num_keys, Function const& f) {
        std::vector<uint64_t> indices(num_positions(f), 0);
        for (uint64_t i = 0; i != num_keys; ++i, ++keys) {
            auto const& key = *keys;
            indices[f(key)] = i;
        }
        m_indices.build(indices.begin(), indices.size());
    }

    /* the index of the key at position p */
    uint64_t operator[](uint64_t p) const { return m_indices.access(p); }

    uint64_t size() const { return m_indices.size(); }
    uint64_t num_bits() const { return m_indices.num_bytes() * 8; }

    template <typename Visitor>
    void visit(Visitor& visitor) const {
        visitor.visit(m_indices);
    }

    template <typename Visitor>
    void visit(Visitor& visitor) {
        visitor.visit(m_indices);
    }

private:
    bits::compact_vector m_indices;
};

template <typename Key>
struct key_table;

template <>
struct key_table<uint64_t> {
    template <typename Iterator, typename Function>
    void build(Iterator keys, uint64_t num_keys, Function const& f) {
        std::vector<uint64_t> table(num_positions(f));
        std::vector<bool> taken(num_positions(f));
        uint64_t first = 0;
        for (uint64_t i = 0; i != num_keys; ++i, ++keys) {
            auto const& key = *keys;
            uint64_t p = f(key);
            table[p] = key;
            taken[p] = true;
            if (i == 0) first = key;
        }
        for (uint64_t p = 0; p != table.size(); ++p) {
            if (!taken[p]) table[p] = first;
        }
        m_keys.build(table.begin(), table.size());
    }

    /* if key is the key at position p */
    bool equals(uint64_t p, uint64_t key) const { return m_keys.access(p) == key; }

    uint64_t size() const { return m_keys.size(); }
    uint64_t num_bits() const { return m_keys.num_bytes() * 8; }

    template <typename Visitor>
    void visit(Visitor& visitor) const {
        visitor.visit(m_keys);
    }

    template <typename Visitor>
    void visit(Visitor& visitor) {
        visitor.visit(m_keys);
    }

private:
    bits::compact_vector m_keys;
};

template <>
struct key_table<std::string> {
    template <typename Iterator, typename Function>
    void build(Iterator keys, uint64_t num_keys, Function const& f) {
        std::vector<std::string> table(num_positions(f));
        std::vector<bool> taken(num_positions(f));
        std::string first;
        for (uint64_t i = 0; i != num_keys; ++i, ++keys) {
            std::string key(*keys);
            uint64_t p = f(key);
            if (i == 0) first = key;
            table[p] = std::move(key);
            taken[p] = true;
        }
        std::vector<uint64_t> offsets;
        offsets.reserve(table.size() + 1);
        std::vector<char> chars;
        for (uint64_t p = 0; p != table.size(); ++p) {
            std::string const& key = taken[p] ? table[p] : first;
            offsets.push_back(chars.size());
            chars.insert(chars.end(), key.begin(), key.end());
        }
        offsets.push_back(chars.size());
        m_offsets.encode(offsets.begin(), offsets.size());
        m_chars = std::move(chars);
    }

    /* if key is the key at position p */
    bool equals(uint64_t p, std::string_view key) const {
        uint64_t begin = m_offsets.access(p);
        uint64_t end = m_offsets.access(p + 1);
        return std::string_view(m_chars.data() + begin, end - begin) == key;
    }

    uint64_t size() const { return m_offsets.size() - 1; }
    uint64_t num_bits() const { return (m_offsets.num_bytes() + m_chars.size()) * 8; }

    template <typename Visitor>
    void visit(Visitor& visitor) const {
        visit_impl(visitor, *this);
    }

    template <typename Visitor>
    void visit(Visitor& visitor) {
        visit_impl(visitor, *this);
    }

private:
    template <typename Visitor, typename T>
    static void visit_impl(Visitor& visitor, T&& t) {
        visitor.visit(t.m_offsets);
        visitor.visit(t.m_chars);
    }

    bits::elias_fano<false, false> m_offsets;
    essentials::owning_span<char> m_chars;
};

}  // namespace pthash
