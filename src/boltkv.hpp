#pragma once

#include <chrono>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <list>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace boltkv {

class Store {
public:
    struct Config {
        size_t max_capacity = 100000;
        std::string wal_path = "boltkv.wal";
        bool enable_wal = true;
    };

    explicit Store(Config cfg) : cfg_(std::move(cfg)) {
        if (cfg_.enable_wal) {
            replay_wal();
            wal_out_.open(cfg_.wal_path, std::ios::binary | std::ios::app);
        }
    }

    ~Store() {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        if (wal_out_.is_open()) {
            wal_out_.flush();
            wal_out_.close();
        }
    }

    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;

    void set(const std::string& key, const std::string& value, uint64_t ttl_ms = 0) {
        uint64_t expiry = (ttl_ms == 0) ? 0 : now_ms() + ttl_ms;
        std::unique_lock<std::shared_mutex> lock(mutex_);

        if (cfg_.enable_wal) {
            append_wal_set(key, value, expiry);
        }

        upsert_locked(key, value, expiry);
        evict_if_needed_locked();
    }

    std::optional<std::string> get(const std::string& key) {
        uint64_t current = now_ms();

        // Fast shared-lock read path for non-expired entries.
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            auto it = index_.find(key);
            if (it == index_.end()) {
                return std::nullopt;
            }
            const Node& node = *it->second;
            if (node.expiry_ms != 0 && current >= node.expiry_ms) {
                // Needs exclusive lock to erase expired key and update LRU.
            } else {
                return node.value;
            }
        }

        // Exclusive lock for expiry cleanup + LRU recency promotion.
        std::unique_lock<std::shared_mutex> lock(mutex_);
        auto it = index_.find(key);
        if (it == index_.end()) {
            return std::nullopt;
        }
        if (it->second->expiry_ms != 0 && current >= it->second->expiry_ms) {
            erase_node_locked(it);
            return std::nullopt;
        }
        lru_.splice(lru_.begin(), lru_, it->second);
        return it->second->value;
    }

    bool erase(const std::string& key) {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        auto it = index_.find(key);
        if (it == index_.end()) {
            return false;
        }
        if (cfg_.enable_wal) {
            append_wal_del(key);
        }
        erase_node_locked(it);
        return true;
    }

    size_t purge_expired() {
        uint64_t current = now_ms();
        std::unique_lock<std::shared_mutex> lock(mutex_);
        size_t removed = 0;
        for (auto it = lru_.begin(); it != lru_.end();) {
            if (it->expiry_ms != 0 && current >= it->expiry_ms) {
                index_.erase(it->key);
                it = lru_.erase(it);
                ++removed;
            } else {
                ++it;
            }
        }
        return removed;
    }

    size_t size() const {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        return index_.size();
    }

    static uint64_t now_ms() {
        using namespace std::chrono;
        return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
    }

private:
    struct Node {
        std::string key;
        std::string value;
        uint64_t expiry_ms = 0;
    };

    using ListIt = std::list<Node>::iterator;

    enum RecordType : uint8_t {
        REC_SET = 1,
        REC_DEL = 2
    };

    Config cfg_;
    mutable std::shared_mutex mutex_;
    std::list<Node> lru_;
    std::unordered_map<std::string, ListIt> index_;
    std::ofstream wal_out_;

    void upsert_locked(const std::string& key, const std::string& value, uint64_t expiry_ms) {
        auto it = index_.find(key);
        if (it != index_.end()) {
            it->second->value = value;
            it->second->expiry_ms = expiry_ms;
            lru_.splice(lru_.begin(), lru_, it->second);
            return;
        }
        lru_.push_front(Node{key, value, expiry_ms});
        index_[key] = lru_.begin();
    }

    void erase_node_locked(std::unordered_map<std::string, ListIt>::iterator it) {
        lru_.erase(it->second);
        index_.erase(it);
    }

    void evict_if_needed_locked() {
        while (index_.size() > cfg_.max_capacity && !lru_.empty()) {
            const Node& oldest = lru_.back();
            index_.erase(oldest.key);
            lru_.pop_back();
        }
    }

    static void write_u8(std::ofstream& out, uint8_t v) {
        out.write(reinterpret_cast<const char*>(&v), sizeof(v));
    }

    static void write_u32(std::ofstream& out, uint32_t v) {
        out.write(reinterpret_cast<const char*>(&v), sizeof(v));
    }

    static void write_u64(std::ofstream& out, uint64_t v) {
        out.write(reinterpret_cast<const char*>(&v), sizeof(v));
    }

    void append_wal_set(const std::string& key, const std::string& value, uint64_t expiry_ms) {
        if (!wal_out_.is_open()) return;
        write_u8(wal_out_, REC_SET);
        write_u32(wal_out_, static_cast<uint32_t>(key.size()));
        write_u32(wal_out_, static_cast<uint32_t>(value.size()));
        write_u64(wal_out_, expiry_ms);
        wal_out_.write(key.data(), static_cast<std::streamsize>(key.size()));
        wal_out_.write(value.data(), static_cast<std::streamsize>(value.size()));
    }

    void append_wal_del(const std::string& key) {
        if (!wal_out_.is_open()) return;
        write_u8(wal_out_, REC_DEL);
        write_u32(wal_out_, static_cast<uint32_t>(key.size()));
        wal_out_.write(key.data(), static_cast<std::streamsize>(key.size()));
    }

    void replay_wal() {
        std::ifstream in(cfg_.wal_path, std::ios::binary);
        if (!in.is_open()) return;

        while (true) {
            uint8_t type = 0;
            if (!in.read(reinterpret_cast<char*>(&type), sizeof(type))) break;

            if (type == REC_SET) {
                uint32_t klen = 0, vlen = 0;
                uint64_t expiry_ms = 0;
                if (!in.read(reinterpret_cast<char*>(&klen), sizeof(klen))) break;
                if (!in.read(reinterpret_cast<char*>(&vlen), sizeof(vlen))) break;
                if (!in.read(reinterpret_cast<char*>(&expiry_ms), sizeof(expiry_ms))) break;

                std::string key(klen, '\0');
                std::string val(vlen, '\0');
                if (!in.read(key.data(), klen)) break;
                if (!in.read(val.data(), vlen)) break;

                upsert_locked(key, val, expiry_ms);
                evict_if_needed_locked();
            } else if (type == REC_DEL) {
                uint32_t klen = 0;
                if (!in.read(reinterpret_cast<char*>(&klen), sizeof(klen))) break;
                std::string key(klen, '\0');
                if (!in.read(key.data(), klen)) break;

                auto it = index_.find(key);
                if (it != index_.end()) {
                    erase_node_locked(it);
                }
            } else {
                break; // Stop replay on truncated/corrupt tail record.
            }
        }
    }
};

} // namespace boltkv