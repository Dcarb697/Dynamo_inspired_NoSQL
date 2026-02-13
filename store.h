#pragma once

#include <string>
#include <unordered_map>
#include <mutex>
#include <cstdint>

// Represents a stored value along with its logical version.
struct Value {
    std::string data;
    uint64_t version = 0;
};

// Key-value store
class KeyValueStore {
    std::unordered_map<std::string, Value> store;
    std::mutex mtx;

    int walFd = -1;
    std::string walPath;
    std::string snapshotPath;

    void replay();

public:
    explicit KeyValueStore(std::string walPath);
    ~KeyValueStore();

    void put(const std::string& key, const Value& v);
    bool get(const std::string& key, Value& v);

    bool saveSnapshot();
    bool loadSnapshot();
    bool truncateWAL();

    void shutdown();
};