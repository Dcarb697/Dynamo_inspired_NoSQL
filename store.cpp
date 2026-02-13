#include "store.h"
#include "common.h"
#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <cstring>
#include <fstream>
#include <stdexcept>
#include <zlib.h>
#include <atomic>
#include <vector>

// Ensures that an entire buffer is written to a file descriptor.
static bool writeAll(int fd, const void* buf, size_t len) {
    const char* p = static_cast<const char*>(buf);
    size_t off = 0;

    while (off < len) {
        ssize_t n = ::write(fd, p + off, len - off);
        if (n <= 0) return false;
        off += static_cast<size_t>(n);
    }

    return true;
}

// Initializes the store, replays the WAL, and opens it for appends.
KeyValueStore::KeyValueStore(std::string path)
    : walPath(std::move(path)),
      snapshotPath(walPath + ".snapshot") {

    loadSnapshot();
    replay();

    walFd = ::open(walPath.c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
    if (walFd < 0) {
        throw std::runtime_error("failed to open WAL");
    }
}

// Ensures all persistent state is flushed before destruction.
KeyValueStore::~KeyValueStore() {
    shutdown();
}

/*
 * Replays the WAL to reconstruct in-memory state.
 * Stops at the first corrupted or incomplete record.
 */
void KeyValueStore::replay() {
    std::ifstream in(walPath, std::ios::binary);
    if (!in) return;

    while (true) {
        uint32_t record_len_net{};
        if (!in.read(reinterpret_cast<char*>(&record_len_net),
                     static_cast<std::streamsize>(sizeof(record_len_net))))
            break;

        uint32_t record_len = ntohl(record_len_net);
        std::vector<char> record(record_len);

        if (!in.read(record.data(),
                     static_cast<std::streamsize>(record_len)))
            break;

        uint32_t crc_net{};
        in.read(reinterpret_cast<char*>(&crc_net),
                static_cast<std::streamsize>(sizeof(crc_net)));

        uint32_t calc = crc32(0L, Z_NULL, 0);
        calc = crc32(calc,
                     reinterpret_cast<const unsigned char*>(record.data()),
                     record_len);

        if (calc != ntohl(crc_net))
            break;

        const char* p = record.data();

        uint16_t klen;
        uint32_t vlen;
        uint64_t ver;

        std::memcpy(&klen, p, sizeof(klen)); p += sizeof(klen);
        std::memcpy(&vlen, p, sizeof(vlen)); p += sizeof(vlen);
        std::memcpy(&ver,  p, sizeof(ver));  p += sizeof(ver);

        std::string key(p, ntohs(klen)); p += ntohs(klen);
        std::string val(p, ntohl(vlen));

        store[key] = {val, ntohll(ver)};
    }
}

// Writes a versioned PUT to the WAL and updates memory.
void KeyValueStore::put(const std::string& key, const Value& v) {
    std::lock_guard<std::mutex> lock(mtx);

    auto it = store.find(key);
    if (it != store.end() && v.version < it->second.version)
        return;

    uint16_t klen = htons(key.size());
    uint32_t vlen = htonl(v.data.size());
    uint64_t ver  = htonll(v.version);

    uint32_t record_len =
        sizeof(klen) + sizeof(vlen) + sizeof(ver) +
        key.size() + v.data.size();

    std::vector<char> record(record_len);
    char* p = record.data();

    std::memcpy(p, &klen, sizeof(klen)); p += sizeof(klen);
    std::memcpy(p, &vlen, sizeof(vlen)); p += sizeof(vlen);
    std::memcpy(p, &ver,  sizeof(ver));  p += sizeof(ver);
    std::memcpy(p, key.data(), key.size()); p += key.size();
    std::memcpy(p, v.data.data(), v.data.size());

    uint32_t crc = crc32(0L, Z_NULL, 0);
    crc = crc32(crc,
                reinterpret_cast<const unsigned char*>(record.data()),
                record_len);

    uint32_t record_len_net = htonl(record_len);
    uint32_t crc_net = htonl(crc);

    writeAll(walFd, &record_len_net, sizeof(record_len_net));
    writeAll(walFd, record.data(), record_len);
    writeAll(walFd, &crc_net, sizeof(crc_net));
    fsync(walFd);

    store[key] = v;
}

// Retrieves a value if present.
bool KeyValueStore::get(const std::string& key, Value& v) {
    std::lock_guard<std::mutex> lock(mtx);

    auto it = store.find(key);
    if (it == store.end()) return false;

    v = it->second;
    return true;
}

// Serializes the full store to a snapshot file.
bool KeyValueStore::saveSnapshot() {
    std::lock_guard<std::mutex> lock(mtx);

    std::ofstream out(snapshotPath,
                      std::ios::binary | std::ios::trunc);
    if (!out) return false;

    uint64_t count = store.size();
    out.write(reinterpret_cast<char*>(&count),
              static_cast<std::streamsize>(sizeof(count)));

    for (const auto& [key, val] : store) {
        uint16_t klen = key.size();
        uint32_t vlen = val.data.size();
        uint64_t ver  = val.version;

        out.write(reinterpret_cast<char*>(&klen),
                  static_cast<std::streamsize>(sizeof(klen)));
        out.write(reinterpret_cast<char*>(&vlen),
                  static_cast<std::streamsize>(sizeof(vlen)));
        out.write(reinterpret_cast<char*>(&ver),
                  static_cast<std::streamsize>(sizeof(ver)));

        out.write(key.data(),
                  static_cast<std::streamsize>(key.size()));
        out.write(val.data.data(),
                  static_cast<std::streamsize>(val.data.size()));
    }

    return out.good();
}

// Loads the snapshot file into memory.
bool KeyValueStore::loadSnapshot() {
    std::ifstream in(snapshotPath, std::ios::binary);
    if (!in) return false;

    uint64_t count;
    in.read(reinterpret_cast<char*>(&count),
            static_cast<std::streamsize>(sizeof(count)));

    for (uint64_t i = 0; i < count; i++) {
        uint16_t klen;
        uint32_t vlen;
        uint64_t ver;

        in.read(reinterpret_cast<char*>(&klen),
                static_cast<std::streamsize>(sizeof(klen)));
        in.read(reinterpret_cast<char*>(&vlen),
                static_cast<std::streamsize>(sizeof(vlen)));
        in.read(reinterpret_cast<char*>(&ver),
                static_cast<std::streamsize>(sizeof(ver)));

        std::string key(klen, '\0');
        std::string val(vlen, '\0');

        in.read(key.data(),
                static_cast<std::streamsize>(klen));
        in.read(val.data(),
                static_cast<std::streamsize>(vlen));

        store[key] = {val, ver};
    }

    return true;
}

// Clears the WAL while preserving in-memory state.
bool KeyValueStore::truncateWAL() {
    std::lock_guard<std::mutex> lock(mtx);

    if (walFd >= 0) close(walFd);
    walFd = ::open(walPath.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);

    return walFd >= 0;
}

// Flushes all persistent state and closes resources.
void KeyValueStore::shutdown() {
    static std::atomic<bool> once{false};
    if (once.exchange(true)) return;

    saveSnapshot();
    truncateWAL();

    if (walFd >= 0) {
        fsync(walFd);
        close(walFd);
        walFd = -1;
    }
}