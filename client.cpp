#include "common.h"
#include "hashring.h"
#include "store.h"
#include <arpa/inet.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <chrono>
#include <string>
#include <vector>
#include <iostream>

constexpr int N = 3;    // replication factor
constexpr int W = 2;    // write quorum
constexpr int R = 2;    // read quorum

/*
 * Returns the current time in milliseconds since epoch.
 * Used as a monotonically increasing version.
 */
static uint64_t now() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

// Writes a complete buffer to a file descriptor.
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

// Reads a complete buffer from a file descriptor.
static bool readAll(int fd, void* buf, size_t len) {
    char* p = static_cast<char*>(buf);
    size_t off = 0;

    while (off < len) {
        ssize_t n = ::read(fd, p + off, len - off);
        if (n <= 0) return false;
        off += static_cast<size_t>(n);
    }

    return true;
}

// Sends a PUT request to a single replica and waits for an acknowledgment.
static bool sendPut(const Node& n, const std::string& key, const std::string& val, uint64_t ver) {
    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return false;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(n.port);
    inet_pton(AF_INET, n.host.c_str(), &addr.sin_addr);

    if (::connect(sock,
                  reinterpret_cast<sockaddr*>(&addr),
                  sizeof(addr)) < 0) {
        close(sock);
        return false;
    }

    MessageHeader h = makeHeader(1, MsgType::PUT, key.size(), val.size(), ver);

    h.keyLen = htons(h.keyLen);
    h.valueLen = htonl(h.valueLen);
    h.valueVersion = htonll(h.valueVersion);

    uint32_t crc = crc32_wrapper(&h, sizeof(h) - sizeof(h.checksum));
    crc = crc32_wrapper(key.data(), key.size(), crc);
    crc = crc32_wrapper(val.data(), val.size(), crc);
    h.checksum = htonl(crc);

    bool ok = writeAll(sock, &h, sizeof(h)) &&
              writeAll(sock, key.data(), key.size()) &&
              writeAll(sock, val.data(), val.size());

    MessageHeader resp{};
    if (!readAll(sock, &resp, sizeof(resp))) {
        close(sock);
        return false;
    }

    uint32_t respCrc = ntohl(resp.checksum);
    uint32_t calcCrc = crc32_wrapper(&resp, sizeof(resp) - sizeof(resp.checksum));

    close(sock);
    return ok && respCrc == calcCrc;
}

// Sends a GET request to a single replica and retrieves the value.
static bool sendGet(const Node& n, const std::string& key, Value& v) {
    int sock = ::socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return false;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(n.port);
    inet_pton(AF_INET, n.host.c_str(), &addr.sin_addr);

    if (::connect(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        close(sock);
        return false;
    }

    MessageHeader h = makeHeader(1, MsgType::GET, key.size(), 0, 0);

    h.keyLen = htons(h.keyLen);

    uint32_t crc = crc32_wrapper(&h, sizeof(h) - sizeof(h.checksum));
    crc = crc32_wrapper(key.data(), key.size(), crc);
    h.checksum = htonl(crc);

    if (!writeAll(sock, &h, sizeof(h)) || !writeAll(sock, key.data(), key.size())) {
        close(sock);
        return false;
    }

    MessageHeader resp{};
    if (!readAll(sock, &resp, sizeof(resp))) {
        close(sock);
        return false;
    }

    uint32_t respCrc = ntohl(resp.checksum);
    uint32_t calcCrc = crc32_wrapper(&resp, sizeof(resp) - sizeof(resp.checksum));

    uint32_t valueLen = ntohl(resp.valueLen);
    if (valueLen > 0) {
        v.version = ntohll(resp.valueVersion);
        v.data.resize(valueLen);

        if (!readAll(sock, v.data.data(), valueLen)) {
            close(sock);
            return false;
        }

        calcCrc = crc32_wrapper(v.data.data(), v.data.size(), calcCrc);
    }

    close(sock);
    return respCrc == calcCrc;
}

int main() {
    HashRing ring;
    ring.addNode({"127.0.0.1", 5000});
    ring.addNode({"127.0.0.1", 5001});
    ring.addNode({"127.0.0.1", 5002});

    std::string key = "user123";
    std::string value = "maria";

    auto replicas = ring.getReplicas(key, N);

    uint64_t ver = now();
    int acks = 0;

    for (const auto& n : replicas) {
        std::cout << "[PUT] Connecting to " << n.host << ":" << n.port << "...\n";
        if (sendPut(n, key, value, ver) && ++acks >= W) {
            std::cout << "[PUT] Ack received from " << n.host << ":" << n.port << "\n";
            break;
        } else {
            std::cout << "[PUT] No response from " << n.host << ":" << n.port << "\n";
        }
    }

    Value latest{};
    int reads = 0;

    for (const auto& n : replicas) {
        std::cout << "[GET] Connecting to " << n.host << ":" << n.port << "...\n";
        if (sendGet(n, key, latest) && ++reads >= R) {
            std::cout << "[GET] Value received from " << n.host << ":" << n.port << "\n";
            break;
        } else {
            std::cout << "[GET] No response from " << n.host << ":" << n.port << "\n";
        }
    }

    if (!latest.data.empty()) {
        write(STDOUT_FILENO, latest.data.data(), latest.data.size());
        std::cout << "\n";
    }

    return 0;
}