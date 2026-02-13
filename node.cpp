#include "common.h"
#include "store.h"
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <thread>
#include <string>
#include <iostream>

/*
 * Reads exactly len bytes from a socket.
 * Returns false if the connection is closed or an error occurs.
 */
static bool readAll(int sock, void* buf, size_t len) {
    size_t off = 0;
    char* p = static_cast<char*>(buf);

    while (off < len) {
        ssize_t n = ::read(sock, p + off, len - off);
        if (n <= 0) return false;
        off += static_cast<size_t>(n);
    }

    return true;
}

/*
 * Writes exactly len bytes to a socket.
 * Returns false if the connection breaks.
 */
static bool writeAll(int sock, const void* buf, size_t len) {
    size_t off = 0;
    const char* p = static_cast<const char*>(buf);

    while (off < len) {
        ssize_t n = ::write(sock, p + off, len - off);
        if (n <= 0) return false;
        off += static_cast<size_t>(n);
    }

    return true;
}

/*
 * Handles a single client connection.
 * Validates message integrity, executes the request, and sends a response.
 */
static void handleClient(int sock, KeyValueStore& kv) {
    MessageHeader h{};
    if (!readAll(sock, &h, sizeof(h))) {
        close(sock);
        return;
    }

    // Convert multi-byte fields from network to host order
    h.keyLen       = ntohs(h.keyLen);
    h.valueLen     = ntohl(h.valueLen);
    h.valueVersion = ntohll(h.valueVersion);
    uint32_t receivedCrc = ntohl(h.checksum);

    std::string key(h.keyLen, '\0');
    if (!readAll(sock, key.data(), h.keyLen)) {
        close(sock);
        return;
    }

    std::string value;
    if (h.type == MsgType::PUT) {
        value.resize(h.valueLen);
        if (!readAll(sock, value.data(), h.valueLen)) {
            close(sock);
            return;
        }
    }

    // Recompute CRC using network byte order header
    MessageHeader tmp = h;
    tmp.keyLen       = htons(h.keyLen);
    tmp.valueLen     = htonl(h.valueLen);
    tmp.valueVersion = htonll(h.valueVersion);
    tmp.checksum     = 0;

    uint32_t calcCrc = crc32_wrapper(&tmp, sizeof(tmp) - sizeof(tmp.checksum));
    calcCrc = crc32_wrapper(key.data(), key.size(), calcCrc);
    if (h.type == MsgType::PUT) {
        calcCrc = crc32_wrapper(value.data(), value.size(), calcCrc);
    }

    if (calcCrc != receivedCrc) {
        std::cerr << "Checksum mismatch, dropping request\n";
        close(sock);
        return;
    }

    if (h.type == MsgType::PUT) {
        kv.put(key, {value, h.valueVersion});

        MessageHeader resp = makeHeader(1, MsgType::PUT_ACK, 0, 0, 0);
        resp.checksum = htonl(crc32_wrapper(&resp, sizeof(resp) - sizeof(resp.checksum)));

        writeAll(sock, &resp, sizeof(resp));
    }

    if (h.type == MsgType::GET) {
        Value v;
        MessageHeader resp = makeHeader(1, MsgType::GET_RESP, 0, 0, 0);

        if (kv.get(key, v)) {
            resp.valueLen     = htonl(static_cast<uint32_t>(v.data.size()));
            resp.valueVersion = htonll(v.version);
        }

        uint32_t crc = crc32_wrapper(&resp, sizeof(resp) - sizeof(resp.checksum));
        if (!v.data.empty()) {
            crc = crc32_wrapper(v.data.data(), v.data.size(), crc);
        }
        resp.checksum = htonl(crc);

        writeAll(sock, &resp, sizeof(resp));
        if (!v.data.empty()) {
            writeAll(sock, v.data.data(), v.data.size());
        }
    }

    close(sock);
}

/*
 * Starts a TCP server and dispatches each client connection to a detached worker thread.
 */
int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: " << argv[0] << " <port>\n";
        return 1;
    }

    int port = std::stoi(argv[1]);
    KeyValueStore kv("node_" + std::to_string(port) + ".wal");

    int server = ::socket(AF_INET, SOCK_STREAM, 0);
    if (server < 0) {
        perror("socket");
        return 1;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    addr.sin_port = htons(port);

    if (::bind(server, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        perror("bind");
        return 1;
    }

    if (::listen(server, 16) < 0) {
        perror("listen");
        return 1;
    }

    std::cout << "Server listening on port " << port << "\n";

    while (true) {
        int client = ::accept(server, nullptr, nullptr);
        if (client < 0) {
            perror("accept");
            continue;
        }

        std::thread(handleClient, client, std::ref(kv)).detach();
    }
}