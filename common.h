#pragma once

#include <arpa/inet.h>
#include <zlib.h>
#include <cstdint>

/*
 * Message types exchanged between client and server.
 * Values are explicitly assigned to ensure wire compatibility.
 */
enum class MsgType : uint8_t {
    PUT      = 1,
    GET      = 2,
    PUT_ACK  = 3,
    GET_RESP = 4
};

/*
 * Fixed-size message header transmitted over the network.
 * Structure is packed to guarantee a stable wire layout.
 */
#pragma pack(push, 1)
struct MessageHeader {
    uint8_t  version;        // Protocol version
    MsgType  type;           // Message type
    uint16_t keyLen;         // Length of key payload
    uint32_t valueLen;       // Length of value payload
    uint64_t valueVersion;   // Logical version for conflict resolution
    uint32_t checksum;       // CRC32 over header + payload
};
#pragma pack(pop)

/*
 * Computes a CRC32 checksum using zlib.
 * Can be chained by passing the previous CRC value.
 */
inline uint32_t crc32_wrapper(const void* data, size_t length, uint32_t crc = 0xFFFFFFFF) {
    return crc32(crc, static_cast<const unsigned char*>(data), static_cast<unsigned int>(length));
}

// Converts a 64-bit integer from host to network byte order.
inline uint64_t htonll(uint64_t v) {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    return (static_cast<uint64_t>(htonl(v & 0xFFFFFFFFULL)) << 32) | htonl(v >> 32);
#else
    return v;
#endif
}

// Converts a 64-bit integer from network to host byte order.
inline uint64_t ntohll(uint64_t v) {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    return (static_cast<uint64_t>(ntohl(v & 0xFFFFFFFFULL)) << 32) | ntohl(v >> 32);
#else
    return v;
#endif
}

/*
 * Constructs a message header with fields initialized.
 * The checksum is intentionally left unset.
 */
inline MessageHeader makeHeader(uint8_t version, MsgType type, uint16_t klen, uint32_t vlen, uint64_t ver) {
    MessageHeader h{};
    h.version = version;
    h.type = type;
    h.keyLen = klen;
    h.valueLen = vlen;
    h.valueVersion = ver;
    h.checksum = 0;
    return h;
}