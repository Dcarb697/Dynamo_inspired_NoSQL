#pragma once

#include <map>
#include <vector>
#include <string>
#include <functional>

// Represents a storage node in the cluster.
struct Node {
    std::string host;
    int port = 0;
};

// Consistent hashing ring used to determine replica placement.
class HashRing {
    std::map<uint32_t, Node> ring;

    static uint32_t hash(const std::string& s) {
        return std::hash<std::string>{}(s);
    }

public:
   // Adds a node to the ring using virtual nodes to improve key distribution.
    void addNode(const Node& n, int vnodes = 100) {
        for (int i = 0; i < vnodes; i++) {
            ring[hash(n.host + ":" +
                      std::to_string(n.port) +
                      "#" +
                      std::to_string(i))] = n;
        }
    }

    // Returns the replica set for a given key.
    std::vector<Node> getReplicas(const std::string& key, int rf) {
        std::vector<Node> out;
        uint32_t h = hash(key);

        auto it = ring.lower_bound(h);
        if (it == ring.end()) it = ring.begin();

        while (out.size() < static_cast<size_t>(rf)) {
            out.push_back(it->second);
            if (++it == ring.end()) it = ring.begin();
        }

        return out;
    }
};