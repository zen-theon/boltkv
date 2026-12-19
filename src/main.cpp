#include "boltkv.hpp"
#include <iostream>
#include <sstream>

int main() {
    boltkv::Store::Config cfg;
    cfg.max_capacity = 1000;
    cfg.wal_path = "demo.wal";
    boltkv::Store store(cfg);

    std::cout << "BoltKV CLI (SET k v [ttl_ms] | GET k | DEL k | PURGE | SIZE | EXIT)\n";
    std::string line;
    while (std::getline(std::cin, line)) {
        std::istringstream iss(line);
        std::string cmd;
        if (!(iss >> cmd)) continue;

        if (cmd == "EXIT") break;
        if (cmd == "SET") {
            std::string k, v;
            uint64_t ttl = 0;
            iss >> k >> v;
            if (iss >> ttl) {
                store.set(k, v, ttl);
            } else {
                store.set(k, v);
            }
            std::cout << "OK\n";
        } else if (cmd == "GET") {
            std::string k;
            iss >> k;
            auto val = store.get(k);
            std::cout << (val ? *val : "(nil)") << "\n";
        } else if (cmd == "DEL") {
            std::string k;
            iss >> k;
            std::cout << (store.erase(k) ? "1" : "0") << "\n";
        } else if (cmd == "PURGE") {
            std::cout << store.purge_expired() << "\n";
        } else if (cmd == "SIZE") {
            std::cout << store.size() << "\n";
        }
    }
    return 0;
}