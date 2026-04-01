#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

static constexpr uint16_t kDefaultPort = 8080;
static constexpr const char* kDefaultIp = "127.0.0.1";

static void SendAll(int fd, const char* data, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = ::send(fd, data + sent, len - sent, 0);
        if (n <= 0) {
            throw std::runtime_error("send failed");
        }
        sent += static_cast<size_t>(n);
    }
}

static void RecvAll(int fd, char* data, size_t len) {
    size_t got = 0;
    while (got < len) {
        ssize_t n = ::recv(fd, data + got, len - got, 0);
        if (n <= 0) {
            throw std::runtime_error("recv failed");
        }
        got += static_cast<size_t>(n);
    }
}

static void SendFrame(int fd, const std::vector<char>& payload) {
    uint32_t len = static_cast<uint32_t>(payload.size());
    uint32_t len_be = htonl(len);
    SendAll(fd, reinterpret_cast<const char*>(&len_be), sizeof(len_be));
    if (!payload.empty()) {
        SendAll(fd, payload.data(), payload.size());
    }
}

static std::vector<char> RecvFrame(int fd) {
    uint32_t len_be = 0;
    RecvAll(fd, reinterpret_cast<char*>(&len_be), sizeof(len_be));
    uint32_t len = ntohl(len_be);

    std::vector<char> payload(len);
    if (len > 0) {
        RecvAll(fd, payload.data(), payload.size());
    }
    return payload;
}

int main(int argc, char* argv[]) {
    const char* ip = (argc >= 2) ? argv[1] : kDefaultIp;
    uint16_t port = kDefaultPort;
    if (argc >= 3) {
        int p = std::stoi(argv[2]);
        if (p <= 0 || p > 65535) {
            std::cerr << "invalid port: " << p << "\n";
            return 1;
        }
        port = static_cast<uint16_t>(p);
    }

    int fd = -1;
    try {
        fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) {
            throw std::runtime_error("socket failed");
        }

        sockaddr_in addr {};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        if (::inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
            throw std::runtime_error("invalid ip");
        }

        if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            throw std::runtime_error(std::string("connect failed: ") + std::strerror(errno));
        }

        std::cout << "connected to " << ip << ":" << port << "\n";
        std::cout << "input message, empty line to quit\n";

        std::string line;
        while (true) {
            std::cout << "> ";
            if (!std::getline(std::cin, line)) {
                break;
            }
            if (line.empty()) {
                break;
            }

            std::vector<char> req(line.begin(), line.end());
            SendFrame(fd, req);

            std::vector<char> resp = RecvFrame(fd);
            std::string resp_str(resp.begin(), resp.end());
            std::cout << "server: " << resp_str << "\n";
        }

        ::close(fd);
        return 0;
    } catch (const std::exception& ex) {
        std::cerr << "client error: " << ex.what() << "\n";
        if (fd >= 0) {
            ::close(fd);
        }
        return 1;
    }
}
