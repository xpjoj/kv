

#include <cstdint>
#include <exception>
#include <iostream>
#include <vector>
#include "EventLoop.h"

int main() {
    constexpr uint16_t kPort = 8080;

    try {
        EventLoop loop(kPort);
        loop.SetMessageCallback([](int fd, const std::vector<char>& req, std::vector<char>& resp) {
            (void)fd;
            resp = req;
        });
        loop.Init();
        std::cout << "epoll tcp server started on 0.0.0.0:" << kPort << "\n";
        loop.Run();
    } catch (const std::exception& ex) {
        std::cerr << "server start failed: " << ex.what() << "\n";
        return 1;
    }

    return 0;
}