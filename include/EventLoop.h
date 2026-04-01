#pragma once

#include <cstdint>
#include <functional>
#include <vector>

class EventLoop {
public:
    using MessageCallback = std::function<void(int, const std::vector<char>&, std::vector<char>&)>;

    explicit EventLoop(uint16_t port);
    ~EventLoop();

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    void Init();
    void Run();
    void SetMessageCallback(MessageCallback cb);

private:
    void AcceptConnections();
    bool HandleRead(int fd);
    bool HandleWrite(int fd);
    void CloseClient(int fd);

private:
    uint16_t listen_port_ = 0;
    int listen_fd_ = -1;
    int epoll_fd_ = -1;

    struct Impl;
    Impl* impl_ = nullptr;
};

