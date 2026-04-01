#include "EventLoop.h"

#include "Connection.h"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <iostream>
#include <stdexcept>
#include <unordered_map>
#include <utility>
#include <vector>

struct EventLoop::Impl {
    std::unordered_map<int, Connection> clients;
    MessageCallback on_message;
};

// Transport framing:
//   [L(u32 network-endian)][V(payload bytes of length L)]
// Payload V is your serialized message (for example: "TLV 序列化后的字节").
static constexpr size_t kLenHeaderSize = 4;
static constexpr uint32_t kMaxFrameSize = 64u * 1024u * 1024u; // 64MB

static void AppendFrame(std::vector<char>& out, const std::vector<char>& payload) {
    uint32_t len = static_cast<uint32_t>(payload.size());
    uint32_t len_be = htonl(len);

    const char* lp = reinterpret_cast<const char*>(&len_be);
    out.insert(out.end(), lp, lp + sizeof(len_be));
    if (!payload.empty()) {
        out.insert(out.end(), payload.begin(), payload.end());
    }
}

static bool TryPopOneFrame(std::vector<char>& in, std::vector<char>& payload) {
    if (in.size() < kLenHeaderSize) {
        return false;
    }

    uint32_t len_be = 0;
    std::memcpy(&len_be, in.data(), sizeof(len_be));
    uint32_t len = ntohl(len_be);

    if (len > kMaxFrameSize) {
        throw std::runtime_error("Frame length too large");
    }

    size_t total = kLenHeaderSize + static_cast<size_t>(len);
    if (in.size() < total) {
        return false; // half packet
    }

    payload.assign(in.begin() + static_cast<std::ptrdiff_t>(kLenHeaderSize),
                    in.begin() + static_cast<std::ptrdiff_t>(total));
    in.erase(in.begin(), in.begin() + static_cast<std::ptrdiff_t>(total));
    return true;
}

static void SetNonBlocking(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        throw std::runtime_error("fcntl F_GETFL failed");
    }
    if (::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        throw std::runtime_error("fcntl F_SETFL O_NONBLOCK failed");
    }
}

static void AddFd(int epoll_fd, int fd, uint32_t events) {
    epoll_event ev {};
    ev.data.fd = fd;
    ev.events = events;
    if (::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0) {
        throw std::runtime_error("epoll_ctl ADD failed");
    }
}

static void ModFd(int epoll_fd, int fd, uint32_t events) {
    epoll_event ev {};
    ev.data.fd = fd;
    ev.events = events;
    if (::epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &ev) < 0) {
        throw std::runtime_error("epoll_ctl MOD failed");
    }
}

static void DelFd(int epoll_fd, int fd) {
    ::epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
}

EventLoop::EventLoop(uint16_t port) : listen_port_(port), impl_(new Impl()) {
    impl_->on_message = [](int, const std::vector<char>& payload, std::vector<char>& response_payload) {
        response_payload = payload;
    };
}

EventLoop::~EventLoop() {
    if (impl_) {
        for (const auto& kv : impl_->clients) {
            ::close(kv.first);
        }
        delete impl_;
        impl_ = nullptr;
    }
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
    }
    if (epoll_fd_ >= 0) {
        ::close(epoll_fd_);
    }
}

void EventLoop::Init() {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        throw std::runtime_error("socket failed");
    }

    int reuse = 1;
    if (::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
        throw std::runtime_error("setsockopt SO_REUSEADDR failed");
    }

    SetNonBlocking(listen_fd_);

    sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(listen_port_);

    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        throw std::runtime_error("bind failed");
    }

    if (::listen(listen_fd_, SOMAXCONN) < 0) {
        throw std::runtime_error("listen failed");
    }

    epoll_fd_ = ::epoll_create1(0);
    if (epoll_fd_ < 0) {
        throw std::runtime_error("epoll_create1 failed");
    }

    AddFd(epoll_fd_, listen_fd_, EPOLLIN);
}

void EventLoop::Run() {
    std::vector<epoll_event> events(128);
    while (true) {
        int n = ::epoll_wait(epoll_fd_, events.data(), static_cast<int>(events.size()), -1);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw std::runtime_error("epoll_wait failed");
        }

        for (int i = 0; i < n; ++i) {
            int fd = events[i].data.fd;
            uint32_t ev = events[i].events;

            if (fd == listen_fd_) {
                AcceptConnections();
                continue;
            }

            if ((ev & EPOLLHUP) || (ev & EPOLLERR) || (ev & EPOLLRDHUP)) {
                CloseClient(fd);
                continue;
            }

            if (ev & EPOLLIN) {
                if (!HandleRead(fd)) {
                    continue;
                }
            }

            if (ev & EPOLLOUT) {
                if (!HandleWrite(fd)) {
                    continue;
                }
            }
        }
    }
}

void EventLoop::SetMessageCallback(MessageCallback cb) {
    if (!cb) {
        throw std::invalid_argument("message callback is empty");
    }
    impl_->on_message = std::move(cb);
}

void EventLoop::AcceptConnections() {
    while (true) {
        sockaddr_in client_addr {};
        socklen_t client_len = sizeof(client_addr);
        int client_fd = ::accept4(listen_fd_, reinterpret_cast<sockaddr*>(&client_addr),
                                  &client_len, SOCK_NONBLOCK);

        if (client_fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            std::cerr << "accept failed: " << std::strerror(errno) << "\n";
            break;
        }

        impl_->clients.emplace(client_fd, Connection {});
        AddFd(epoll_fd_, client_fd, EPOLLIN | EPOLLRDHUP);
        std::cout << "new connection fd=" << client_fd << "\n";
    }
}

bool EventLoop::HandleRead(int fd) {
    char buffer[4096];
    while (true) {
        ssize_t n = ::recv(fd, buffer, sizeof(buffer), 0);
        if (n > 0) {
            auto it = impl_->clients.find(fd);
            if (it == impl_->clients.end()) {
                CloseClient(fd);
                return false;
            }
            it->second.in_buffer.insert(it->second.in_buffer.end(), buffer, buffer + n);
        } else if (n == 0) {
            CloseClient(fd);
            return false;
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            CloseClient(fd);
            return false;
        }
    }

    auto it = impl_->clients.find(fd);
    if (it == impl_->clients.end()) {
        CloseClient(fd);
        return false;
    }

    // Parse length-prefixed frames and echo payload back.
    while (true) {
        std::vector<char> payload;
        if (!TryPopOneFrame(it->second.in_buffer, payload)) {
            break;
        }

        std::vector<char> response_payload;
        impl_->on_message(fd, payload, response_payload);
        if (!response_payload.empty()) {
            AppendFrame(it->second.out_buffer, response_payload);
        }
    }

    if (!it->second.out_buffer.empty()) {
        ModFd(epoll_fd_, fd, EPOLLIN | EPOLLOUT | EPOLLRDHUP);
    }
    return true;
}

bool EventLoop::HandleWrite(int fd) {
    auto it = impl_->clients.find(fd);
    if (it == impl_->clients.end()) {
        CloseClient(fd);
        return false;
    }

    auto& out = it->second.out_buffer;
    while (!out.empty()) {
        ssize_t n = ::send(fd, out.data(), out.size(), 0);
        if (n > 0) {
            out.erase(out.begin(), out.begin() + n);
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            break;
        } else {
            CloseClient(fd);
            return false;
        }
    }

    if (out.empty()) {
        ModFd(epoll_fd_, fd, EPOLLIN | EPOLLRDHUP);
    }
    return true;
}

void EventLoop::CloseClient(int fd) {
    DelFd(epoll_fd_, fd);
    impl_->clients.erase(fd);
    ::close(fd);
    std::cout << "close connection fd=" << fd << "\n";
}

