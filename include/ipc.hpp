#pragma once
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <zmq.h>

#include <chrono>
#include <csignal>
#include <iostream>
#include <stdexcept>
#include <string>
inline volatile sig_atomic_t stopping = 0;
inline void on_signal(int) {
    stopping = 1;
}
inline void check(int rc, const char *name) {
    if (rc < 0) {
        throw std::runtime_error(std::string(name) + ": " + zmq_strerror(errno));
    }
}
inline long long now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}
struct Context {
    void *value = zmq_ctx_new();
    Context() {
        if (!value) {
            throw std::runtime_error("zmq_ctx_new failed");
        }
    }
    ~Context() {
        if (zmq_ctx_term(value) < 0) {
            std::cerr << "zmq_ctx_term failed\n";
        }
    }
};
struct Socket {
    void *value;
    explicit Socket(Context &c) : value(zmq_socket(c.value, ZMQ_DEALER)) {
        if (!value) {
            throw std::runtime_error("zmq_socket failed");
        }
        int zero = 0;
        if (zmq_setsockopt(value, ZMQ_LINGER, &zero, sizeof zero) < 0) {
            int e = errno;
            if (zmq_close(value) < 0) {
                std::cerr << "zmq_close failed\n";
            }
            errno = e;
            check(-1, "zmq_setsockopt");
        }
    }
    Socket(const Socket &) = delete;
    ~Socket() {
        if (zmq_close(value) < 0) {
            std::cerr << "zmq_close failed\n";
        }
    }
};
inline bool send_text(void *socket, const std::string &s) {
    int rc;
    do {
        rc = zmq_send(socket, s.data(), s.size(), ZMQ_DONTWAIT);
    } while (rc < 0 && errno == EINTR && !stopping);
    if (rc < 0 && errno == EAGAIN) {
        return false;
    }
    check(rc, "zmq_send");
    return true;
}
inline std::string receive(void *socket) {
    char data[256];
    int n = zmq_recv(socket, data, sizeof data, ZMQ_DONTWAIT);
    check(n, "zmq_recv");
    if (n >= static_cast<int>(sizeof data)) {
        throw std::runtime_error("Message too long");
    }
    return std::string(data, n);
}
