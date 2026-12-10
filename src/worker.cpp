#include "ipc.hpp"
#include <sstream>
#include <unistd.h>

int main(int argc, char **argv) {
    try {
        if (argc != 3) {
            throw std::runtime_error("Usage: worker endpoint id");
        }
        Context context;
        Socket socket(context);
        check(zmq_connect(socket.value, argv[1]), "zmq_connect");
        if (!send_text(socket.value, "0 ready")) {
            throw std::runtime_error("Ready queue full");
        }
        std::cerr << "Worker id=" << argv[2] << " PID=" << getpid() << '\n';
        long long elapsed = 0, started = 0;
        bool running = false;
        for (;;) {
            zmq_pollitem_t item{socket.value, 0, ZMQ_POLLIN, 0};
            int rc = zmq_poll(&item, 1, -1);
            if (rc < 0 && errno == EINTR) {
                continue;
            }
            check(rc, "zmq_poll");
            std::istringstream input(receive(socket.value));
            unsigned long long sequence;
            std::string command;
            if (!(input >> sequence >> command)) {
                throw std::runtime_error("Invalid protocol");
            }
            std::string result = "ok";
            if (command == "start") {
                if (!running) {
                    started = now_ms();
                    running = true;
                }
            } else if (command == "stop") {
                if (running) {
                    elapsed += now_ms() - started;
                    running = false;
                }
            } else if (command == "time") {
                result = std::to_string(elapsed + (running ? now_ms() - started : 0));
            } else if (command != "ping" && command != "remove") {
                result = "invalid";
            }
            if (!send_text(socket.value, std::to_string(sequence) + " " + result)) {
                throw std::runtime_error("Reply queue full");
            }
        }
    } catch (const std::exception &e) {
        std::cerr << "Worker: " << e.what() << '\n';
        return 1;
    }
}
