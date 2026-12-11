#include "ipc.hpp"
#include <algorithm>
#include <climits>
#include <cstring>
#include <list>
#include <map>
#include <memory>
#include <spawn.h>
#include <sstream>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

extern char **environ;

struct Node {
    Socket socket;
    pid_t pid = -1;
    bool ready = false;
    bool removing = false;
    long long deadline = now_ms() + 2000;
    explicit Node(Context &c) : socket(c) {
    }
    ~Node() {
        if (pid > 0) {
            if (kill(pid, SIGKILL) < 0 && errno != ESRCH) {
                std::cerr << "kill: " << std::strerror(errno) << '\n';
            }
            int status;
            pid_t rc;
            do {
                rc = waitpid(pid, &status, 0);
            } while (rc < 0 && errno == EINTR);
            if (rc < 0 && errno != ECHILD) {
                std::cerr << "waitpid: " << std::strerror(errno) << '\n';
            }
        }
    }
};
struct Request {
    int id;
    std::string command;
    long long deadline;
    bool sent = false;
};
int main(int argc, char **argv) {
    (void)argc;
    try {
        struct sigaction action{};
        action.sa_handler = on_signal;
        if (sigemptyset(&action.sa_mask) < 0 ||
            sigaction(SIGINT, &action, nullptr) < 0 ||
            sigaction(SIGTERM, &action, nullptr) < 0) {
            throw std::runtime_error("sigaction failed");
        }
        char path[PATH_MAX];
        if (!realpath(argv[0], path)) {
            throw std::runtime_error("Cannot resolve executable path");
        }
        std::string worker(path);
        worker = worker.substr(0, worker.find_last_of('/') + 1) + "worker";
        Context context;
        std::list<std::pair<int, std::unique_ptr<Node>>> nodes;
        auto find_node = [&](int id) {
            return std::find_if(nodes.begin(), nodes.end(),
                                [id](const auto &node) { return node.first == id; });
        };
        std::map<unsigned long long, Request> pending;
        unsigned long long sequence = 0;
        bool eof = false;
        std::string buffer;
        std::cerr << "Controller PID=" << getpid() << '\n';
        std::cout.setf(std::ios::unitbuf);
        auto unavailable = [](const Request &r) {
            if (r.command == "ping") {
                std::cout << "Ok: 0\n";
            } else if (r.command == "remove") {
                std::cout << "Error: Node is unavailable\n";
            } else {
                std::cout << "Error:" << r.id << ": Node is unavailable\n";
            }
        };
        auto command = [&](const std::string &line) {
            std::istringstream in(line);
            std::string op, sub, extra;
            int id;
            if (!(in >> op)) {
                return;
            }
            if (op == "exit" && !(in >> extra)) {
                eof = true;
                return;
            }
            if (!(in >> id)) {
                std::cout << "Error: Invalid command\n";
                return;
            }
            if (op == "create") {
                int parent;
                if (in >> std::ws && !in.eof()) {
                    if (!(in >> parent) || (in >> extra)) {
                        std::cout << "Error: Invalid command\n";
                        return;
                    }
                }
                if (find_node(id) != nodes.end()) {
                    std::cout << "Error: Already exists\n";
                    return;
                }
                auto n = std::make_unique<Node>(context);
                check(zmq_bind(n->socket.value, "tcp://127.0.0.1:*"), "zmq_bind");
                char endpoint[128];
                size_t size = sizeof endpoint;
                check(
                    zmq_getsockopt(n->socket.value, ZMQ_LAST_ENDPOINT, endpoint, &size),
                    "zmq_getsockopt");
                std::string number = std::to_string(id);
                char *args[] = {worker.data(), endpoint, number.data(), nullptr};
                int rc = posix_spawn(&n->pid, worker.c_str(), nullptr, nullptr, args,
                                     environ);
                if (rc) {
                    n->pid = -1;
                    std::cout << "Error: posix_spawn: " << std::strerror(rc) << '\n';
                    return;
                }
                nodes.emplace_back(id, std::move(n));
                return;
            }
            if (op == "exec") {
                if (!(in >> sub) ||
                    (sub != "start" && sub != "stop" && sub != "time")) {
                    std::cout << "Error:" << id << ": Invalid command\n";
                    return;
                }
            } else if (op != "ping" && op != "remove") {
                std::cout << "Error: Invalid command\n";
                return;
            }
            if (in >> extra) {
                if (op == "exec") {
                    std::cout << "Error:" << id << ": Invalid command\n";
                } else {
                    std::cout << "Error: Invalid command\n";
                }
                return;
            }
            auto it = find_node(id);
            if (it == nodes.end()) {
                if (op == "exec") {
                    std::cout << "Error:" << id << ": Not found\n";
                } else {
                    std::cout << "Error: Not found\n";
                }
                return;
            }
            Node &n = *it->second;
            if (n.removing) {
                std::cout << "Error: Node is being removed\n";
                return;
            }
            std::string request = op == "exec" ? sub : op;
            Request r{id, request, now_ms() + (n.ready ? 1000 : 3000)};
            pending.emplace(++sequence, r);
            if (op == "remove") {
                n.removing = true;
            }
        };
        while (!stopping) {
            bool starting = false;
            for (auto &[id, n] : nodes) {
                (void)id;
                starting |= !n->ready;
            }
            if (eof && pending.empty() && !starting) {
                break;
            }
            std::vector<zmq_pollitem_t> items{
                {nullptr, STDIN_FILENO, static_cast<short>(eof ? 0 : ZMQ_POLLIN), 0}};
            std::vector<int> ids;
            for (auto &[id, n] : nodes) {
                items.push_back({n->socket.value, 0, ZMQ_POLLIN, 0});
                ids.push_back(id);
            }
            int rc = zmq_poll(items.data(), static_cast<int>(items.size()), 50);
            if (rc < 0 && errno == EINTR) {
                continue;
            }
            check(rc, "zmq_poll");
            for (size_t i = 1; i < items.size(); ++i) {
                if (!(items[i].revents & ZMQ_POLLIN)) {
                    continue;
                }
                int id = ids[i - 1];
                auto &n = *find_node(id)->second;
                std::istringstream reply(receive(n.socket.value));
                unsigned long long key;
                std::string result;
                if (!(reply >> key >> result)) {
                    throw std::runtime_error("Invalid reply");
                }
                if (key == 0 && !n.ready) {
                    n.ready = true;
                    std::cout << "Ok: " << n.pid << '\n';
                    continue;
                }
                auto p = pending.find(key);
                if (p == pending.end() || p->second.id != id) {
                    continue;
                }
                auto r = p->second;
                pending.erase(p);
                if (r.command == "ping") {
                    std::cout << "Ok: 1\n";
                } else if (r.command == "remove") {
                    nodes.erase(find_node(id));
                    std::cout << "Ok\n";
                } else {
                    std::cout << "Ok:" << id;
                    if (r.command == "time") {
                        std::cout << ": " << result;
                    }
                    std::cout << '\n';
                }
            }
            for (auto p = pending.begin(); p != pending.end();) {
                auto target = find_node(p->second.id);
                if (now_ms() < p->second.deadline && !p->second.sent &&
                    target != nodes.end() && target->second->ready) {
                    p->second.sent =
                        send_text(target->second->socket.value,
                                  std::to_string(p->first) + " " + p->second.command);
                }
                if (now_ms() < p->second.deadline) {
                    ++p;
                    continue;
                }
                unavailable(p->second);
                auto n = find_node(p->second.id);
                if (n != nodes.end() && p->second.command == "remove") {
                    n->second->removing = false;
                }
                p = pending.erase(p);
            }
            for (auto it = nodes.begin(); it != nodes.end();) {
                auto &n = *it->second;
                if (!n.ready && now_ms() >= n.deadline) {
                    std::cout << "Error: Worker startup timeout\n";
                    for (auto p = pending.begin(); p != pending.end();) {
                        if (p->second.id == it->first) {
                            unavailable(p->second);
                            p = pending.erase(p);
                        } else {
                            ++p;
                        }
                    }
                    it = nodes.erase(it);
                } else {
                    if (n.pid > 0) {
                        int status;
                        pid_t child = waitpid(n.pid, &status, WNOHANG);
                        if (child == n.pid) {
                            n.pid = -1;
                        } else if (child < 0 && errno != EINTR) {
                            throw std::runtime_error("waitpid failed");
                        }
                    }
                    ++it;
                }
            }
            if (!eof && (items[0].revents & (ZMQ_POLLIN | ZMQ_POLLERR))) {
                char data[4096];
                ssize_t count = read(STDIN_FILENO, data, sizeof data);
                if (count < 0 && errno != EINTR) {
                    throw std::runtime_error("read failed");
                }
                if (count == 0) {
                    eof = true;
                    if (!buffer.empty()) {
                        command(buffer);
                        buffer.clear();
                    }
                } else if (count > 0) {
                    buffer.append(data, static_cast<size_t>(count));
                    size_t end;
                    while (!eof && (end = buffer.find('\n')) != std::string::npos) {
                        std::string line = buffer.substr(0, end);
                        buffer.erase(0, end + 1);
                        command(line);
                    }
                    if (buffer.size() > 65536) {
                        throw std::runtime_error("Input line too long");
                    }
                }
            }
        }
    } catch (const std::exception &e) {
        std::cerr << "Error: " << e.what() << '\n';
        return 1;
    }
}
