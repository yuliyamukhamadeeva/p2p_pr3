#include <atomic>
#include <csignal>
#include <ctime>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>
#include <chrono>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cerrno>
#include <cstring>

static std::atomic<bool> g_running{true};

static std::mutex g_log_mtx;
static std::ofstream g_log;

struct Message {
    std::string ts;
    std::string dir;
    std::string peer;
    std::string text;
};

static std::mutex g_hist_mtx;
static std::vector<Message> g_history;

struct Peer {
    std::string name;
    std::string ip;
    int tcp_port = 0;
    std::time_t last_seen = 0;
};

static std::mutex g_peers_mtx;
static std::vector<Peer> g_peers;

static std::mutex g_tcp_mtx;
static int g_listen_fd = -1;
static int g_tcp_port_actual = 0;

static std::mutex g_udp_mtx;
static int g_udp_fd = -1;

static const char* DISCOVERY_MCAST = "239.255.0.1";

static std::string now_str() {
    std::time_t t = std::time(nullptr);
    std::tm tmv{};
    localtime_r(&t, &tmv);
    std::ostringstream oss;
    oss << std::put_time(&tmv, "%Y-%m-%d %H:%M:%S");
    return oss.str();
}

static void open_log() {
    std::lock_guard<std::mutex> lk(g_log_mtx);
    if (!g_log.is_open()) g_log.open("errors.log", std::ios::app);
}

static void log_error(const std::string& msg) {
    std::lock_guard<std::mutex> lk(g_log_mtx);
    if (!g_log.is_open()) return;
    g_log << "[" << now_str() << "] ERROR: " << msg << "\n";
    g_log.flush();
}

static std::string sys_err(const std::string& where) {
    return where + ": " + std::string(std::strerror(errno));
}

static void add_history(const std::string& dir, const std::string& peer, const std::string& text) {
    std::lock_guard<std::mutex> lk(g_hist_mtx);
    g_history.push_back(Message{now_str(), dir, peer, text});
}

static void print_history() {
    std::lock_guard<std::mutex> lk(g_hist_mtx);
    if (g_history.empty()) {
        std::cout << "(history is empty)\n";
        return;
    }
    for (const auto& m : g_history) {
        std::cout << "[" << m.ts << "] " << m.dir << " peer=" << m.peer << " text: " << m.text << "\n";
    }
}

struct Config {
    std::string tcp_host = "0.0.0.0";
    int tcp_port = 0;
    int udp_port = 50000;
    std::string node_name = "node";

    static std::string trim(const std::string& s) {
        size_t a = s.find_first_not_of(" \t\r\n");
        if (a == std::string::npos) return "";
        size_t b = s.find_last_not_of(" \t\r\n");
        return s.substr(a, b - a + 1);
    }

    bool load_ini(const std::string& path) {
        std::ifstream in(path);
        if (!in) return false;

        std::string line;
        while (std::getline(in, line)) {
            line = trim(line);
            if (line.empty() || line[0] == '#') continue;

            auto pos = line.find('=');
            if (pos == std::string::npos) continue;

            std::string key = trim(line.substr(0, pos));
            std::string val = trim(line.substr(pos + 1));

            if (key == "tcp_host") tcp_host = val;
            else if (key == "tcp_port") tcp_port = std::stoi(val);
            else if (key == "udp_port") udp_port = std::stoi(val);
            else if (key == "node_name") node_name = val;
        }
        return true;
    }
};

static void shutdown_fds() {
    {
        std::lock_guard<std::mutex> lk(g_tcp_mtx);
        if (g_listen_fd != -1) {
            ::shutdown(g_listen_fd, SHUT_RDWR);
            ::close(g_listen_fd);
            g_listen_fd = -1;
        }
    }
    {
        std::lock_guard<std::mutex> lk(g_udp_mtx);
        if (g_udp_fd != -1) {
            ::shutdown(g_udp_fd, SHUT_RDWR);
            ::close(g_udp_fd);
            g_udp_fd = -1;
        }
    }
}

static void on_sigint(int) {
    g_running.store(false);
    shutdown_fds();
}

static std::string trim_line(std::string s) {
    while (!s.empty() && (s.back() == '\n' || s.back() == '\r')) s.pop_back();
    return s;
}

static void peers_cleanup(int ttl_seconds) {
    std::lock_guard<std::mutex> lk(g_peers_mtx);
    std::time_t now = std::time(nullptr);
    std::vector<Peer> kept;
    kept.reserve(g_peers.size());
    for (const auto& p : g_peers) {
        if (now - p.last_seen <= ttl_seconds) kept.push_back(p);
    }
    g_peers.swap(kept);
}

static void peers_upsert(const std::string& name, const std::string& ip, int tcp_port) {
    std::lock_guard<std::mutex> lk(g_peers_mtx);
    std::time_t now = std::time(nullptr);

    for (auto& p : g_peers) {
        if (p.name == name && p.ip == ip && p.tcp_port == tcp_port) {
            p.last_seen = now;
            return;
        }
    }

    Peer p;
    p.name = name;
    p.ip = ip;
    p.tcp_port = tcp_port;
    p.last_seen = now;
    g_peers.push_back(p);
}

static void print_peers() {
    std::lock_guard<std::mutex> lk(g_peers_mtx);
    if (g_peers.empty()) {
        std::cout << "(peers is empty)\n";
        return;
    }
    std::time_t now = std::time(nullptr);
    for (size_t i = 0; i < g_peers.size(); ++i) {
        const auto& p = g_peers[i];
        long age = (long)(now - p.last_seen);
        std::cout << i << ") " << p.name << " " << p.ip << ":" << p.tcp_port << " last_seen=" << age << "s\n";
    }
}

static bool start_tcp_server(const Config& cfg) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        log_error(sys_err("socket"));
        return false;
    }

    int yes = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(cfg.tcp_port));

    if (cfg.tcp_host == "0.0.0.0") {
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
    } else {
        if (::inet_pton(AF_INET, cfg.tcp_host.c_str(), &addr.sin_addr) != 1) {
            log_error("inet_pton failed for tcp_host=" + cfg.tcp_host);
            ::close(fd);
            return false;
        }
    }

    if (::bind(fd, (sockaddr*)&addr, sizeof(addr)) < 0) {
        log_error(sys_err("bind"));
        ::close(fd);
        return false;
    }

    if (::listen(fd, 16) < 0) {
        log_error(sys_err("listen"));
        ::close(fd);
        return false;
    }

    sockaddr_in bound{};
    socklen_t blen = sizeof(bound);
    if (::getsockname(fd, (sockaddr*)&bound, &blen) == 0) {
        g_tcp_port_actual = ntohs(bound.sin_port);
    } else {
        log_error(sys_err("getsockname"));
        g_tcp_port_actual = cfg.tcp_port;
    }

    {
        std::lock_guard<std::mutex> lk(g_tcp_mtx);
        g_listen_fd = fd;
    }

    return true;
}

static void handle_client(int client_fd) {
    char buf[4096];
    std::string data;

    while (true) {
        ssize_t n = ::recv(client_fd, buf, sizeof(buf), 0);
        if (n > 0) {
            data.append(buf, buf + n);
            if (data.find('\n') != std::string::npos) break;
            if (data.size() > 8000) break;
        } else if (n == 0) {
            break;
        } else {
            log_error(sys_err("recv"));
            break;
        }
    }

    ::close(client_fd);

    data = trim_line(data);
    if (data.empty()) return;

    std::string from = "unknown";
    std::string text = data;

    const std::string pref = "MSG|";
    if (data.rfind(pref, 0) == 0) {
        size_t p1 = data.find('|');
        size_t p2 = data.find('|', p1 + 1);
        if (p2 != std::string::npos) {
            from = data.substr(p1 + 1, p2 - (p1 + 1));
            text = data.substr(p2 + 1);
        }
    }

    add_history("IN", from, text);
    std::cout << "\n[" << now_str() << "] IN  from=" << from << ": " << text << "\n> " << std::flush;
}

static void tcp_accept_loop() {
    while (g_running.load()) {
        int fd;
        {
            std::lock_guard<std::mutex> lk(g_tcp_mtx);
            fd = g_listen_fd;
        }
        if (fd == -1) break;

        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(fd, &rfds);

        timeval tv{};
        tv.tv_sec = 1;
        tv.tv_usec = 0;

        int r = ::select(fd + 1, &rfds, nullptr, nullptr, &tv);
        if (r > 0 && FD_ISSET(fd, &rfds)) {
            sockaddr_in client{};
            socklen_t clen = sizeof(client);
            int cfd = ::accept(fd, (sockaddr*)&client, &clen);
            if (cfd < 0) {
                if (!g_running.load()) break;
                log_error(sys_err("accept"));
                continue;
            }
            std::thread(handle_client, cfd).detach();
        } else if (r == 0) {
            continue;
        } else {
            if (!g_running.load()) break;
            log_error(sys_err("select"));
        }
    }
}

static void add_membership_try(int fd, const char* iface_ip) {
    ip_mreq mreq{};
    mreq.imr_multiaddr.s_addr = ::inet_addr(DISCOVERY_MCAST);
    mreq.imr_interface.s_addr = ::inet_addr(iface_ip);
    ::setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq));
}

static bool start_udp_socket_multicast(int udp_port) {
    int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        log_error(sys_err("udp socket"));
        return false;
    }

    int yes = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
#ifdef SO_REUSEPORT
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof(yes));
#endif

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)udp_port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (::bind(fd, (sockaddr*)&addr, sizeof(addr)) < 0) {
        log_error(sys_err("udp bind"));
        ::close(fd);
        return false;
    }

    add_membership_try(fd, "0.0.0.0");
    add_membership_try(fd, "127.0.0.1");

    {
        std::lock_guard<std::mutex> lk(g_udp_mtx);
        g_udp_fd = fd;
    }
    return true;
}

static void udp_listen_loop(const Config cfg) {
    while (g_running.load()) {
        int fd;
        {
            std::lock_guard<std::mutex> lk(g_udp_mtx);
            fd = g_udp_fd;
        }
        if (fd == -1) break;

        fd_set rfds;
        FD_ZERO(&rfds);
        FD_SET(fd, &rfds);

        timeval tv{};
        tv.tv_sec = 1;
        tv.tv_usec = 0;

        int r = ::select(fd + 1, &rfds, nullptr, nullptr, &tv);
        if (r > 0 && FD_ISSET(fd, &rfds)) {
            sockaddr_in src{};
            socklen_t slen = sizeof(src);
            char buf[2048];
            ssize_t n = ::recvfrom(fd, buf, sizeof(buf) - 1, 0, (sockaddr*)&src, &slen);
            if (n <= 0) continue;
            buf[n] = 0;

            char ipbuf[INET_ADDRSTRLEN]{};
            ::inet_ntop(AF_INET, &src.sin_addr, ipbuf, sizeof(ipbuf));
            std::string ip = ipbuf;

            std::string s = trim_line(std::string(buf));
            const std::string pref = "HELLO|";
            if (s.rfind(pref, 0) != 0) continue;

            size_t p1 = s.find('|');
            size_t p2 = s.find('|', p1 + 1);
            if (p2 == std::string::npos) continue;

            std::string name = s.substr(p1 + 1, p2 - (p1 + 1));
            std::string port_str = s.substr(p2 + 1);

            int port = 0;
            try { port = std::stoi(port_str); } catch (...) { continue; }

            if (name == cfg.node_name && port == g_tcp_port_actual) continue;
            if (port <= 0 || port > 65535) continue;

            peers_upsert(name, ip, port);
        } else if (r == 0) {
            peers_cleanup(6);
            continue;
        } else {
            if (!g_running.load()) break;
            log_error(sys_err("udp select"));
        }
    }
}

static void udp_announce_loop(const Config cfg) {
    int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        log_error(sys_err("udp announce socket"));
        return;
    }

    int loop = 1;
    ::setsockopt(fd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop));

    unsigned char ttl = 1;
    ::setsockopt(fd, IPPROTO_IP, IP_MULTICAST_TTL, &ttl, sizeof(ttl));

    in_addr iface{};
    iface.s_addr = ::inet_addr("127.0.0.1");
    ::setsockopt(fd, IPPROTO_IP, IP_MULTICAST_IF, &iface, sizeof(iface));

    sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port = htons((uint16_t)cfg.udp_port);
    ::inet_pton(AF_INET, DISCOVERY_MCAST, &dst.sin_addr);

    while (g_running.load()) {
        std::string msg = "HELLO|" + cfg.node_name + "|" + std::to_string(g_tcp_port_actual) + "\n";
        ::sendto(fd, msg.data(), msg.size(), 0, (sockaddr*)&dst, sizeof(dst));
        std::this_thread::sleep_for(std::chrono::milliseconds(700));
    }

    ::close(fd);
}

static bool send_to_peer(const std::string& my_name, const Peer& p, const std::string& text) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        log_error(sys_err("send socket"));
        return false;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)p.tcp_port);
    if (::inet_pton(AF_INET, p.ip.c_str(), &addr.sin_addr) != 1) {
        log_error("inet_pton failed for ip=" + p.ip);
        ::close(fd);
        return false;
    }

    if (::connect(fd, (sockaddr*)&addr, sizeof(addr)) < 0) {
        log_error(sys_err("connect"));
        ::close(fd);
        return false;
    }

    std::string msg = "MSG|" + my_name + "|" + text + "\n";
    ssize_t n = ::send(fd, msg.data(), msg.size(), 0);
    if (n < 0) {
        log_error(sys_err("send"));
        ::close(fd);
        return false;
    }

    ::shutdown(fd, SHUT_RDWR);
    ::close(fd);
    return true;
}

static void print_help() {
    std::cout << "Commands:\n";
    std::cout << "  help\n";
    std::cout << "  status\n";
    std::cout << "  peers\n";
    std::cout << "  send <index> <text>\n";
    std::cout << "  history\n";
    std::cout << "  exit\n";
}

int main(int argc, char** argv) {
    std::signal(SIGINT, on_sigint);
    open_log();

    std::string cfg_path = "config_node1.ini";
    if (argc >= 2) cfg_path = argv[1];

    Config cfg;
    bool ok = cfg.load_ini(cfg_path);

    std::cout << "PR3 P2P messenger (step 5: TCP messaging)\n";
    std::cout << "Started at: " << now_str() << "\n";
    std::cout << "Config file: " << cfg_path << "\n";
    std::cout << "Config loaded: " << (ok ? "YES" : "NO") << "\n\n";

    std::cout << "node_name = " << cfg.node_name << "\n";
    std::cout << "tcp_host  = " << cfg.tcp_host << "\n";
    std::cout << "tcp_port  = " << cfg.tcp_port << " (0 means auto)\n";
    std::cout << "udp_port  = " << cfg.udp_port << "\n\n";

    bool tcp_ok = start_tcp_server(cfg);
    if (tcp_ok) {
        std::cout << "TCP server listening on " << cfg.tcp_host << ":" << g_tcp_port_actual << "\n";
    } else {
        std::cout << "TCP server failed. Check errors.log\n";
    }

    bool udp_ok = start_udp_socket_multicast(cfg.udp_port);
    if (udp_ok) {
        std::cout << "UDP discovery listening on port " << cfg.udp_port << "\n";
    } else {
        std::cout << "UDP discovery failed. Check errors.log\n";
    }

    std::thread tcp_thread;
    if (tcp_ok) tcp_thread = std::thread(tcp_accept_loop);

    std::thread udp_listen_thread;
    std::thread udp_announce_thread;
    if (udp_ok && tcp_ok) {
        udp_listen_thread = std::thread(udp_listen_loop, cfg);
        udp_announce_thread = std::thread(udp_announce_loop, cfg);
    }

    print_help();

    std::string line;
    while (g_running.load()) {
        std::cout << "> " << std::flush;
        if (!std::getline(std::cin, line)) break;

        if (line == "help") {
            print_help();
        } else if (line == "status") {
            std::cout << "TCP actual port: " << g_tcp_port_actual << "\n";
        } else if (line == "peers") {
            print_peers();
        } else if (line.rfind("send ", 0) == 0) {
            std::istringstream iss(line);
            std::string cmd;
            int idx = -1;
            iss >> cmd >> idx;

            std::string text;
            std::getline(iss, text);
            if (!text.empty() && text[0] == ' ') text.erase(0, 1);

            if (idx < 0 || text.empty()) {
                std::cout << "Usage: send <index> <text>\n";
                continue;
            }

            Peer p;
            bool found = false;
            {
                std::lock_guard<std::mutex> lk(g_peers_mtx);
                if ((size_t)idx < g_peers.size()) {
                    p = g_peers[(size_t)idx];
                    found = true;
                }
            }

            if (!found) {
                std::cout << "No peer with this index\n";
                continue;
            }

            bool sent = send_to_peer(cfg.node_name, p, text);
            if (sent) {
                add_history("OUT", p.name, text);
                std::cout << "[" << now_str() << "] OUT to=" << p.name << ": " << text << "\n";
            } else {
                std::cout << "Send failed. Check errors.log\n";
            }
        } else if (line == "history") {
            print_history();
        } else if (line == "exit") {
            g_running.store(false);
            shutdown_fds();
        } else if (!line.empty()) {
            std::cout << "Unknown command. Type 'help'\n";
        }
    }

    g_running.store(false);
    shutdown_fds();

    if (udp_announce_thread.joinable()) udp_announce_thread.join();
    if (udp_listen_thread.joinable()) udp_listen_thread.join();
    if (tcp_thread.joinable()) tcp_thread.join();

    std::cout << "Bye.\n";
    return 0;
}
