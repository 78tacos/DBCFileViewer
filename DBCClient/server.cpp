// SPDX-License-Identifier: MIT
// Copyright (c) 2025 Joseph Ogle, Kunal Singh, and Deven Nasso

/**
 * @file server.cpp - for Linux
 * @brief Multi-threaded TCP server for scheduling CAN bus transmissions and handling client commands.
 *
 * This server reads configuration from a file (PORT, LOG_LEVEL, WORKER_THREADS), opens a TCP listener,
 * and accepts client connections. Each connection is handled in a dedicated client-handler thread.
 * Scheduling uses an in-process deadline-aware ThreadPool with priority ordering. Tasks fork/exec the
 * system `cansend` utility to perform CAN transmissions.
 *
 * Configuration file (key=value):
 *  - PORT=<port_number>
 *  - LOG_LEVEL=<DEBUG|INFO|WARNING|ERROR|NOLOG>
 *  - WORKER_THREADS=<n>   # optional, clamped to at least 1
 *
 * Client commands (text protocol; server matches prefixes):
 *  - CANSEND#<id>#<payload>#<interval_ms>#<interface>[#priority]
 *      Schedule a recurring CAN transmit. Examples:
 *        CANSEND#123#DEADBEEF#1000#vcan0
 *        CANSEND#0x123#deadbeef#250ms#vcan0#7
 *      Notes: ID may be hex with 0x prefix; time may include "ms" suffix; priority optional (0-9), default 5.
 *
 *  - SEND_TASK#<id>#<payload>#<delay_ms>#<interface>[#priority]
 *      Schedule a single-shot send after delay_ms milliseconds. Same parsing rules as CANSEND.
 *
 *  - LIST_TASKS
 *      Returns per-client task list with status (running, paused, stopped, completed, error) and short error text if available.
 *
 *  - PAUSE <task_id>
 *  - RESUME <task_id>
 *      Pause or resume a specific task for this client connection.
 *
 *  - KILL_TASK <task_id>
 *  - KILL_ALL_TASKS
 *      Remove/stop one or all scheduled tasks for this client.
 *
 *  - LIST_CAN_INTERFACES
 *      Refresh and list discovered CAN/vCAN interfaces on the host.
 *
 *  - LIST_THREADS
 *      Returns the server-side ThreadRegistry contents (worker & client handler threads).
 *
 *  - SET_LOG_LEVEL <DEBUG|INFO|WARNING|ERROR|NOLOG>
 *      Change server log verbosity at runtime.
 *
 *  - KILL_ALL
 *      Best-effort: terminates processes spawned by this client (SIGTERM). Returns a confirmation string.
 *
 *  - KILL_THREAD <thread_id>
 *      Remove a thread entry from the ThreadRegistry (best-effort, informational).
 *
 *  - SHUTDOWN
 *      Client-requested graceful shutdown of the connection (does not stop the server process).
 *
 * Protocol notes:
 *  - Server replies to each command with a short text response (OK / ERROR / Unknown command).
 *  - Task IDs are generated as "task_<n>" per client session and returned on scheduling.
 *  - The ThreadPool uses std::chrono::steady_clock for deadlines; higher numeric priority runs earlier when deadlines tie.
 *
 * Dependencies: POSIX sockets, fork/wait, C++20, and `cansend` (from can-utils) available in PATH.
 */
/* priority of todos: 1 high, 2 medium, 3 low

TODOS:
1 add license stuff
1 Frontend can decide to keep one-shot messages to resend manually (can change things to accommodate this better), or remove(kill) them
1 FE also might need to kill tasks (completed/recurring) when they are changed/updated
1 Old one-shot tasks might build up in memory, but it might not matter

2 maybe add (automatic and manual) check for all busses available to system and send message to client
2 add button for the above manual bus check in GUI
2 handle cansend errors even more/better
2 if checking for dead task (LIST_TASKS/UPDATE), return something useful
2 if trying to pause/resume/kill a non-existent task, return something useful

3 deadline doesn't seem to work with enough precision. effectively just sleep
3 make a sequence of one-shots for a simulation of a scenario (Frontend feature idea, maybe already implemented)
3 add feature to restart server from client
3 add client window for server log viewing
3 update frontend info "message" <- forgot what I meant here

POLISH:
make scheduling timer more accurate
maybe add candump-like features to ui
add resource monitoring to send to client ui

*/


#include <stdio.h>
#include <stdlib.h>
#include <iostream>
#include <string>
#include <cstring>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netdb.h>
#include <arpa/inet.h>
#include <sys/wait.h>
#include <signal.h>
#include <cerrno>
#include <system_error>
#include <fstream>
#include <algorithm>
#include <array>
#include <optional>
#include <filesystem>
#include <format>
#include <thread>
#include <chrono>
#include <mutex>
#include <vector>
#include <queue>
#include <functional>
#include <condition_variable>
#include <atomic>
#include <sstream>
#include <unordered_map>

#define BACKLOG 10
#define MAXDATASIZE 10000

// config file variables. parsed in main
int port = 0;
std::string log_level_str = "ERROR"; // ERROR by default but overwritten by config file
int log_level = 30; //INFO == 10, WARNING == 20, ERROR == 30, DEBUG == 5, NOLOG == 100
const int INFO = 10;
const int WARNING = 20;
const int ERROR = 30;
const int DEBUG = 5;
const int NOLOG = 100;

// Helper function to trim whitespace and invisible characters from string
std::string trim(const std::string& str) {
    size_t first = str.find_first_not_of(" \t\r\n\f\v");
    if (first == std::string::npos) return "";
    size_t last = str.find_last_not_of(" \t\r\n\f\v");
    return str.substr(first, last - first + 1);
}

struct ThreadInfo {
    std::thread::id id;
    std::string name;
    std::string status;
    std::chrono::steady_clock::time_point start_time;  // Changed to steady_clock
};

/**
 * @brief A thread-safe registry for managing active threads.
 *
 * The ThreadRegistry class provides a mechanism to track and manage information
 * about active threads in a multi-threaded application. It stores details such as
 * thread ID, name, status, and start time for each registered thread. All operations
 * are protected by a mutex to ensure thread safety.
 *
 * Key features:
 * - Add a new thread to the registry with its ID and name.
 * - Remove a thread from the registry by its ID.
 * - Print the list of active threads to standard output.
 * - Generate a string representation of the active threads.
 *
 * @note This class uses std::vector to store ThreadInfo objects and std::mutex for synchronization.
 *       It relies on std::chrono for timing and std::thread for thread IDs.
 */
class ThreadRegistry {
private:
    std::vector<ThreadInfo> threads;
    std::mutex mtx;

public:
    void add(const std::thread::id& id, const std::string& name) {
        std::lock_guard<std::mutex> lock(mtx);
        ThreadInfo info;
        info.id = id;
        info.name = name;
        info.status = "running";
        info.start_time = std::chrono::steady_clock::now();  // Changed to steady_clock
        threads.push_back(info);
    }

    void remove(const std::thread::id& id) {
        std::lock_guard<std::mutex> lock(mtx);
        threads.erase(
            std::remove_if(threads.begin(), threads.end(),
                           [&id](const ThreadInfo& t) { return t.id == id; }),
            threads.end()
        );
    }

    void print() {
        std::lock_guard<std::mutex> lock(mtx);
        std::cout << "Active threads:\n";
        for (const auto& t : threads)
            std::cout << "  " << t.id << " (" << t.name << ")\n";
    }

    std::string toString() {
        std::lock_guard<std::mutex> lock(mtx);
        std::ostringstream oss;
        oss << "Active threads:\n";
        for (const auto& t : threads)
            oss << "  " << t.id << " (" << t.name << ")\n";
        return oss.str();
    }
};

// Global registry
ThreadRegistry registry;

// Global map to track PIDs to task IDs for error handling
std::unordered_map<pid_t, std::string> globalPidToTaskId;
std::mutex globalPidMutex;  // Protect the global map

// Add a new global map for task error messages
std::unordered_map<std::string, std::string> globalTaskErrors;
std::mutex globalErrorMutex;

// Signal handler for SIGCHLD - now only for logging, reaping handled in tasks
void sigchld_handler(int s) {
    (void)s;
    /* // Removed waitpid loop to avoid conflicts
    int saved_errno = errno;
    int status;
    pid_t pid;
    while ((pid = waitpid(-1, &status, WNOHANG)) > 0) {
        if (WIFEXITED(status)) {
            int exit_code = WEXITSTATUS(status);
            if (exit_code != 0) {
                logEvent(ERROR, "Child process " + std::to_string(pid) + " exited with error code " + std::to_string(exit_code));
            } else {
                logEvent(DEBUG, "Child process " + std::to_string(pid) + " exited successfully");
            }
        } else if (WIFSIGNALED(status)) {
            int signal_num = WTERMSIG(status);
            logEvent(ERROR, "Child process " + std::to_string(pid) + " terminated by signal " + std::to_string(signal_num));
        }
        // Optionally, remove PID from clientPids if tracked globally (but it's per-client)
    }
    errno = saved_errno;
    */
}

// Get sockaddr, IPv4 or IPv6
void* get_in_addr(struct sockaddr* sa) {
    if (sa->sa_family == AF_INET) {
        return &(((struct sockaddr_in*)sa)->sin_addr);
    }
    return &(((struct sockaddr_in6*)sa)->sin6_addr);
}

// Log events with timestamp
void logEvent(int level, const std::string& message) { //logging with hierarchy
    if (level < log_level) {
        return; // Skip logging if message severity is below configured log_level
    }
    std::ofstream log("server.log", std::ios::app);
    auto now = std::chrono::system_clock::now(); 
    auto in_time_t = std::chrono::system_clock::to_time_t(now);
    log << "[" << std::put_time(std::localtime(&in_time_t), "%Y-%m-%d %H:%M:%S") << "] [" << level << "] " << message << std::endl;
}

/**
 * @class ThreadPool
 * @brief A thread pool implementation that manages a fixed number of worker threads to execute tasks asynchronously.
 *
 * The ThreadPool uses a priority queue to schedule tasks based on deadlines and a priority number for FIFO ordering.
 * Tasks can be enqueued with or without priorities. Deadlines are like timers. If a task has a deadline, it will be executed as soon as possible after the deadline,
 * or can be discarded if the deadline is missed and drop_if_missed is true. Priorities determine execution order when deadlines are equal
 * (higher priority runs first). For tasks with the same deadline and priority, FIFO order is preserved.
 * 
 * The thread pool automatically registers worker threads with a Thread registry for identification.
 * 
 * @note The number of threads defaults to std::thread::hardware_concurrency(), but is clamped to at least 1.
 * @note Tasks are executed in worker threads, and exceptions in task functions are caught and ignored.
 * @note The destructor ensures all threads are joined after signaling them to stop.
 */
class ThreadPool {
public:
    explicit ThreadPool(size_t n = std::thread::hardware_concurrency()) : stop(false), seq(0) {
        if (n == 0) n = 1;
        for (size_t i = 0; i < n; ++i) {
            threads.emplace_back([this] {
                registry.add(std::this_thread::get_id(), "thread pool worker");
                for (;;) {
                    Task task;
                    {
                        std::unique_lock<std::mutex> lock(this->mtx);
                        while (!stop) {
                            if (!pq.empty()) {
                                auto next_deadline = pq.top().deadline;
                                auto now = std::chrono::steady_clock::now();  // Changed to steady_clock
                                if (next_deadline <= now) {
                                    // Execute task immediately
                                    task = std::move(pq.top());
                                    pq.pop();
                                    lock.unlock();
                                    try { task.func(); } catch (...) { /* handle */ }
                                    lock.lock();
                                } else {
                                    // Wait until deadline or new task
                                    cv.wait_until(lock, next_deadline);
                                }
                            } else {
                                cv.wait(lock);
                            }
                        }
                    }
                }
            });
        }
    }

    // Enqueue a normal (no-deadline) task with optional priority (higher = run earlier when deadlines tie)
    template <class F>
    void enqueue(int priority, F&& f) {
        enqueue_impl(std::chrono::steady_clock::time_point::max(), priority, false, std::forward<F>(f));
    }

    // Enqueue with an absolute deadline (steady_clock::time_point)
    template <class F>
    void enqueue_deadline(std::chrono::steady_clock::time_point deadline,  // Changed to steady_clock
                          int priority,
                          bool drop_if_missed,
                          F&& f) {
        enqueue_impl(deadline, priority, drop_if_missed, std::forward<F>(f));
    }

    ~ThreadPool() {
        {
            std::lock_guard<std::mutex> lock(mtx);
            stop = true;
        }
        cv.notify_all();
        for (auto &t : threads) if (t.joinable()) t.join();
    }

private:
    struct Task {
        std::chrono::steady_clock::time_point deadline; 
        int priority;
        std::size_t seq;
        std::function<void()> func;
        bool drop_if_missed;
    };

    struct Cmp {
        bool operator()(Task const& a, Task const& b) const {
            // earlier deadline should come first
            if (a.deadline != b.deadline) return a.deadline > b.deadline;
            // higher priority should come first
            if (a.priority != b.priority) return a.priority < b.priority;
            // preserve FIFO for equal deadline+priority
            return a.seq > b.seq;
        }
    };

    template <class F>
    void enqueue_impl(std::chrono::steady_clock::time_point deadline, 
                      int priority,
                      bool drop_if_missed,
                      F&& f) {
        std::function<void()> fn(std::forward<F>(f));
        {
            std::lock_guard<std::mutex> lock(mtx);
            pq.push(Task{deadline, priority, seq++, std::move(fn), drop_if_missed});
        }
        cv.notify_one();
    }

    std::vector<std::thread> threads;
    std::priority_queue<Task, std::vector<Task>, Cmp> pq;
    std::mutex mtx;
    std::condition_variable cv;
    bool stop;
    std::atomic<std::size_t> seq;
};

std::vector<std::string> availableCanInterfaces;
std::mutex canInterfacesMutex;

// helper function to discover CAN interfaces
std::vector<std::string> discoverCanInterfaces() {
    std::vector<std::string> interfaces;
    std::string netPath = "/sys/class/net";
    
    try {
        for (const auto& entry : std::filesystem::directory_iterator(netPath)) {
            if (entry.is_directory()) {
                std::string ifaceName = entry.path().filename().string();
                
                // Method 1: Check for can_bittiming (physical CAN)
                std::string canBittimingPath = entry.path().string() + "/can_bittiming";
                
                // Method 2: Check for type file containing "can" (works for vcan)
                std::string typePath = entry.path().string() + "/type";
                
                // Method 3: Check if interface name starts with "can" or "vcan"
                bool nameMatch = ifaceName.starts_with("can") || ifaceName.starts_with("vcan");
                
                // Method 4: Check /sys/class/net/<iface>/device/net/<iface>
                std::string devicePath = entry.path().string() + "/device";
                
                bool isCanInterface = false;
                std::string detectionMethod;
                
                if (std::filesystem::exists(canBittimingPath)) {
                    isCanInterface = true;
                    detectionMethod = "can_bittiming";
                } else if (std::filesystem::exists(typePath)) {
                    // Read type file
                    std::ifstream typeFile(typePath);
                    int type;
                    if (typeFile >> type) {
                        // ARPHRD_CAN = 280 (0x118)
                        if (type == 280) {
                            isCanInterface = true;
                            detectionMethod = "type=280";
                        }
                    }
                } else if (nameMatch) {
                    // Valid sysfs entry starting with can/vcan without spawning a shell.
                    bool safeName = !ifaceName.empty() && ifaceName.size() <= 15 &&
                        std::all_of(ifaceName.begin(), ifaceName.end(), [](unsigned char ch) {
                            return std::isalnum(ch) || ch == '_' || ch == '-';
                        });
                    if (safeName) {
                        isCanInterface = true;
                        detectionMethod = "name_match";
                    }
                }
                
                if (isCanInterface) {
                    interfaces.push_back(ifaceName);
                    std::string type = ifaceName.starts_with("vcan") ? "virtual" : "physical";
                    logEvent(DEBUG, "Discovered " + type + " CAN interface: " + ifaceName + " (method: " + detectionMethod + ")");
                }
            }
        }
    } catch (const std::exception& e) {
        logEvent(ERROR, "Error discovering CAN interfaces: " + std::string(e.what()));
    }
    
    // Additional fallback: Parse output of 'ip link show type can'
    if (interfaces.empty()) {
        logEvent(DEBUG, "Attempting CAN discovery via 'ip link' command");
        FILE* pipe = popen("ip -o link show 2>/dev/null | grep -E 'can|vcan' | awk '{print $2}' | sed 's/:$//'", "r");
        if (pipe) {
            char buffer[256];
            while (fgets(buffer, sizeof(buffer), pipe) != nullptr) {
                std::string iface = trim(std::string(buffer));
                if (!iface.empty() && std::find(interfaces.begin(), interfaces.end(), iface) == interfaces.end()) {
                    interfaces.push_back(iface);
                    logEvent(DEBUG, "Discovered CAN interface via ip command: " + iface);
                }
            }
            pclose(pipe);
        }
    }
    
    // Sort interfaces for consistent ordering (can0, can1, vcan0, vcan1, etc.)
    std::sort(interfaces.begin(), interfaces.end());
    
    return interfaces;
}

bool isValidCanId(const std::string& id) {
    if (id.empty() || id.size() > 8) {
        return false;
    }
    if (!std::all_of(id.begin(), id.end(), [](unsigned char ch) { return std::isxdigit(ch) != 0; })) {
        return false;
    }
    try {
        unsigned long val = std::stoul(id, nullptr, 16);
        return val <= 0x1FFFFFFFUL;
    } catch (...) {
        return false;
    }
}

bool isValidCanPayload(const std::string& payload) {
    if (payload.empty()) {
        return true;
    }
    if (payload[0] == 'R' || payload[0] == 'r') {
        if (payload.size() == 1) {
            return true;
        }
        return payload.size() == 2 && payload[1] >= '0' && payload[1] <= '8';
    }
    if (payload.size() > 16 || (payload.size() % 2) != 0) {
        return false;
    }
    return std::all_of(payload.begin(), payload.end(), [](unsigned char ch) { return std::isxdigit(ch) != 0; });
}

// Add helper function to validate CAN interface
bool isValidCanInterface(const std::string& interface) {
    if (interface.empty() || interface.size() > 15 ||
        !std::all_of(interface.begin(), interface.end(), [](unsigned char ch) {
            return std::isalnum(ch) || ch == '_' || ch == '-';
        })) {
        return false;
    }
    std::lock_guard<std::mutex> lock(canInterfacesMutex);
    return std::find(availableCanInterfaces.begin(), 
                     availableCanInterfaces.end(), 
                     interface) != availableCanInterfaces.end();
}

int main(int argc, char* argv[]) {
    int sockfd, new_fd;
    struct addrinfo hints, *servinfo, *p;
    struct sockaddr_storage their_addr;
    socklen_t sin_size;
    struct sigaction sa;
    int yes = 1;
    char s[INET6_ADDRSTRLEN];
    int rv;

    int configuredWorkerCount = 1;

    std::memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;

    if (argc != 2) {
        std::cerr << std::format("Error: incorrect number of arguments. Usage: {} <config_file>\n", *argv);
        logEvent(DEBUG, "server <config_file> has incorrect number of arguments");
        return 1;
    }

    std::string configFileName = argv[1];
    std::optional<std::string> port;

    std::filesystem::path configFilePath(configFileName);
    if (!std::filesystem::is_regular_file(configFilePath)) {
        std::cerr << std::format("Error opening configuration file: {}\n", configFileName);
        logEvent(ERROR, "Error opening configuration file: " + configFileName);
        return 1;
    }

    std::ifstream configFile(configFileName);
    std::string line;
    while (std::getline(configFile, line)) {
        std::string_view lineView(line);
        if (lineView.substr(0, 5) == "PORT=") {
            std::string portStr = trim(std::string(lineView.substr(5)));
            port = portStr;
            logEvent(DEBUG, "Port set to " + *port);
        } else if (lineView.substr(0, 10) == "LOG_LEVEL=") {
            std::string logLevelStr = trim(std::string(lineView.substr(10)));
            log_level_str = logLevelStr;
            if (logLevelStr == "DEBUG") {
                log_level = DEBUG;
            } else if (logLevelStr == "INFO") {
                log_level = INFO;
            } else if (logLevelStr == "WARNING") {
                log_level = WARNING;
            } else if (logLevelStr == "ERROR") {
                log_level = ERROR;
            } else if (logLevelStr == "NOLOG") {
                log_level = NOLOG;
            } else {
                logEvent(WARNING, "Unknown log level '" + logLevelStr + "', using ERROR");
                log_level = ERROR;
                log_level_str = "ERROR";
            }
            logEvent(DEBUG, "Log level set to " + log_level_str);
        }
        else if (lineView.substr(0, 15) == "WORKER_THREADS=") {
            std::string workerThreadsStr = trim(std::string(lineView.substr(15)));
            try {
                int wt = std::stoi(workerThreadsStr);
                if (wt >= 1) {
                    configuredWorkerCount = wt;
                    logEvent(DEBUG, "Worker threads set to " + std::to_string(configuredWorkerCount));
                } else {
                    logEvent(WARNING, "Invalid WORKER_THREADS value '" + workerThreadsStr + "', must be positive integer. Using default.");
                }
            } catch (const std::exception& e) {
                logEvent(WARNING, "Error parsing WORKER_THREADS value '" + workerThreadsStr + "': " + e.what() + ". Using default.");
            }
        }
    }
    configFile.close();

    if (!port.has_value()) {
        std::cerr << "Port number not found in configuration file!\n";
        logEvent(ERROR, "Port number not found in configuration file!");
        return 1;
    }

    // Convert port string to int
    try {
        ::port = std::stoi(*port);
    } catch (const std::exception& e) {
        std::cerr << "Invalid port number in configuration file!\n";
        logEvent(ERROR, "Invalid port number in configuration file!");
        return 1;
    }

    if ((rv = getaddrinfo(nullptr, std::to_string(::port).c_str(), &hints, &servinfo))!= 0) {
        std::cerr << std::format("getaddrinfo: {}\n", gai_strerror(rv));
        logEvent(ERROR, std::string("getaddrinfo: ") + gai_strerror(rv));
        return 1;
    }

    // Loop through all the results and bind to the first we can
    for (p = servinfo; p!= NULL; p = p->ai_next) {
        if ((sockfd = socket(p->ai_family, p->ai_socktype, p->ai_protocol)) == -1) {
            std::perror("server: socket");
            logEvent(ERROR, "server: socket");
            continue;
        }

        if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(int)) == -1) {
            logEvent(ERROR, "setsockopt");
            throw std::system_error(errno, std::generic_category(), "setsockopt");
        }

        if (bind(sockfd, p->ai_addr, p->ai_addrlen) == -1) {
            close(sockfd);
            std::perror("server: bind");
            logEvent(ERROR, "server: bind");
            continue;
        }

        break;
    }

    freeaddrinfo(servinfo);

    if (p == NULL) {
        std::cerr << "server: failed to bind\n";
        logEvent(ERROR, "server: failed to bind");
        return 2;
    }

    if (listen(sockfd, BACKLOG) == -1) {
        logEvent(ERROR, "server: listen");
        throw std::system_error(errno, std::generic_category(), "listen");
    }

    sa.sa_handler = sigchld_handler; // Reap all dead processes
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    if (sigaction(SIGCHLD, &sa, NULL) == -1) {
        logEvent(ERROR, "server: sigaction");
        throw std::system_error(errno, std::generic_category(), "sigaction");
    }

    logEvent(INFO, "server: waiting for connections...");
    std::cout << "server: waiting for connections...\n";

    ThreadPool pool(std::max<size_t>(1, std::min<size_t>(configuredWorkerCount, std::thread::hardware_concurrency()))); // if it doesn't support more threads, at least 1 thread

    // Discover available CAN interfaces
    availableCanInterfaces = discoverCanInterfaces();
    if (availableCanInterfaces.empty()) {
        logEvent(WARNING, "No CAN interfaces found on system");
    } else {
        std::string ifaceList;
        for (const auto& iface : availableCanInterfaces) {
            ifaceList += iface + " ";
        }
        logEvent(INFO, "Available CAN interfaces: " + ifaceList);
    }

    while (true) {
        sin_size = sizeof their_addr;
        new_fd = accept(sockfd, (struct sockaddr*)&their_addr, &sin_size);
        if (new_fd == -1) {
            logEvent(ERROR, "server: accept");
            std::perror("accept");
            continue;
        }

        inet_ntop(their_addr.ss_family, get_in_addr((struct sockaddr*)&their_addr), s, sizeof s);
        std::cout << "Connection from: " << s << std::endl;
        /* // todo add this only for potential ssh client. if client is not gui
        if (send (new_fd, "Hello, you are connected to the server!\n", 39, 0) == -1) { 
            logEvent(ERROR, "send");
            std::perror("send");
        }
            */
        logEvent(INFO, "Connection from: " + std::string(s));

        // Create a new thread to handle the client communication
        std::thread clientThread([new_fd, s, &pool]() {
            registry.add(std::this_thread::get_id(), "client handler for " + std::string(s));  // Add to registry
            ThreadInfo info;
            info.id = std::this_thread::get_id();
            info.name = "client handler for " + std::string(s);
            info.status = "running";
            info.start_time = std::chrono::steady_clock::now();  // Changed to steady_clock
            std::array<char, MAXDATASIZE> buf;
            int numbytes;
            bool niceShutdown = false;
            int priority = 5; //needs to be implemented in the ui
            // `time_ms` parsed from commands determines recurring interval or single-shot delay
            std::string canInterface; //can0, vcan1, etc.
            std::string canIdStr; //CAN ID and data in hex
            std::vector<pid_t> clientPids;  // Track PIDs of spawned processes
            struct ClientTaskState {
                std::mutex mutex;
                std::unordered_map<std::string, std::shared_ptr<std::atomic<bool>>> pauses;
                std::unordered_map<std::string, std::shared_ptr<std::atomic<bool>>> active;
                std::unordered_map<std::string, std::string> details;
            };
            auto taskState = std::make_shared<ClientTaskState>();
            std::atomic<int> taskCounter{0};  // For unique task IDs
            std::unordered_map<std::string, std::function<void(const std::string& receivedMsg)>> commandMap;

            commandMap["SHUTDOWN"] = [&](const std::string&) {
                logEvent(INFO, "Received SHUTDOWN command from " + std::string(s));
                niceShutdown = true;
            };

            commandMap["KILL_ALL"] = [&](const std::string&) { // kills all processes started by this client. not sure of usefulness yet. doesn't seem to work right
                logEvent(INFO, "Received KILL_ALL command from " + std::string(s));
                for (auto pid : clientPids) {
                    if (kill(pid, SIGTERM) == -1) {
                        logEvent(WARNING, "Failed to kill PID " + std::to_string(pid) + ": " + std::string(strerror(errno)));
                    }
                }
                clientPids.clear();
                const std::string reply = "All processes killed.\n";
                send(new_fd, reply.c_str(), reply.size(), 0);
            };

            commandMap["LIST_THREADS"] = [&](const std::string&) { //also called UPDATE
                logEvent(INFO, "Received LIST_THREADS command from " + std::string(s));
                std::string reply = registry.toString();
                send(new_fd, reply.c_str(), reply.size(), 0);
            };

            commandMap["RESTART"] = [&](const std::string&) {
                logEvent(INFO, "Received RESTART command from " + std::string(s));
                const std::string reply = "Server restart not implemented yet.\n";
                send(new_fd, reply.c_str(), reply.size(), 0);
            };

            commandMap["KILL_THREAD "] = [&](const std::string& msg) {
                std::string threadIdStr = trim(msg.substr(12));
                try {
                    std::thread::id threadId = std::thread::id(std::stoull(threadIdStr));
                    registry.remove(threadId);
                    logEvent(INFO, "Removed thread " + threadIdStr + " as per request from " + std::string(s));
                    const std::string reply = "Thread removed\n";
                    send(new_fd, reply.c_str(), reply.size(), 0);
                } catch (const std::exception& e) {
                    logEvent(ERROR, "Invalid thread ID in KILL_THREAD command from " + std::string(s));
                    const std::string reply = "Invalid thread ID\n";
                    send(new_fd, reply.c_str(), reply.size(), 0);
                }
            };

            commandMap["SET_LOG_LEVEL "] = [&](const std::string& msg) {
                std::string levelStr = trim(msg.substr(14));
                if (levelStr == "DEBUG") {
                    log_level = DEBUG;
                    log_level_str = "DEBUG";
                } else if (levelStr == "INFO") {
                    log_level = INFO;
                    log_level_str = "INFO";
                } else if (levelStr == "WARNING") {
                    log_level = WARNING;
                    log_level_str = "WARNING";
                } else if (levelStr == "ERROR") {
                    log_level = ERROR;
                    log_level_str = "ERROR";
                } else {
                    logEvent(ERROR, "Invalid log level in SET_LOG_LEVEL command from " + std::string(s));
                    const std::string reply = "Invalid log level\n";
                    send(new_fd, reply.c_str(), reply.size(), 0);
                    return;
                }
                logEvent(INFO, "Log level set to " + log_level_str + " as per request from " + std::string(s));
                std::string reply = "Log level set to " + log_level_str + "\n";
                send(new_fd, reply.c_str(), reply.size(), 0);
            };

            commandMap["PAUSE "] = [&](const std::string& msg) {
                std::string taskId = trim(msg.substr(6));
                std::lock_guard<std::mutex> lock(taskState->mutex);
                if (taskState->pauses.count(taskId)) {
                    taskState->pauses[taskId]->store(true);
                    std::string reply = "Paused " + taskId + "\n";
                    send(new_fd, reply.c_str(), reply.size(), 0);
                } else {
                    const std::string reply = "Task not found\n";
                    send(new_fd, reply.c_str(), reply.size(), 0);
                }
            };

            commandMap["RESUME "] = [&](const std::string& msg) {
                std::string taskId = trim(msg.substr(7));
                std::lock_guard<std::mutex> lock(taskState->mutex);
                if (taskState->pauses.count(taskId)) {
                    taskState->pauses[taskId]->store(false);
                    std::string reply = "Resumed " + taskId + "\n";
                    send(new_fd, reply.c_str(), reply.size(), 0);
                } else {
                    const std::string reply = "Task not found\n";
                    send(new_fd, reply.c_str(), reply.size(), 0);
                }
            };

            commandMap["LIST_TASKS"] = [&](const std::string&) {
                std::string response = "Active tasks:\n";
                std::lock_guard<std::mutex> lock(taskState->mutex);
                for (const auto& [id, detail] : taskState->details) {
                    std::string status;
                    bool isActive = taskState->active[id] && taskState->active[id]->load();
                    bool isPaused = taskState->pauses[id] && taskState->pauses[id]->load();
                    if (!isActive) {
                        std::lock_guard<std::mutex> errLock(globalErrorMutex);
                        if (globalTaskErrors.count(id)) {
                            status = "stopped (error)";
                        } else {
                            status = "stopped";
                        }
                    } else if (isPaused) {
                        status = "paused";
                    } else {
                        status = "running";
                    }
                    response += id + ": " + detail + " (" + status + ")\n";
                    
                    // Include error message if available
                    if (!isActive) {
                        std::lock_guard<std::mutex> errLock(globalErrorMutex);
                        if (globalTaskErrors.count(id)) {
                            response += "  Error: " + globalTaskErrors[id] + "\n";
                        }
                    }
                }
                send(new_fd, response.c_str(), response.size(), 0);
            };

            commandMap["KILL_TASK "] = [&](const std::string& msg) {
                std::string taskId = trim(msg.substr(10));  // "KILL_TASK " is 10 chars
                std::lock_guard<std::mutex> lock(taskState->mutex);
                if (taskState->active.count(taskId)) {
                    taskState->active[taskId]->store(false);  // Stop rescheduling
                    taskState->pauses.erase(taskId);
                    taskState->details.erase(taskId);
                    taskState->active.erase(taskId);
                    {
                        std::lock_guard<std::mutex> errLock(globalErrorMutex);
                        globalTaskErrors.erase(taskId);  // Clean up error message
                    }
                    logEvent(INFO, "Killed task " + taskId + " from " + std::string(s));
                    std::string reply = "Task " + taskId + " killed\n";
                    send(new_fd, reply.c_str(), reply.size(), 0);
                } else {
                    const std::string reply = "Task not found\n";
                    send(new_fd, reply.c_str(), reply.size(), 0);
                }
            };

            commandMap["KILL_ALL_TASKS"] = [&](const std::string&) {
                logEvent(INFO, "Received KILL_ALL_TASKS command from " + std::string(s));
                std::vector<std::string> ownedIds;
                {
                    std::lock_guard<std::mutex> lock(taskState->mutex);
                    for (auto& [id, active] : taskState->active) {
                        active->store(false);  // Stop all rescheduling
                        ownedIds.push_back(id);
                    }
                    taskState->pauses.clear();
                    taskState->details.clear();
                    taskState->active.clear();
                }
                {
                    std::lock_guard<std::mutex> errLock(globalErrorMutex);
                    for (const auto& id : ownedIds) {
                        globalTaskErrors.erase(id);
                    }
                }
                const std::string reply = "All tasks killed\n";
                send(new_fd, reply.c_str(), reply.size(), 0);
            };

            commandMap["LIST_CAN_INTERFACES"] = [&](const std::string&) {
                logEvent(INFO, "Received LIST_CAN_INTERFACES command from " + std::string(s));
                std::string response;
                {
                    std::lock_guard<std::mutex> lock(canInterfacesMutex);
                    // Refresh interfaces before listing to ensure current state
                    availableCanInterfaces = discoverCanInterfaces();
                    
                    if (availableCanInterfaces.empty()) {
                        response = "No CAN interfaces available\n";
                    } else {
                        response = "Available CAN interfaces (" + 
                                  std::to_string(availableCanInterfaces.size()) + "):\n";
                        for (const auto& iface : availableCanInterfaces) {
                            response += "  " + iface + "\n";
                        }
                    }
                }
                send(new_fd, response.c_str(), response.size(), 0);
            };

            auto runCansendCommand = [](const std::string& canBusArg,
                                        const std::string& canIdDataArg,
                                        const std::string& taskId,
                                        const std::shared_ptr<std::atomic<bool>>& activeFlag) -> bool {
                pid_t pid = fork();
                if (pid == 0) {
                    execlp("cansend", "cansend", canBusArg.c_str(), canIdDataArg.c_str(), static_cast<char*>(nullptr));
                    _exit(127);
                } else if (pid > 0) {
                    {
                        std::lock_guard<std::mutex> lock(globalPidMutex);
                        globalPidToTaskId[pid] = taskId;
                    }

                    int status;
                    pid_t result = waitpid(pid, &status, 0);
                    bool success = true;
                    std::string errorMsg;

                    if (result > 0) {
                        if (WIFEXITED(status) && WEXITSTATUS(status) != 0) {
                            success = false;
                            errorMsg = "cansend failed with exit code " + std::to_string(WEXITSTATUS(status));
                        } else if (WIFSIGNALED(status)) {
                            success = false;
                            errorMsg = "cansend terminated by signal " + std::to_string(WTERMSIG(status));
                        }
                    } else {
                        success = false;
                        errorMsg = "waitpid failed: " + std::string(strerror(errno));
                    }

                    {
                        std::lock_guard<std::mutex> lock(globalPidMutex);
                        globalPidToTaskId.erase(pid);
                    }

                    if (!success) {
                        activeFlag->store(false);
                        logEvent(ERROR, "Task " + taskId + " stopped: " + errorMsg);
                        std::lock_guard<std::mutex> lock(globalErrorMutex);
                        globalTaskErrors[taskId] = errorMsg;
                    }

                    return success;
                } else {
                    std::string errorMsg = "fork() failed for task " + taskId + ": " + std::string(strerror(errno));
                    logEvent(ERROR, errorMsg);
                    activeFlag->store(false);
                    {
                        std::lock_guard<std::mutex> lock(globalErrorMutex);
                        globalTaskErrors[taskId] = "fork() failed: system resource limit reached";
                    }
                    return false;
                }
            };

            auto setupRecurringCansend = [&](const std::string& canBusArg, const std::string& canIdDataArg, int ct, int priority, ThreadPool& pool, std::atomic<int>& taskCounter) -> std::string {
                std::string taskId = "task_" + std::to_string(taskCounter++);
                auto pauseFlag = std::make_shared<std::atomic<bool>>(false);
                auto activeFlag = std::make_shared<std::atomic<bool>>(true);
                std::string cmdDesc = "cansend " + canBusArg + " " + canIdDataArg;
                
                {
                    std::lock_guard<std::mutex> lock(taskState->mutex);
                    taskState->pauses[taskId] = pauseFlag;
                    taskState->active[taskId] = activeFlag;
                    taskState->details[taskId] = cmdDesc + " every " + std::to_string(ct) + "ms priority " + std::to_string(priority);
                }
                
                // Capture shared_ptrs directly instead of accessing via maps
                auto recurring = std::make_shared<std::function<void()>>();
                int interval = ct; // snapshot the interval

                auto enqueueRecurring = [&pool, interval, priority, recurring]() {
                    pool.enqueue_deadline(std::chrono::steady_clock::now() + std::chrono::milliseconds(interval),  // Changed to steady_clock
                                          priority,
                                          false,
                                          [recurring]() {
                                              try {
                                                  (*recurring)();
                                              } catch (...) {
                                                  logEvent(ERROR, "Unhandled exception in recurring cansend task");
                                              }
                                          });
                };

                *recurring = [recurring, canBusArg, canIdDataArg, taskId, pauseFlag, activeFlag, enqueueRecurring, runCansendCommand]() mutable {
                    if (!activeFlag->load()) return;
                    
                    if (!pauseFlag->load()) {
                        runCansendCommand(canBusArg, canIdDataArg, taskId, activeFlag);
                    }
                    
                    if (activeFlag->load()) {
                        enqueueRecurring();
                    }
                };

                enqueueRecurring();
                return taskId;
            };

            auto setupSingleShotCansend = [&](const std::string& canBusArg,
                                              const std::string& canIdDataArg,
                                              int delayMs,
                                              int priority,
                                              ThreadPool& pool,
                                              std::atomic<int>& taskCounter) -> std::string {
                std::string taskId = "task_" + std::to_string(taskCounter++);
                auto pauseFlag = std::make_shared<std::atomic<bool>>(false);
                auto activeFlag = std::make_shared<std::atomic<bool>>(true);
                std::string cmdDesc = "cansend " + canBusArg + " " + canIdDataArg;

                {
                    std::lock_guard<std::mutex> lock(taskState->mutex);
                    taskState->pauses[taskId] = pauseFlag;
                    taskState->active[taskId] = activeFlag;
                    taskState->details[taskId] = cmdDesc + " once after " + std::to_string(delayMs) + "ms priority " + std::to_string(priority);
                }

                auto singleShot = std::make_shared<std::function<void()>>();
                *singleShot = [singleShot,
                               canBusArg,
                               canIdDataArg,
                               cmdDesc,
                               taskId,
                               pauseFlag,
                               activeFlag,
                               priority,
                               &pool,
                               taskState,
                               runCansendCommand]() mutable {
                    if (!activeFlag->load()) {
                        return;
                    }

                    if (pauseFlag->load()) {
                        pool.enqueue_deadline(std::chrono::steady_clock::now() + std::chrono::milliseconds(50),
                                              priority,
                                              false,
                                              [singleShot]() {
                                                  (*singleShot)();
                                              });
                        return;
                    }

                    bool success = runCansendCommand(canBusArg, canIdDataArg, taskId, activeFlag);
                    std::lock_guard<std::mutex> lock(taskState->mutex);
                    if (success) {
                        activeFlag->store(false);
                        if (taskState->details.count(taskId)) {
                            taskState->details[taskId] = cmdDesc + " once (completed)";
                        }
                    } else if (taskState->details.count(taskId)) {
                        taskState->details[taskId] = cmdDesc + " once (error)";
                    }
                };

                pool.enqueue_deadline(std::chrono::steady_clock::now() + std::chrono::milliseconds(delayMs),
                                      priority,
                                      false,
                                      [singleShot]() {
                                          (*singleShot)();
                                      });

                return taskId;
            };

            struct CansendConfig {
                std::string canIdData;
                std::string canBus;
                int intervalMs;
                int priority;
            };

            auto parseCansendPayload = [&](const std::string& payload,
                                            int defaultPriority,
                                            CansendConfig& outConfig,
                                            std::string& errorMsg) -> bool {
                std::vector<std::string> parts;
                std::stringstream ss(payload);
                std::string part;
                while (std::getline(ss, part, '#')) {
                    parts.push_back(trim(part));
                }

                if (parts.size() < 4) {
                    errorMsg = "ERROR: Invalid CANSEND syntax. Usage: CANSEND#<id>#<payload>#<time_ms>#<bus> [priority 0-9]\n";
                    return false;
                }

                std::string canId = parts[0];
                std::string canPayload = parts[1];
                std::string timeStr = parts[2];
                std::string canBus = parts[3];

                if (canId.starts_with("0x") || canId.starts_with("0X")) {
                    canId = canId.substr(2);
                }

                if (!isValidCanId(canId)) {
                    errorMsg = "ERROR: Invalid CAN ID (expected 1-8 hex digits <= 0x1FFFFFFF)\n";
                    return false;
                }

                if (!isValidCanPayload(canPayload)) {
                    errorMsg = "ERROR: Invalid CAN payload (expected even hex bytes up to 8 bytes or R[0-8])\n";
                    return false;
                }

                if (timeStr.ends_with("ms")) {
                    timeStr = timeStr.substr(0, timeStr.size() - 2);
                }

                int parsedPriority = defaultPriority;
                if (parts.size() >= 5 && !parts[4].empty()) {
                    std::string priorityStr = trim(parts[4]);
                    if (priorityStr.size() == 1 && priorityStr[0] >= '0' && priorityStr[0] <= '9') {
                        parsedPriority = priorityStr[0] - '0';
                    }
                }

                if (!isValidCanInterface(canBus)) {
                    errorMsg = "ERROR: CAN interface '" + canBus + "' is not available. Use LIST_CAN_INTERFACES to see available interfaces.\n";
                    return false;
                }

                int intervalMs;
                try {
                    intervalMs = std::stoi(timeStr);
                } catch (...) {
                    errorMsg = "ERROR: Invalid time value\n";
                    return false;
                }

                if (intervalMs < 0) {
                    errorMsg = "ERROR: Time value must be non-negative\n";
                    return false;
                }

                std::string canIdData = canId + "#" + canPayload;
                outConfig.canIdData = canIdData;
                outConfig.canBus = canBus;
                outConfig.intervalMs = intervalMs;
                outConfig.priority = parsedPriority;
                return true;
            };

            while (!niceShutdown) {
                if ((numbytes = recv(new_fd, buf.data(), MAXDATASIZE - 1, 0)) == -1) {
                    logEvent(ERROR, "recv failed for " + std::string(s) + ": " + std::string(strerror(errno)));
                    break;
                } else if (numbytes == 0) {
                    logEvent(INFO, "Client disconnected: " + std::string(s));
                    break;
                }

                buf[numbytes] = '\0';
                std::string receivedMsg(buf.data(), static_cast<size_t>(numbytes));
                logEvent(DEBUG, "Received from " + std::string(s) + ": " + receivedMsg);

                bool handled = false;
                for (const auto& pair : commandMap) {
                    if (receivedMsg.rfind(pair.first, 0) == 0) {
                        pair.second(receivedMsg);
                        handled = true;
                        break;
                    }
                }
                if (!handled) {
                    if (receivedMsg.rfind("SEND_TASK#", 0) == 0) {
                        std::string payload = trim(receivedMsg.substr(10));
                        CansendConfig cfg;
                        std::string errorMsg;
                        if (!parseCansendPayload(payload, priority, cfg, errorMsg)) {
                            logEvent(ERROR, "Invalid SEND_TASK payload from " + std::string(s) + ": " + payload);
                            send(new_fd, errorMsg.c_str(), errorMsg.size(), 0);
                            continue;
                        }

                        logEvent(INFO, "Parsed SEND_TASK: " + cfg.canBus + " " + cfg.canIdData + " in " + std::to_string(cfg.intervalMs) + "ms priority " + std::to_string(cfg.priority) + " from " + std::string(s));
                        std::string taskId = setupSingleShotCansend(cfg.canBus, cfg.canIdData, cfg.intervalMs, cfg.priority, pool, taskCounter);
                        std::string response = "OK: SEND_TASK scheduled with task ID: " + taskId + "\n";
                        send(new_fd, response.c_str(), response.size(), 0);
                    } else if (receivedMsg.rfind("CANSEND#", 0) == 0) {
                        std::string payload = trim(receivedMsg.substr(8));
                        CansendConfig cfg;
                        std::string errorMsg;
                        if (!parseCansendPayload(payload, priority, cfg, errorMsg)) {
                            logEvent(ERROR, "Invalid CANSEND payload from " + std::string(s) + ": " + payload);
                            send(new_fd, errorMsg.c_str(), errorMsg.size(), 0);
                            continue;
                        }

                        logEvent(INFO, "Parsed CANSEND: " + cfg.canBus + " " + cfg.canIdData + " every " + std::to_string(cfg.intervalMs) + "ms priority " + std::to_string(cfg.priority) + " from " + std::string(s));
                        std::string taskId = setupRecurringCansend(cfg.canBus, cfg.canIdData, cfg.intervalMs, cfg.priority, pool, taskCounter);
                        std::string response = "OK: CANSEND scheduled with task ID: " + taskId + "\n";
                        send(new_fd, response.c_str(), response.size(), 0);
                    } else {
                        logEvent(WARNING, "Unknown command from " + std::string(s) + ": " + receivedMsg);
                        std::string response = "Unknown command: " + receivedMsg;
                        send(new_fd, response.c_str(), response.size(), 0);
                    }
                }
            }

            // Clean up all tasks on disconnect
            logEvent(INFO, "Cleaning up tasks for disconnected client: " + std::string(s));
            std::vector<std::string> ownedTaskIds;
            {
                std::lock_guard<std::mutex> lock(taskState->mutex);
                for (auto& [id, active] : taskState->active) {
                    active->store(false);  // Stop all task rescheduling
                    ownedTaskIds.push_back(id);
                    logEvent(DEBUG, "Stopped task " + id + " for client " + std::string(s));
                }
                taskState->pauses.clear();
                taskState->details.clear();
                taskState->active.clear();
            }
            {
                std::lock_guard<std::mutex> lock(globalErrorMutex);
                for (const auto& id : ownedTaskIds) {
                    globalTaskErrors.erase(id);
                }
            }

            // Clean up any remaining PIDs on disconnect
            for (auto pid : clientPids) {
                kill(pid, SIGTERM);
                {
                    std::lock_guard<std::mutex> lock(globalPidMutex);
                    globalPidToTaskId.erase(pid);
                }
            }
            clientPids.clear();

            close(new_fd);
            registry.remove(std::this_thread::get_id());  // Remove from registry
        });

        clientThread.detach();
    }

    return 0;
}
