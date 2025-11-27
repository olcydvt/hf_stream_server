#include <asio.hpp>
#include <asio/ts/buffer.hpp>
#include <asio/ts/internet.hpp>

#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <concepts>
#include <iostream>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <span>
#include <thread>
#include <vector>
#include <numeric>
#include <algorithm>

using namespace std::chrono_literals;

struct Config {
    std::string host = "0.0.0.0";
    std::uint16_t port = 9000;
    std::size_t batch_size = 64 * 1024;
    std::size_t max_clients = 1000; // Increased for testing
    std::size_t max_outstanding_per_client = 4 * 1024 * 1024; // 4MB
    std::size_t io_threads = std::thread::hardware_concurrency();
    bool tcp_nodelay = true;
    bool use_mmap = true;
    std::size_t send_buffer_size = 256 * 1024;
    std::size_t recv_buffer_size = 64 * 1024;
    std::size_t writev_batch = 16; 
};

// --- Client Session (Cursor Pattern + Strand) ---
class alignas(64) ClientSession : public std::enable_shared_from_this<ClientSession> {
public:
    static std::shared_ptr<ClientSession> create(asio::ip::tcp::socket sock, const Config& cfg) {
        return std::shared_ptr<ClientSession>(new ClientSession(std::move(sock), cfg));
    }

    void start() {
        asio::post(strand_, [self = shared_from_this()]() {
            self->do_read_probe();
        });
    }

    void enqueue(const void* ptr, std::size_t len) {
        if (is_closed_.load(std::memory_order_relaxed)) return;
        if (outstanding_bytes_ > cfg_.max_outstanding_per_client) return;

        asio::post(strand_, [this, self = shared_from_this(), ptr, len]() {
            if (is_closed_.load(std::memory_order_relaxed)) return;

            outgoing_.emplace_back(ptr, len);
            outstanding_bytes_ += len;

            if (!is_writing_) do_write();
        });
    }

    [[nodiscard]] bool is_overloaded() const noexcept {
        return outstanding_bytes_ > cfg_.max_outstanding_per_client;
    }

    void close() {
        if (is_closed_.exchange(true)) return;

        asio::post(strand_, [self = shared_from_this()]() {
            std::error_code ec;
            self->socket_.shutdown(asio::ip::tcp::socket::shutdown_both, ec);
            self->socket_.close(ec);
            self->outgoing_.clear();
        });
    }

    [[nodiscard]] bool is_closed() const noexcept {
        return is_closed_.load(std::memory_order_relaxed);
    }

private:
    explicit ClientSession(asio::ip::tcp::socket sock, const Config& cfg)
        : socket_(std::move(sock))
        , strand_(asio::make_strand(socket_.get_executor())) 
        , cfg_(cfg)
        , outstanding_bytes_(0)
        , head_index_(0)
        , is_writing_(false)
        , is_closed_(false)
    {
        configure_socket();
    }

    struct Buffer {
        const void* ptr;
        std::size_t len;
    };

    void configure_socket() {
        std::error_code ec;
        if (cfg_.tcp_nodelay) socket_.set_option(asio::ip::tcp::no_delay(true), ec);
        socket_.set_option(asio::socket_base::send_buffer_size(cfg_.send_buffer_size), ec);
        socket_.set_option(asio::socket_base::receive_buffer_size(cfg_.recv_buffer_size), ec);
    }

    void do_write() {
        if (head_index_ >= outgoing_.size()) {
            outgoing_.clear();
            head_index_ = 0;
            is_writing_ = false;
            return;
        }

        is_writing_ = true;

        const std::size_t count = std::min(cfg_.writev_batch, outgoing_.size() - head_index_);
        
        std::vector<asio::const_buffer> bufs;
        bufs.reserve(count);

        std::size_t bytes_in_batch = 0;
        for (std::size_t i = 0; i < count; ++i) {
            const auto& b = outgoing_[head_index_ + i];
            bufs.emplace_back(b.ptr, b.len);
            bytes_in_batch += b.len;
        }

        asio::async_write(socket_, bufs,
            asio::bind_executor(strand_,
                [this, self = shared_from_this(), count, bytes_in_batch](std::error_code ec, std::size_t) {
                    if (ec) {
                        close();
                        return;
                    }

                    head_index_ += count;
                    outstanding_bytes_ -= bytes_in_batch;

                    if (head_index_ > 2048 && head_index_ > outgoing_.size() / 2) {
                        std::vector<Buffer> new_vec;
                        new_vec.reserve(outgoing_.size() - head_index_ + 128);
                        new_vec.assign(outgoing_.begin() + head_index_, outgoing_.end());
                        outgoing_ = std::move(new_vec);
                        head_index_ = 0;
                    }

                    do_write();
                }));
    }

    void do_read_probe() {
        socket_.async_receive(asio::null_buffers(),
            asio::bind_executor(strand_,
                [this, self = shared_from_this()](std::error_code ec, std::size_t) {
                    if (ec || is_closed_) {
                        close();
                        return;
                    }
                    do_read_probe();
                }));
    }

    asio::ip::tcp::socket socket_;
    asio::strand<asio::any_io_executor> strand_; 
    const Config& cfg_;

    std::vector<Buffer> outgoing_;
    std::size_t outstanding_bytes_; 
    std::size_t head_index_;
    bool is_writing_;
    std::atomic<bool> is_closed_;
};
// --- Server Class ---

class HFServer {
public:
    explicit HFServer(asio::io_context& ioc, Config cfg)
        : ioc_(ioc), cfg_(std::move(cfg)), acceptor_(ioc), stop_streaming_(false), mmap_ptr_(nullptr), file_size_(0) {
    }

    ~HFServer() { stop(); }

    bool load_file(const std::string& path) {
        path_ = path;
        if (!cfg_.use_mmap) return load_file_buffered(path);

        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) { perror("open"); return false; }

        struct stat st;
        if (fstat(fd, &st) < 0) { perror("fstat"); ::close(fd); return false; }
        file_size_ = static_cast<std::size_t>(st.st_size);

        if (file_size_ == 0) { ::close(fd); return false; }

        mmap_ptr_ = mmap(nullptr, file_size_, PROT_READ, MAP_PRIVATE | MAP_POPULATE, fd, 0);
        if (mmap_ptr_ == MAP_FAILED) { perror("mmap"); ::close(fd); return false; }
        
        ::close(fd);
        std::cerr << "mmap loaded size=" << file_size_ << "\n";
        return true;
    }

    void start_accept() {
        auto ep = asio::ip::tcp::endpoint(asio::ip::make_address(cfg_.host), cfg_.port);
        acceptor_.open(ep.protocol());
        acceptor_.set_option(asio::socket_base::reuse_address(true));
        acceptor_.bind(ep);
        acceptor_.listen();

        std::cerr << "Listening on " << cfg_.host << ":" << cfg_.port << "\n";
        do_accept();
    }

    void start_streaming() {
        streaming_thread_ = std::jthread([this](std::stop_token stoken) {
            stream_loop(stoken);
        });
    }

    void stop() {
        stop_streaming_ = true;
        cv_activity_.notify_all(); // Wake up streamer so it can exit
        streaming_thread_.request_stop();
        acceptor_.close();
        
        std::scoped_lock lock(clients_mutex_);
        for(auto& c : clients_) c->close();
        clients_.clear();

        if (mmap_ptr_) {
            munmap(mmap_ptr_, file_size_);
            mmap_ptr_ = nullptr;
        }
    }

private:
    bool load_file_buffered(const std::string& path) {
        FILE* f = std::fopen(path.c_str(), "rb");
        if (!f) return false;
        std::fseek(f, 0, SEEK_END);
        file_size_ = std::ftell(f);
        std::fseek(f, 0, SEEK_SET);
        buf_vec_.resize(file_size_);
        std::fread(buf_vec_.data(), 1, file_size_, f);
        std::fclose(f);
        return true;
    }

    void do_accept() {
        acceptor_.async_accept([this](std::error_code ec, asio::ip::tcp::socket sock) {
            if (!ec) {
                {
                    std::scoped_lock lock(clients_mutex_);
                    if (clients_.size() < cfg_.max_clients) {
                        auto session = ClientSession::create(std::move(sock), cfg_);
                        clients_.push_back(session);
                        session->start();
                        std::cerr << "Client connected. Total: " << clients_.size() << "\n";
                    } else {
                        sock.close();
                    }
                }
                cv_activity_.notify_one(); 
            }
            if (!ec) do_accept();
        });
    }

    void stream_loop(std::stop_token stoken) {
        std::size_t offset = 0;
        std::uint64_t batches = 0;
        
        std::vector<std::shared_ptr<ClientSession>> active_clients;
        active_clients.reserve(cfg_.max_clients);

        // Wait for the first client before starting the clock
        {
            std::unique_lock lock(clients_mutex_);
            std::cerr << "Waiting for clients to connect...\n";
            cv_activity_.wait(lock, [this] { 
                return !clients_.empty() || stop_streaming_ || streaming_thread_.get_stop_token().stop_requested(); 
            });
        }

        const auto tstart = std::chrono::steady_clock::now();

        while (offset < file_size_ && !stop_streaming_ && !stoken.stop_requested()) {
            
            // Refresh client list periodically OR if we ran out of clients
            if (batches % 1000 == 0 || active_clients.empty()) {
                active_clients.clear();
                {
                    std::unique_lock lock(clients_mutex_);
                    
                    // Prune dead clients
                    std::erase_if(clients_, [](const auto& c) { return c->is_closed(); });

                    if (clients_.empty()) {
                        std::cerr << "All clients disconnected. Waiting...\n";
                        cv_activity_.wait(lock, [this] { 
                            return !clients_.empty() || stop_streaming_ || streaming_thread_.get_stop_token().stop_requested(); 
                        });
                        // If we woke up because of stop, break
                        if (stop_streaming_ || stoken.stop_requested()) break;
                    }
                    
                    active_clients = clients_;
                }
            }

            const std::size_t chunk = std::min(cfg_.batch_size, file_size_ - offset);
            const void* ptr = (mmap_ptr_ ? (uint8_t*)mmap_ptr_ : buf_vec_.data()) + offset;

            // Prefetch
            if (offset + chunk < file_size_) {
                 __builtin_prefetch((const char*)ptr + chunk, 0, 3);
            }

            for (const auto& client : active_clients) {
                client->enqueue(ptr, chunk);
            }

            offset += chunk;
            batches++;

            if (batches % 1000 == 0) std::this_thread::yield();
        }

        const auto tend = std::chrono::steady_clock::now();
        double secs = std::chrono::duration<double>(tend - tstart).count();
        double gbps = (file_size_ * 8.0 / 1e9) / secs;
        
        std::cerr << "Finished: " << batches << " batches, " << gbps << " Gbps\n";
    }

    asio::io_context& ioc_;
    Config cfg_;
    asio::ip::tcp::acceptor acceptor_;
    
    std::mutex clients_mutex_;
    std::condition_variable cv_activity_; // Synchronization primitive
    std::vector<std::shared_ptr<ClientSession>> clients_;

    std::string path_;
    void* mmap_ptr_;
    std::vector<uint8_t> buf_vec_;
    std::size_t file_size_;

    std::jthread streaming_thread_;
    std::atomic<bool> stop_streaming_;
};

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "Usage: " << argv[0] << " <file> [port]\n";
        return 1;
    }

    Config cfg;
    if (argc >= 3) cfg.port = std::stoi(argv[2]);

    asio::io_context ioc(cfg.io_threads);

    HFServer server(ioc, cfg);
    if (!server.load_file(argv[1])) return 1;

    server.start_accept();
    server.start_streaming();

    std::vector<std::jthread> threads;
    for(size_t i=0; i<cfg.io_threads; ++i) {
        threads.emplace_back([&ioc] { ioc.run(); });
    }
    
    return 0;
}