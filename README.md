# High-Performance Async File Streaming Server

A high-throughput C++20 TCP server designed to broadcast large files to multiple clients simultaneously using Asio and Memory Mapping (mmap).

## Features
Zero-Copy File Reading: Uses mmap (via sys/mman.h) to map files directly into memory, avoiding user-space buffer copies during read.

Asynchronous I/O: Built on standalone asio using the Proactor pattern for non-blocking network operations.

Scatter-Gather Writes: Implements batched writes (writev) to minimize system calls when sending data chunks to clients.

Thread Safety: Uses asio::strand to serialize handlers for specific clients without locking the entire worker thread.

Backpressure Handling: Monitors outstanding bytes per client to prevent memory exhaustion if a client reads too slowly.

Modern C++: Utilizes C++20 features including std::jthread, std::span, and concepts.

## Dependencies
OS: Linux/Unix (relies on <sys/mman.h>, <unistd.h>)

Compiler: GCC 10+ or Clang 10+ (Must support C++20)

Library: Asio (Standalone header-only version recommended)

## Build
g++ -std=c++20 -O3 -pthread -I./include main.cpp -o hfserver


## Usage
Starting the Server
Run the server by providing the file path to stream and the port number.


# Usage: 
./hfserver <file_path> [port]

# Connecting Clients
Clients can connect using standard tools like netcat or custom TCP clients. The server waits for at least one client to connect before starting the stream.
nc localhost 9000 > received_file.bin

# Configuration
The Config struct in the source code can be modified to tune performance:

batch_size: Size of chunks read from the file map (default: 64KB).

io_threads: Number of worker threads for network I/O.

writev_batch: Maximum number of buffers to send in a single system call.

tcp_nodelay: Disables Nagle's algorithm for lower latency.

# Architecture
Server Initialization: The server memory maps the target file.

Streaming Loop: A dedicated jthread iterates through the memory-mapped file in chunks.

Broadcasting: For every chunk, the server iterates over active ClientSessions and queues the data.

Async Write: Each session manages its own strand to asynchronously write data to the socket using scatter-gather vectors, ensuring thread safety without heavy mutex contention.
