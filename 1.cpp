#include <boost/asio.hpp>
#include <iostream>
#include <memory>
#include <thread>
#include <vector>
#include <string>

using boost::asio::ip::tcp;

int global_message_count = 0;

std::shared_ptr<boost::asio::strand<boost::asio::io_context::executor_type>> global_strand;

// Session — обработка одного подключённого беспилотника
class Session : public std::enable_shared_from_this<Session> {
public:
    Session(tcp::socket socket)
        : socket_(std::move(socket)) {}

    void start() {
        do_read();
    }

private:
    void do_read() {
        auto self(shared_from_this());
        socket_.async_read_some(
            boost::asio::buffer(data_, max_length),
            boost::asio::bind_executor(*global_strand,
                [this, self](boost::system::error_code ec, std::size_t length) {
                    if (!ec) {
                        ++global_message_count;
                        std::cout << "[SERVER] Received: " << std::string(data_, length)
                                  << " | Total messages: " << global_message_count << std::endl;

                        do_write(length);
                    } else {
                        std::cerr << "[SERVER] Read error: " << ec.message() << std::endl;
                    }
                })
        );
    }

    void do_write(std::size_t length) {
        auto self(shared_from_this());
        boost::asio::async_write(
            socket_,
            boost::asio::buffer(data_, length),
            boost::asio::bind_executor(*global_strand,
                [this, self](boost::system::error_code ec, std::size_t /*length*/) {
                    if (!ec) {
                        do_read();
                    } else {
                        std::cerr << "[SERVER] Write error: " << ec.message() << std::endl;
                    }
                })
        );
    }

    tcp::socket socket_;
    enum { max_length = 1024 };
    char data_[max_length];
};

// Server — принимает подключения
class Server {
public:
    Server(boost::asio::io_context& io_context, short port)
        : acceptor_(io_context, tcp::endpoint(tcp::v4(), port)) {
        do_accept();
    }

private:
    void do_accept() {
        acceptor_.async_accept(
            [this](boost::system::error_code ec, tcp::socket socket) {
                if (!ec) {
                    std::cout << "[SERVER] New drone connected" << std::endl;
                    std::make_shared<Session>(std::move(socket))->start();
                } else {
                    std::cerr << "[SERVER] Accept error: " << ec.message() << std::endl;
                }
                do_accept();
            });
    }

    tcp::acceptor acceptor_;
};

// Client — беспилотник
class Client : public std::enable_shared_from_this<Client> {
public:
    Client(boost::asio::io_context& io_context, const tcp::resolver::results_type& endpoints)
        : socket_(io_context) {
        do_connect(endpoints);
    }

    void send_message(const std::string& message) {
        auto self(shared_from_this());
        boost::asio::async_write(
            socket_,
            boost::asio::buffer(message),
            [this, self, message](boost::system::error_code ec, std::size_t /*length*/) {
                if (!ec) {
                    std::cout << "[CLIENT] Sent: " << message << std::endl;
                    do_read();
                } else {
                    std::cerr << "[CLIENT] Send error: " << ec.message() << std::endl;
                }
            });
    }

private:
    void do_connect(const tcp::resolver::results_type& endpoints) {
        auto self(shared_from_this());
        boost::asio::async_connect(socket_, endpoints,
            [this, self](boost::system::error_code ec, tcp::endpoint) {
                if (!ec) {
                    std::cout << "[CLIENT] Connected to server" << std::endl;
                } else {
                    std::cerr << "[CLIENT] Connect error: " << ec.message() << std::endl;
                }
            });
    }

    void do_read() {
        auto self(shared_from_this());
        socket_.async_read_some(
            boost::asio::buffer(data_, max_length),
            [this, self](boost::system::error_code ec, std::size_t length) {
                if (!ec) {
                    std::cout << "[CLIENT] Echo from server: " << std::string(data_, length) << std::endl;
                } else {
                    std::cerr << "[CLIENT] Read error: " << ec.message() << std::endl;
                }
            });
    }

    tcp::socket socket_;
    enum { max_length = 1024 };
    char data_[max_length];
};

int main() {
    try {
        boost::asio::io_context io_context;

        global_strand = std::make_shared<
            boost::asio::strand<boost::asio::io_context::executor_type>
        >(io_context.get_executor());

        Server server(io_context, 12345);

        std::vector<std::thread> threads;
        const int num_threads = 4;
        for (int i = 0; i < num_threads; ++i) {
            threads.emplace_back([&io_context]() {
                io_context.run();
            });
        }



        std::thread client_thread([&io_context]() {
            try {
                boost::asio::io_context client_io_context;
                tcp::resolver resolver(client_io_context);
                auto endpoints = resolver.resolve("127.0.0.1", "12345");

                auto client = std::make_shared<Client>(client_io_context, endpoints);

                std::thread client_io_thread([&client_io_context]() {
                    client_io_context.run();
                });

                std::vector<std::string> test_coords = {
                    "55.751244,37.618423",
                    "55.752345,37.619567",
                    "55.753456,37.620712"
                };

                for (const auto& coord : test_coords) {
                    std::this_thread::sleep_for(std::chrono::seconds(2));
                    client->send_message(coord);
                }

                std::this_thread::sleep_for(std::chrono::seconds(3));
                client_io_context.stop();
                client_io_thread.join();
            } catch (std::exception& e) {
                std::cerr << "Client error: " << e.what() << std::endl;
            }
        });

        client_thread.join();

        io_context.stop();
        for (auto& t : threads) {
            t.join();
        }

    } catch (std::exception& e) {
        std::cerr << "Main error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}