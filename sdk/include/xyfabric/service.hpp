#pragma once

#include <xyfabric/transport.hpp>

#include <concepts>
#include <future>
#include <google/protobuf/message.h>

template<typename T>
concept ProtobufMessage = std::derived_from<T, google::protobuf::Message>;

template<ProtobufMessage Msg>
using MessageHandler = std::function<void(const Msg&)>;

/**
 * @brief Services are the interface through which XyFabric recognizes components of its system.
 */
class Service {
public:
    Service(std::string_view name) :
        _service_name(name)
    {}

    virtual void start();
    virtual void stop();

    // TODO: Goal is to enforce which message types can be accepted by which function *at compile time*.
    // Also enforce that a request message is related to a response message, at compile time.
    // Devs should be able to specify message types and request/response relations within their .proto contracts
    // without having to deal with additional bookkeeping/registration in their code.

    template<ProtobufMessage Event>
    void publish(const Event& event);

    template<ProtobufMessage Event>
    void subscribe(std::function<void(const Event&)> handler);

    template<ProtobufMessage Request, ProtobufMessage Response>
    void request(const Request& request, std::function<void(const Response&)> response);

    template<ProtobufMessage Request, ProtobufMessage Response>
    std::future<Response> request(const Request& request);

    template<ProtobufMessage Request, ProtobufMessage Response>
    void handle_request(std::function<Response(const Request&)> handler);
protected:
    std::unique_ptr<EnvelopeTransport> _transport;
    std::string_view _service_name;
};