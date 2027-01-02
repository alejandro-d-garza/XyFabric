#pragma once

#include <xyfabric/envelope.hpp>
#include <xyfabric/error.hpp>
#include <xyfabric/options.pb.h>
#include <xyfabric/transport.hpp>

#include <concepts>
#include <future>
#include <google/protobuf/message.h>

template<typename T>
concept ProtobufMessage = std::derived_from<T, google::protobuf::Message>;

struct ServiceOptions {
    std::string name;
    std::vector<std::string> providers;
};

template<ProtobufMessage Response>
using ServiceRequestResult = std::expected<Response, Error>;

/**
 * @brief Services are the interface through which XyFabric recognizes components of its system.
 */
class Service {
public:
    Service(std::unique_ptr<EnvelopeTransport> transport, std::string_view name);
    virtual ~Service() = default;

    virtual void start() = 0;
    virtual void stop() = 0;
    bool is_running() const { return _is_running; }

    // TODO: Enforce which message types can be accepted by which function *at compile time* instead of run time.
    // Also enforce that a request message is related to a response message, at compile time.
    // Devs should be able to specify message types and request/response relations within their .proto contracts
    // without having to deal with additional bookkeeping/registration in their code.

    template<ProtobufMessage Event>
    void publish(const Event& event);

    template<ProtobufMessage Event>
    void subscribe(std::function<void(const Event&)> handler);

    template<ProtobufMessage Event>
    void unsubscribe();

    template<ProtobufMessage Event>
    void unsubscribe_all();

    template<ProtobufMessage Request, ProtobufMessage Response>
    void request(const Request& request, std::function<void(const Response&)> response, std::chrono::milliseconds timeout = DEFAULT_TIMEOUT);

    template<ProtobufMessage Request, ProtobufMessage Response>
    std::future<ServiceRequestResult<Response>> request(const Request& request, std::chrono::milliseconds timeout = DEFAULT_TIMEOUT);

    template<ProtobufMessage Request, ProtobufMessage Response>
    void handle_request(std::function<Response(const Request&)> handler);

protected:
    std::unique_ptr<EnvelopeTransport> _transport;
    std::string_view _service_name;
    bool _is_running = false;

private:
    template<ProtobufMessage Msg>
    std::string generateTopic(std::string_view provider);

    template<ProtobufMessage Msg>
    xyfabric::contract::MessageType messageType();

    template<ProtobufMessage Msg>
    Envelope makeEnvelope(const Msg& message);
};

#include "service.tpp"