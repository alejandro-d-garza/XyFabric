#include <xyfabric/options.pb.h>
#include <xyfabric/service.hpp>

#include <google/protobuf/descriptor.h>

template<ProtobufMessage Msg>
xyfabric::contract::MessageType Service::messageType() {
    return Msg::descriptor()->options().GetExtension(xyfabric::contract::type);
}

template<ProtobufMessage Msg>
std::string Service::generateTopic(std::string_view provider) {
    auto* descriptor = Msg::descriptor();

    std::string_view type;
    switch (messageType<Msg>()) {
        case xyfabric::contract::EVENT:
            type = "event."; break;
        case xyfabric::contract::REQUEST:
        case xyfabric::contract::RESPONSE:
            type = "rpc."; break;
        default:
            throw std::invalid_argument("Invalid or unspecified XyFabric message type");
    }
    std::string_view name = descriptor->full_name();
    
    std::string topic = "xyfabric.";
    topic += type;
    topic += provider;
    topic += ".";
    topic += name;

    return topic;
}

template<ProtobufMessage Msg>
Envelope Service::makeEnvelope(const Msg& message) {
    Envelope envelope;

    // TODO: Providers should become authenticated, cryptographically trustworthy identifiers for the logical authority providing relevant interface.
    // For example, nothing currently stops a malicious service from claiming to be Google and intercepting Google search requests.
    // For now, we merely introduce the notion of provider names. They also become part of the topic string.
    std::string provider = "xyfabric"; // default value for now

    envelope.topic = generateTopic(provider);
    if (!message.SerializeToString(&envelope.payload)) {
        throw std::runtime_error("Failed to serialize Message payload");
    }

    envelope.message_id = generateUUID();
    envelope.timestamp = std::chrono::system_clock::now();
    envelope.source = _service_name;
    envelope.message_type = xyfabric::contract::MessageType_Name(messageType<Msg>());

    return envelope;
}



template<ProtobufMessage Event>
void Service::publish(const Event& event) {
    Envelope envelope = makeEnvelope(event);
    _transport->publish(envelope);
}



template<ProtobufMessage Event>
void Service::subscribe(std::function<void(const Event&)> handler) {
    std::string provider = "xyfabric"; // default value for now

    // TODO: Consider creating a hashmap of messages to their topic strings. Would avoid having to regenerate topic upon every operation.
    // Also a registry of active subscriptions / request handlers would be convenient.
    std::string topic = generateTopic<Event>(provider);

    _transport->subscribe(topic, [handler = std::move(handler)](const Envelope& envelope) {
        Event msg;
        if (!msg.ParseFromString(envelope.payload)) {
            throw std::runtime_error("Failed to deserialize message payload");
        }

        // TODO: This handler should be automatically offloaded to a task scheduler / thread pool
        // instead of directly executed here on the transport delivery thread.
        handler(msg);
    });
}



template<ProtobufMessage Event>
void Service::unsubscribe() {
    std::string provider = "xyfabric"; // default value for now
    std::string topic = generateTopic<Event>(provider);
    _transport->unsubscribe(topic);
}

template<ProtobufMessage Event>
void Service::unsubscribe_all() {
    _transport->unsubscribe_all();
}



template<ProtobufMessage Request, ProtobufMessage Response>
void Service::request(const Request& request, std::function<void(const Response&)> response_handler, std::chrono::milliseconds timeout) {
    Envelope envelope = makeEnvelope(request);
    _transport->request(
        envelope,
        [response_handler = std::move(response_handler)] (RequestResult result) {
            if (!result.has_value()) {
                throw std::runtime_error("Failed to receive response: " + result.error().message);
            }

            // TODO: This should be automatically offloaded to a task scheduler
            // instead of directly executed here on the transport delivery thread.
            Response response;
            if (!response.ParseFromString(result.value().payload)) {
                throw std::runtime_error("Failed to parse response payload");
            }
            response_handler(response);
        },
        timeout
    );
}



template<ProtobufMessage Request, ProtobufMessage Response>
std::future<ServiceRequestResult<Response>> Service::request(const Request& request, std::chrono::milliseconds timeout) {
    auto promise = std::make_shared<std::promise<ServiceRequestResult<Response>>>();
    auto future = promise->get_future();
    
    Envelope envelope = makeEnvelope(request);
    envelope.correlation_id = generateUUID();

    // Using _transport->request() instead of the other Service::request() overload since setting a promise value is quick enough to run on the delivery thread.
    // Also, blocking on a future from within the same thread pool responsible for fulfulling it could lead to starvation or deadlocks. 
    _transport->request(
        envelope,
        [promise](RequestResult result) {
            if (!result.has_value()) {
                promise->set_value(std::unexpected(result.error()));
                return;
            }

            // Set promise with response
            Response response;
            if (!response.ParseFromString(result.value().payload)) {
                promise->set_value(std::unexpected(Error{ErrorCode::InvalidResponse, "Failed to parse response payload"}));
                return;
            }
            promise->set_value(std::move(response));
        },
        timeout
    );

    return future;
}



template<ProtobufMessage Request, ProtobufMessage Response>
void Service::handle_request(std::function<Response(const Request&)> handler) {
    // Subscribe to this request type
    std::string provider = "xyfabric"; // default value for now
    std::string topic = generateTopic<Request>(provider);

    EnvelopeHandler envelope_handler = [this, handler = std::move(handler)](const Envelope& envelope) {
        if (envelope.reply_to.empty()) {
            // TODO: Log malformed request
            return;
        }

        // Extract the request from the envelope payload, run the handler, then publish the returned response
        Request request;
        if (!request.ParseFromString(envelope.payload)) {
            // TODO: Return error to requester. Need to introduce wire-level error propagation
            return;
        }
        
        // TODO: This should be automatically offloaded to a task scheduler
        // instead of directly executed here on the transport delivery thread.
        try {
            Response response = handler(request);
            Envelope response_envelope = this->makeEnvelope(response);
            response_envelope.topic = envelope.reply_to;
            response_envelope.correlation_id = envelope.correlation_id;
            _transport->publish(response_envelope);
        } catch (const std::exception& e) {
            // TODO: Log and propagate error. Need to introduce wire-level error propagation
        } catch (...) {
            // TODO: Handle unknown exception
        }
    };

    _transport->subscribe(topic, std::move(envelope_handler));
}