#include <xyfabric/transport.hpp>
#include <xyfabric/envelope.pb.h>

std::string EnvelopeTransport::serializeEnvelope(const Envelope& envelope) {
    xyfabric::sdk::Envelope proto;

    // Fill basic fields
    proto.set_topic(envelope.topic);
    proto.set_message_id(envelope.message_id);
    proto.set_source(envelope.source);
    proto.set_message_type(envelope.message_type);
    proto.set_correlation_id(envelope.correlation_id);
    proto.set_reply_to(envelope.reply_to);

    // set_payload() calles SetBytes(), which has an overload that takes const void* and size_t.
    proto.set_payload(envelope.payload.data(), envelope.payload.size());

    // Convert timestamp
    using namespace std::chrono;

    const auto elapsed = envelope.timestamp.time_since_epoch();
    const auto secs = floor<seconds>(elapsed);
    const auto nanos = duration_cast<nanoseconds>(elapsed - secs);

    proto.mutable_timestamp()->set_seconds(secs.count());
    proto.mutable_timestamp()->set_nanos(nanos.count());

    // Serialize
    std::string serialized;
    if (!proto.SerializeToString(&serialized)) {
        throw std::runtime_error("Failed to serialize Envelope");
    }
    return serialized;
}

// TODO: Implement
Envelope EnvelopeTransport::deserializeEnvelope(const std::string& envelope_str) {
    // Extract data from serialized bytes
    xyfabric::sdk::Envelope proto;
    if (!proto.ParseFromString(envelope_str)) {
        throw std::runtime_error("Failed to deserialize Envelope string");
    }

    Envelope envelope;

    envelope.topic = proto.topic();
    envelope.message_id = proto.message_id();
    envelope.message_type = proto.message_type();
    envelope.source = proto.source();
    envelope.correlation_id = proto.correlation_id();
    envelope.reply_to = proto.reply_to();

    // Copy payload bytes to envelope
    const auto& pl = proto.payload();
    envelope.payload.resize(pl.size());
    std::memcpy(envelope.payload.data(), pl.data(), pl.size());

    // Extract timestamp
    using namespace std::chrono;
    const auto& timestamp = proto.timestamp();
    envelope.timestamp = system_clock::time_point(duration_cast<system_clock::duration>(
        seconds(timestamp.seconds()) + nanoseconds(timestamp.nanos())
    ));

    return envelope;
}

NATSTransport::NATSTransport(const std::string& url) {
    // created a temporary raw ptr to match C API's arguments. we persist it with the NATSTransport's unique_ptr, _conn.
    natsConnection* raw_conn = nullptr;
    natsStatus status = natsConnection_ConnectTo(&raw_conn, url.c_str());
    if(status != NATS_OK)
        throw std::runtime_error("Failed to connect to NATS server: " + std::string(natsStatus_GetText(status)));
    _conn.reset(raw_conn);
}

void NATSTransport::publish(const Envelope& envelope) {
    // Serialize Envelope with Protobuf functions
    std::string nats_payload = serializeEnvelope(envelope);

    // Create natsMsg
    natsMsg* msg = nullptr;
    natsStatus status = natsMsg_Create(&msg, envelope.topic.c_str(), nullptr, nats_payload.c_str(), nats_payload.length());
    if (status != NATS_OK) {
        throw std::runtime_error("Failed to create NATS message: " + std::string(natsStatus_GetText(status)));
    }

    // Publish natsMsg
    natsConnection_PublishMsg(_conn.get(), msg);
    if (status != NATS_OK) {
        throw std::runtime_error("Failed to publish message to NATS server: " + std::string(natsStatus_GetText(status)));
    }
}

// TODO: Implement
void NATSTransport::subscribe(const std::string& topic, EnvelopeHandler handler) {

}

// TODO: Implement
void NATSTransport::unsubscribe(const std::string& topic) {

}

// TODO: Implement
void NATSTransport::unsubscribe_all() {

}

// TODO: Implement
void NATSTransport::request(const Envelope& request, EnvelopeHandler callback, std::chrono::milliseconds timeout) {

}