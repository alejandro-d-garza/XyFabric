#include <xyfabric/transport.hpp>
#include <xyfabric/envelope.hpp>
#include <xyfabric/envelope.pb.h>

#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>

#include <nats/nats.h>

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
    if (!pl.empty())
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



NATSTransport::~NATSTransport() {
    shutdown();
}

void NATSTransport::shutdown() noexcept {
    // Prevent further operations and wait for outstanding ones
    {
        std::unique_lock lock(_lifecycle_mutex);
        _is_shutdown.store(true);
        _lifecycle_cv.wait(lock, [this] {
            return _active_operations == 0;
        });
    }
    
    // Subscription cleanup
    {
        std::unique_lock lock(_sub_mutex);
        _subscriptions.clear();
        _subs_finished_cv.wait(lock, [this] {
            return _pending_subscriptions == 0;
        });

        if (_conn) {
            const auto status = natsConnection_FlushTimeout(_conn.get(), DEFAULT_TIMEOUT.count());
            if (status != NATS_OK)
                std::fprintf(stderr, "NATS shutdown flush failed: %s\n", natsStatus_GetText(status));
            _conn.reset();
        }
    }
}



void NATSTransport::beginOperation() {
    std::scoped_lock lock(_lifecycle_mutex);

    if (_is_shutdown.load())
        throw std::runtime_error("Transport is shutting down");
    
    ++_active_operations;
}

void NATSTransport::endOperation() {
    std::scoped_lock lock(_lifecycle_mutex);

    --_active_operations;

    if (_active_operations == 0) {
        _lifecycle_cv.notify_all();
    }
}



void NATSTransport::publish(const Envelope& envelope) {
    OperationGuard guard(*this);
    publishImpl(envelope);
}

void NATSTransport::publishImpl(const Envelope& envelope) {
    // Serialize Envelope with Protobuf functions
    std::string nats_payload = serializeEnvelope(envelope);

    if (nats_payload.size() > static_cast<std::size_t>(std::numeric_limits<int>::max()))
        throw std::overflow_error("Serialized payload size exceeds size of int");

    // Publish
    natsStatus status;
    if (envelope.reply_to.empty()) {
        status = natsConnection_Publish(_conn.get(), envelope.topic.c_str(), nats_payload.data(), nats_payload.size());
    }
    else {
        status = natsConnection_PublishRequest(_conn.get(), envelope.topic.c_str(), envelope.reply_to.c_str(), nats_payload.c_str(), nats_payload.size());
    }

    if (status != NATS_OK) {
        throw std::runtime_error("Failed to publish message to NATS server: " + std::string(natsStatus_GetText(status)));
    }
}



void NATSTransport::subscribe(const std::string& topic, EnvelopeHandler& handler) {
    OperationGuard guard(*this);
    subscribeImpl(topic, handler);
}

void NATSTransport::subscribeImpl(const std::string& topic, EnvelopeHandler& handler, std::chrono::milliseconds timeout) {
    std::scoped_lock lock(_sub_mutex);
    
    natsSubscription* raw_sub = nullptr;

    // Validate
    if (_subscriptions.contains(topic))
        throw std::runtime_error("Already subscribed to topic: " + topic);
    if (!handler)
        throw std::invalid_argument("Empty Envelope handler");

    // Subscribe
    auto [it, inserted] = _subscriptions.try_emplace(topic, Subscription{{nullptr, natsSubscription_Destroy}, std::move(handler), timeout.count() > 0});

    std::scoped_lock registration_lock(subscription_registration_mutex);

    natsStatus status = (it->second.one_shot) ? 
                natsConnection_SubscribeTimeout(&raw_sub, _conn.get(), topic.c_str(), timeout.count(), &NATSTransport::onMessage, this)
                : natsConnection_Subscribe(&raw_sub, _conn.get(), topic.c_str(), &NATSTransport::onMessage, this);

    if (status != NATS_OK) {
        _subscriptions.erase(it);
        throw std::runtime_error("Failed to subscribe: " + std::string(natsStatus_GetText(status)));
    }
    it->second.handle.reset(raw_sub);

    // Notify NATSTransport when this subscription has completed its lifecycle
    status = natsSubscription_SetOnCompleteCB(raw_sub, &NATSTransport::onSubscriptionComplete, this);
    if (status != NATS_OK) {
        _subscriptions.erase(it);
        throw std::runtime_error("Failed to subscribe: " + std::string(natsStatus_GetText(status)));
    }
    ++_pending_subscriptions;
}

void NATSTransport::onMessage(natsConnection* conn, natsSubscription* sub, natsMsg* msg, void* closure) noexcept {
    std::unique_ptr<natsMsg, decltype(&natsMsg_Destroy)> message(msg, &natsMsg_Destroy);

    try {
        {
            // A closed subscription may have failed completion registration.
            // Validate it before touching the transport, then release this lock.
            std::scoped_lock registration_lock(subscription_registration_mutex);
            if (!natsSubscription_IsValid(sub))
                return;
        }

        auto* transport = static_cast<NATSTransport*>(closure);
        if (transport->_is_shutdown.load())
            return;

        std::unique_lock lock(transport->_sub_mutex);

        // TODO: If it's a one-shot subscription, store the callback, unsubscribe, then run the callback
        std::string topic = (msg) ? natsMsg_GetSubject(msg) : natsSubscription_GetSubject(sub);
        auto it = transport->_subscriptions.find(topic);
        if (it == transport->_subscriptions.end() || it->second.handle.get() != sub)
            return;

        EnvelopeHandler callback = it->second.handler;
        if (it->second.one_shot)
            transport->_subscriptions.erase(it);
        
        lock.unlock();
        if (!msg)
            return;

        // Deserialize binary Protobuf data
        std::string serialized(natsMsg_GetData(msg), natsMsg_GetDataLength(msg));
        Envelope envelope = deserializeEnvelope(serialized);

        // Verify topic consistency
        if (envelope.topic != topic) {
            throw std::runtime_error("Envelope topic mismatch");
        }

        // If applicable (e.g. for a request), attach a reply_to topic.
        if (const char* reply = natsMsg_GetReply(msg)) {
            envelope.reply_to = reply;
        }

        // To avoid clogging the NATS delivery thread, callbacks shall do nothing more than offload/schedule work to another thread.
        callback(envelope);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "Failed to process NATS message: %s\n", e.what());
    } catch (...) {
        std::fputs("Unknown NATS message processing error\n", stderr);
    }
}

void NATSTransport::onSubscriptionComplete(void* closure) noexcept {
    auto* transport = static_cast<NATSTransport*>(closure);
    {
        std::scoped_lock lock(transport->_sub_mutex);
        if (--(transport->_pending_subscriptions) == 0) {
            transport->_subs_finished_cv.notify_all();
        }
    }
}



void NATSTransport::unsubscribe(const std::string& topic) {
    OperationGuard guard(*this);
    std::scoped_lock lock(_sub_mutex);
    _subscriptions.erase(topic); // RAII handles NATS unsubscription
}

void NATSTransport::unsubscribe_all() {
    OperationGuard guard(*this);
    std::scoped_lock lock(_sub_mutex);
    _subscriptions.clear();
}


void NATSTransport::request(const Envelope& request, EnvelopeHandler& callback, std::chrono::milliseconds timeout) {
    OperationGuard guard(*this);

    // Validate
    if (!callback)
        throw std::invalid_argument("Request Envelope callback cannot be empty");
    if (timeout.count() < 0)
        throw std::invalid_argument("Timeout time cannot be negative");

    natsInbox* raw_inbox = nullptr;
    if (natsInbox_Create(&raw_inbox) != NATS_OK)
        throw std::runtime_error("Failed to create reply inbox for request");
    std::unique_ptr<natsInbox, decltype(&natsInbox_Destroy)> inbox(raw_inbox, &natsInbox_Destroy);

    Envelope outgoing = request;
    outgoing.reply_to = std::string(inbox.get());
    subscribeImpl(outgoing.reply_to, callback, timeout);
    try {
        publishImpl(outgoing);
    }
    catch (...) {
        std::scoped_lock lock(_sub_mutex);
        _subscriptions.erase(outgoing.reply_to);
        throw;
    }
}