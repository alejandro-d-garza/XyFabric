#pragma once

#include "xyfabric/envelope.hpp"

#include <functional>
#include <mutex>
#include <nats/nats.h>


using EnvelopeHandler = std::function<void(const Envelope&)>;

// short default keeps failed local dependencies from silently blocking workers.
inline constexpr auto DEFAULT_TIMEOUT = std::chrono::milliseconds(1000);

/**
 * @brief Transmits Envelopes between services.
 */
class EnvelopeTransport {
public:
    virtual ~EnvelopeTransport() = default;

    /**
     * @brief Publish a one-way message via Envelope to a given topic.
     */
    virtual void publish(const Envelope& envelope) = 0;

    /**
     * @brief Subscribe to a topic to receive Envelopes published to it. Execute the given handler upon receiving an Envelope.
     */
    virtual void subscribe(const std::string& topic, EnvelopeHandler handler) = 0;

    /**
     * @brief Unsubscribe to a topic to stop receiving Envelopes published to it.
     */
    virtual void unsubscribe(const std::string& topic) = 0;

    /**
     * @brief Unsubscribe to all subscribed topics.
     */
    virtual void unsubscribe_all() = 0;

    /**
     * @brief Publish an Envelope to a topic and expect an Envelope in response within the timeout period.
     */
    virtual void request(const Envelope& request, EnvelopeHandler callback, std::chrono::milliseconds timeout = DEFAULT_TIMEOUT) = 0;

protected:
    /**
     * @return Serialized Envelope bytes, stored in an std::string.
     */
    static std::string serializeEnvelope(const Envelope& envelope);

    /**
     * @return Envelope object, deserialized from envelope_str.
     */
    static Envelope deserializeEnvelope(const std::string& envelope_str);
};

/**
 * @brief Transmits Envelopes between services using NATS.
 */
class NATSTransport : public EnvelopeTransport {
private:
    std::unique_ptr<natsConnection, decltype(&natsConnection_Destroy)> _conn{nullptr, natsConnection_Destroy};

    using NATSSubscription = std::unique_ptr<natsSubscription, decltype(&natsSubscription_Destroy)>;

    struct Subscription {
        NATSSubscription handle{nullptr, natsSubscription_Destroy};
        EnvelopeHandler handler;
    };

    // Maps: topic string -> Subscription object
    std::unordered_map<std::string, Subscription> _subscriptions;
    std::mutex _sub_mutex;
    std::atomic<bool> _is_shutdown = false;
public:
    /**
     * Instantiate a NATSTransport.
     * @param url Used to establish a connection to the running NATS server.
     * TODO: Establish a default URL for a local user
     */
    NATSTransport(const std::string& url);

    /**
     * @brief Ensures clean destruction; blocks incoming operations, ensures outstanding ones complete.
     */
    ~NATSTransport();

    /**
     * @brief Publish a one-way message via Envelope to a given topic.
     */
    void publish(const Envelope& envelope) override;

    /**
     * @brief Subscribe to a topic to receive Envelopes published to it. Execute the given handler upon receiving an Envelope.
     */
    void subscribe(const std::string& topic, EnvelopeHandler handler) override;

    /**
     * @brief Unsubscribe to a topic to stop receiving Envelopes published to it.
     */
    void unsubscribe(const std::string& topic) override;

    /**
     * @brief Unsubscribe to all subscribed topics.
     */
    void unsubscribe_all() override;

    /**
     * @brief Publish an Envelope to a topic and expect an Envelope in response within the timeout period.
     */
    void request(const Envelope& request, EnvelopeHandler callback, std::chrono::milliseconds timeout = DEFAULT_TIMEOUT) override;

private:
    static void onMessage(natsConnection* conn, natsSubscription* sub, natsMsg* msg, void* closure) noexcept;
};