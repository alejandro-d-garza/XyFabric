#pragma once

#include "xyfabric/envelope.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <expected>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include <nats/nats.h>

using EnvelopeHandler = std::function<void(const Envelope&)>;

enum class TransportErrorCode {
    Timeout,
    NoResponders,
    ConnectionLost,
    InvalidResponse,
    Cancelled,
    Shutdown,
    InternalError
};

struct TransportError {
    TransportErrorCode code;
    std::string message;
};

using RequestResult = std::expected<Envelope, TransportError>;
using RequestHandler = std::function<void(RequestResult)>;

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
    virtual void request(const Envelope& request, RequestHandler& callback, std::chrono::milliseconds timeout = DEFAULT_TIMEOUT) = 0;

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
    /* NATS connection management */
    std::unique_ptr<natsConnection, decltype(&natsConnection_Destroy)> _conn{nullptr, natsConnection_Destroy};

    /* Subscription management */
    using NATSSubscription = std::unique_ptr<natsSubscription, decltype(&natsSubscription_Destroy)>;

    struct Subscription {
        NATSSubscription handle{nullptr, natsSubscription_Destroy};
        RequestHandler handler;
        bool one_shot = false; // receive one message then close
    };

    using TopicString = std::string;
    std::unordered_map<TopicString, Subscription> _subscriptions;
    std::size_t _pending_subscriptions = 0;
    std::mutex _sub_mutex;
    std::condition_variable _subs_finished_cv;

    /**
     * To address the following narrow race condition:
     *      - In subscribe(), this thread holds _sub_mutex and executes natsConnection_Subscribe().
     *      - Immediately, that subscription receives a message, so the NATS delivery thread invokes onMessage(). It waits on _sub_mutex.
     *      - Some error occurs with the NATS connection thread.
     *      - This thread executes natsSubscription_SetOnCompleteCB(), which fails. The subscription is erased, the mutex is released, it throws.
     *      - Another thread calls the NATSTransport destructor. Since there are no pending subscriptions, shutdown() succeeds and destruction occurs.
     *      - The NATS deliver thread resumes, attempts to access _sub_mutex, resulting in use after free.
     * 
     * Introduce this static mutex to ensure the subscription lifetime has been guaranteed before the NATS delivery thread ever reaches _sub_mutex.
     * This approach adds some overhead to each onMessage(), especially if there are many NATSTransport instances sharing this mutex.
     * 
     * TODO: Consider opening an issue with cnats to introduce an API function like natsConnection_SubscribeWithCompletion(),
     * allowing us to register our completion callback before exposing the subscription to delivery threads.
     */
    inline static std::mutex subscription_registration_mutex;

    /* Lifecycle management */
    std::mutex _lifecycle_mutex;
    std::condition_variable _lifecycle_cv;
    std::size_t _active_operations = 0;
    std::atomic<bool> _is_shutdown{false};
public:
    /**
     * Instantiate a NATSTransport.
     * @param url Used to establish a connection to the running NATS server.
     * TODO: Establish a default URL for a local user
     */
    NATSTransport(const std::string& url);

    /**
     * @brief Ensures clean shutdown before destruction.
     */
    ~NATSTransport() override;

    /**
     * @brief Reject new operations, wait for active calls and handlers, then flush buffered publishes.
     * Call outside delivery handlers. Stop and join external callers before destruction.
     */
    void shutdown() noexcept;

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
     * @brief Publish asynchronously and invoke callback at most once for the first reply.
     * Timeout silently removes the inbox. Zero publishes without waiting for replies.
     */
    void request(const Envelope& request, RequestHandler& callback, std::chrono::milliseconds timeout = DEFAULT_TIMEOUT) override;

private:
    // The actual implementations of publish and subscribe. publish() and subscribe() simply makes these guarded (thread-safe) operations,
    // and request() will be its own guarded operation that uses these.
    void publishImpl(const Envelope& envelope);
    void subscribeImpl(const std::string& topic, RequestHandler handler, std::chrono::milliseconds timeout = {});
    void unsubscribeImpl(const std::string& topic, TransportErrorCode reason);
    void unsubscribeAllImpl(TransportErrorCode reason);

    /**
     * @brief Callback that NATS subscription delivery thread executes.
     */
    static void onMessage(natsConnection* conn, natsSubscription* sub, natsMsg* msg, void* closure) noexcept;

    /**
     * @brief Callback that a subscription runs after it has completed its lifecycle.
     */
    static void onSubscriptionComplete(void* closure) noexcept;

    // Lifecycle management
    void beginOperation();
    void endOperation();

    /**
     * @brief A small RAII wrapper for keeping track of the amount of active operations (publishes, subscribes, etc).
     */
    class OperationGuard {
    private:
        NATSTransport& _transport;
    public:
        explicit OperationGuard(NATSTransport& transport) : _transport(transport) {
            _transport.beginOperation();
        }
        ~OperationGuard() {
            _transport.endOperation();
        }

        // copying would result in multiple calls to endOperation() for one beginOperation(),
        // causing underflow of _active_operations and preventing shutdown
        OperationGuard(const OperationGuard&) = delete;
        OperationGuard& operator=(const OperationGuard&) = delete;
        OperationGuard(OperationGuard&&) = delete;
        OperationGuard& operator=(OperationGuard&&) = delete;
    };
};
