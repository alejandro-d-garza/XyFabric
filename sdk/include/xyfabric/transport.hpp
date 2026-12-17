#pragma once

#include "xyfabric/envelope.hpp"

#include <functional>


using EnvelopeHandler = std::function<void(const Envelope&)>;

// short default keeps failed local dependencies from silently blocking workers.
inline constexpr auto DEFAULT_TIMEOUT = std::chrono::milliseconds(1000);

/**
 * @brief Transmits Envelopes between services.
 */
class EnvelopeTransport {
public:
    virtual ~EnvelopeTransport() = default;

    virtual void publish(const Envelope& envelope) = 0;
    virtual void subscribe(const std::string& topic, EnvelopeHandler handler) = 0;
    virtual void unsubscribe(const std::string& topic) = 0;
    virtual void unsubscribe_all() = 0;

    virtual void request(const Envelope& request, EnvelopeHandler callback, std::chrono::milliseconds timeout = DEFAULT_TIMEOUT) = 0;
    virtual void reply(const Envelope& request, const Envelope& response) = 0;
};