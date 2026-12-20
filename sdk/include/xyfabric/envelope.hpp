#pragma once

#include <chrono>
#include <cstddef>
#include <string>
#include <vector>

/**
 * @brief Message that gets transmitted through a Transport.
 */
struct Envelope {
    std::string topic;
    std::vector<std::byte> payload;

    // Unique identifier for this message
    std::string message_id;
    // Time at which the message was created
    std::chrono::system_clock::time_point timestamp;
    // Identifier of the originating service instance
    std::string source;
    // Message schema identifier, for logging
    std::string message_type;
    // Associates related messages with an operation.
    std::string correlation_id;
    // Indicates which topic to reply to. Applicable only for request/reply semantics.
    std::string reply_to;
};
