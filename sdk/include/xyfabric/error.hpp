#pragma once

#include <string>

enum class ErrorCode {
    Timeout,
    NoResponders,
    ConnectionLost,
    InvalidResponse,
    Cancelled,
    Shutdown,
    InternalError
};

struct Error {
    ErrorCode code;
    std::string message;
};