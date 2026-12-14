add_library(xyfabric_sdk STATIC
    src/transport.cpp
    src/service.cpp
)
add_library(xyfabric::sdk ALIAS xyfabric_sdk)

target_include_directories(xyfabric_sdk PUBLIC include)
target_compile_features(xyfabric_sdk PUBLIC cxx_std_20)