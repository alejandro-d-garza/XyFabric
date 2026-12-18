add_library(xyfabric_sdk STATIC
    src/transport.cpp
    src/service.cpp
)
add_library(xyfabric::sdk ALIAS xyfabric_sdk)

target_include_directories(xyfabric_sdk PUBLIC include)
target_compile_features(xyfabric_sdk PUBLIC cxx_std_20)

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)
find_package(cnats CONFIG REQUIRED)

target_link_libraries(xyfabric_sdk PRIVATE
    cnats::nats_static
    OpenSSL::SSL
    Threads::Threads
)