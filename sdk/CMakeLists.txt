add_library(xyfabric_sdk STATIC
    src/transport.cpp
    src/service.cpp
)
add_library(xyfabric::sdk ALIAS xyfabric_sdk)
target_compile_features(xyfabric_sdk PUBLIC cxx_std_23)

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)
find_package(cnats CONFIG REQUIRED)
find_package(Protobuf CONFIG REQUIRED)

target_link_libraries(xyfabric_sdk
    PRIVATE
        cnats::nats_static
        OpenSSL::SSL
        Threads::Threads

    PUBLIC
        protobuf::libprotobuf
)

# automate Protobuf header generation
set(PROTO_DIR "${PROJECT_SOURCE_DIR}/proto")
set(PROTO_GEN_DIR "${PROJECT_BINARY_DIR}/generated")
file(MAKE_DIRECTORY ${PROTO_GEN_DIR}/xyfabric)
protobuf_generate(
    TARGET xyfabric_sdk
    LANGUAGE cpp
    IMPORT_DIRS "${PROTO_DIR}"
    PROTOC_OUT_DIR "${PROTO_GEN_DIR}"
    PROTOS "${PROTO_DIR}/xyfabric/envelope.proto" "${PROTO_DIR}/xyfabric/options.proto"
)

target_include_directories(xyfabric_sdk PUBLIC
    include
    "${PROTO_GEN_DIR}"
)