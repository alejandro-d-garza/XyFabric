#include <xyfabric/service.hpp>
#include <string>

Service::Service(std::unique_ptr<EnvelopeTransport> transport, std::string_view name)
    : _service_name(std::move(name)), _transport(std::make_unique<EnvelopeTransport>(std::move(transport)))
{}

// TODO: Implement. Probably with Boost.UUID
std::string generateUUID() {

}