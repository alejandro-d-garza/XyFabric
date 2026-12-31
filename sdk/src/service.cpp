#include <xyfabric/service.hpp>

// TODO: Implement
template<ProtobufMessage Event>
void Service::publish(const Event& event) {

}

// TODO: Implement
template<ProtobufMessage Event>
void Service::subscribe(std::function<void(const Event&)> handler) {

}

// TODO: Implement
template<ProtobufMessage Request, ProtobufMessage Response>
void Service::request(const Request& request, std::function<void(const Response&)> response) {

}

// TODO: Implement
template<ProtobufMessage Request, ProtobufMessage Response>
std::future<Response> Service::request(const Request& request) {

}

// TODO: Implement
template<ProtobufMessage Request, ProtobufMessage Response>
void Service::handle_request(std::function<Response(const Request&)> handler) {

}