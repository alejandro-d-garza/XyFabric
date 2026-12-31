#include <xyfabric/transport.hpp>
#include <atomic>
#include <barrier>
#include <cstdlib>
#include <future>
#include <iostream>
#include <thread>

using namespace std::chrono_literals;

void check(bool ok, const std::string& why) {
    if (!ok) throw std::runtime_error(why);
}

void checked(natsStatus status) {
    check(status == NATS_OK, natsStatus_GetText(status));
}

struct Codec : EnvelopeTransport {
    using EnvelopeTransport::serializeEnvelope;
};

void run(std::string mode, const char* url) {
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<RequestResult> results;
    RequestHandler capture = [&](RequestResult result) {
        std::lock_guard lock(mutex);
        results.push_back(std::move(result));
        changed.notify_all();
    };
    if (mode == "destructor_wait") {
        std::promise<void> entered, release, destroying;
        auto gate = release.get_future().share();
        auto owner = std::make_unique<NATSTransport>(url);
        Envelope message{};
        message.topic = "test.destructor_wait";
        owner->subscribe(message.topic, [&](const Envelope&) {
            entered.set_value();
            gate.wait();
        });
        owner->publish(message);
        entered.get_future().wait();
        auto destroyed = std::async(std::launch::async, [&] {
            destroying.set_value();
            owner.reset();
        });
        destroying.get_future().wait();
        bool waited = destroyed.wait_for(100ms) == std::future_status::timeout;
        release.set_value();
        destroyed.get();
        check(waited, "destructor returned during active handler");
        return;
    }
    NATSTransport transport(url);
    Envelope request{};
    request.topic = "test." + mode;
    request.payload = {std::byte{0}, std::byte{255}};
    if (mode == "concurrent" || mode == "shutdown_race") {
        std::atomic<int> delivered{};
        constexpr int workers = 4;
        std::barrier start(workers + 1);
        std::vector<std::jthread> threads;
        for (int i = 0; i < workers; ++i) {
            threads.emplace_back([&, i] {
                Envelope message = request;
                message.topic += "." + std::to_string(i);
                transport.subscribe(message.topic, [&](const Envelope&) { ++delivered; });
                start.arrive_and_wait();
                for (int j = 0; j < 100; ++j) {
                    try { transport.publish(message); }
                    catch (const std::runtime_error&) {
                        if (mode != "shutdown_race") throw;
                        break;
                    }
                }
            });
        }
        start.arrive_and_wait();
        if (mode == "shutdown_race") {
            std::jthread other([&] { transport.shutdown(); });
            transport.shutdown();
        }
        threads.clear();
        if (mode == "concurrent") {
            auto deadline = std::chrono::steady_clock::now() + 3s;
            while (delivered < workers * 100 && std::chrono::steady_clock::now() < deadline)
                std::this_thread::sleep_for(1ms);
            check(delivered == workers * 100, "lost or duplicate concurrent delivery");
        }
        transport.shutdown();
        try { transport.publish(request); }
        catch (const std::runtime_error&) { return; }
        throw std::runtime_error("post-shutdown publish accepted");
    }

    natsConnection* connection{};
    checked(natsConnection_ConnectTo(&connection, url));
    std::unique_ptr<natsConnection, decltype(&natsConnection_Destroy)> peer(connection, natsConnection_Destroy);
    natsSubscription* subscription{};
    if (mode != "no_responders") {
        checked(natsConnection_SubscribeSync(&subscription, connection, request.topic.c_str()));
    }
    std::unique_ptr<natsSubscription, decltype(&natsSubscription_Destroy)> responder(subscription, natsSubscription_Destroy);
    checked(natsConnection_FlushTimeout(connection, 1000));
    if (mode == "rollback") {
        request.topic.clear();
        bool rejected = false;
        try { transport.request(request, capture, 5s); }
        catch (const std::runtime_error&) { rejected = true; }
        transport.shutdown();
        check(rejected && results.empty(), "send failure leaked an active request");
        return;
    }
    {
        RequestHandler temporary = capture;
        transport.request(request, temporary, mode == "timeout" || mode == "late_reply" ? 150ms : 5s);
    }
    std::string inbox;
    if (subscription) {
        natsMsg* raw{};
        checked(natsSubscription_NextMsg(&raw, subscription, 2000));
        std::unique_ptr<natsMsg, decltype(&natsMsg_Destroy)> msg(raw, natsMsg_Destroy);
        check(natsMsg_GetReply(raw), "missing native reply subject");
        inbox = natsMsg_GetReply(raw);
    }
    auto send = [&] {
        Envelope reply = request;
        if (mode != "mismatch") reply.topic = inbox;
        auto bytes = mode == "malformed" ? std::string(1, char(255)) : Codec::serializeEnvelope(reply);
        checked(natsConnection_Publish(connection, inbox.c_str(), bytes.data(), bytes.size()));
        checked(natsConnection_FlushTimeout(connection, 1000));
    };
    if (mode == "cancel") transport.unsubscribe(inbox);
    else if (mode == "bulk_cancel") transport.unsubscribe_all();
    else if (mode == "shutdown") transport.shutdown();
    else if (mode == "reply" || mode == "duplicate" || mode == "mismatch" || mode == "malformed") {
        send();
        if (mode == "duplicate") send();
    }
    {
        std::unique_lock lock(mutex);
        check(changed.wait_for(lock, 3s, [&] { return !results.empty(); }), "no completion");
    }
    if (mode == "late_reply") send();
    transport.shutdown(); // joins active callbacks before inspecting all completions
    check(results.size() == 1, "expected one completion, got " + std::to_string(results.size()));
    const auto& result = results.front();
    if (mode == "reply" || mode == "duplicate") {
        check(result && result->payload == request.payload && result->topic == inbox, "bad reply");
    } else {
        auto expected = TransportErrorCode::InvalidResponse;
        if (mode == "timeout" || mode == "late_reply") expected = TransportErrorCode::Timeout;
        if (mode == "cancel" || mode == "bulk_cancel") expected = TransportErrorCode::Cancelled;
        if (mode == "shutdown") expected = TransportErrorCode::Shutdown;
        if (mode == "no_responders") expected = TransportErrorCode::NoResponders;
        check(!result && result.error().code == expected, "wrong terminal result");
    }
}

int main(int argc, char** argv) {
    try {
        auto* url = std::getenv("XYFABRIC_TEST_URL");
        check(argc == 2 && url, "run with an isolated NATS server and XYFABRIC_TEST_URL");
        run(argv[1], url);
    } catch (const std::exception& e) {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
