#include <xrpl/server/InfoSub.h>

#include <xrpl/basics/UnorderedContainers.h>
#include <xrpl/beast/utility/Journal.h>
#include <xrpl/json/json_value.h>
#include <xrpl/protocol/AccountID.h>
#include <xrpl/protocol/ApiVersion.h>
#include <xrpl/protocol/Book.h>
#include <xrpl/protocol/ErrorCodes.h>
#include <xrpl/protocol/JsonRpc.h>
#include <xrpl/protocol/RPCErr.h>
#include <xrpl/protocol/UintTypes.h>
#include <xrpl/protocol/jss.h>
#include <xrpl/server/Manifest.h>

#include <gtest/gtest.h>
#include <helpers/Named.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <format>
#include <functional>
#include <limits>
#include <string>
#include <vector>

using namespace xrpl;
using test::Named;

namespace {

/**
 * An `InfoSub::Source` whose every method is a no-op returning a default, for
 * an `InfoSub` that a test sends to directly.
 */
class NullSource : public InfoSub::Source
{
public:
    void
    subAccount(InfoSub::Ref, HashSet<AccountID> const&, bool) override
    {
    }

    void
    unsubAccount(InfoSub::Ref, HashSet<AccountID> const&, bool) override
    {
    }

    void
    unsubAccountInternal(std::uint64_t, HashSet<AccountID> const&, bool) override
    {
    }

    ErrorCodeI
    subAccountHistory(InfoSub::Ref, AccountID const&) override
    {
        return {};
    }

    void
    unsubAccountHistory(InfoSub::Ref, AccountID const&, bool) override
    {
    }

    void
    unsubAccountHistoryInternal(std::uint64_t, AccountID const&, bool) override
    {
    }

    void
    unsubMPTInternal(std::uint64_t, MPTID const&) override
    {
    }

    void
    scheduleAccountCleanup(
        std::uint64_t,
        HashSet<AccountID>,
        HashSet<AccountID>,
        HashSet<AccountID>) override
    {
    }

    bool
    subLedger(InfoSub::Ref, json::Value&) override
    {
        return {};
    }

    bool
    unsubLedger(std::uint64_t) override
    {
        return {};
    }

    bool
    subBookChanges(InfoSub::Ref) override
    {
        return {};
    }

    bool
    unsubBookChanges(std::uint64_t) override
    {
        return {};
    }

    bool
    subManifests(InfoSub::Ref) override
    {
        return {};
    }

    bool
    unsubManifests(std::uint64_t) override
    {
        return {};
    }

    void
    pubManifest(Manifest const&) override
    {
    }

    bool
    subServer(InfoSub::Ref, json::Value&, bool) override
    {
        return {};
    }

    bool
    unsubServer(std::uint64_t) override
    {
        return {};
    }

    bool
    subBook(InfoSub::Ref, Book const&) override
    {
        return {};
    }

    bool
    unsubBook(InfoSub::Ref, Book const&) override
    {
        return {};
    }

    bool
    unsubBookInternal(std::uint64_t, Book const&) override
    {
        return {};
    }

    bool
    subTransactions(InfoSub::Ref) override
    {
        return {};
    }

    bool
    unsubTransactions(std::uint64_t) override
    {
        return {};
    }

    bool
    subRTTransactions(InfoSub::Ref) override
    {
        return {};
    }

    bool
    unsubRTTransactions(std::uint64_t) override
    {
        return {};
    }

    bool
    subValidations(InfoSub::Ref) override
    {
        return {};
    }

    bool
    unsubValidations(std::uint64_t) override
    {
        return {};
    }

    bool
    subPeerStatus(InfoSub::Ref) override
    {
        return {};
    }

    bool
    unsubPeerStatus(std::uint64_t) override
    {
        return {};
    }

    void
    pubPeerStatus(std::function<json::Value()> const&) override
    {
    }

    bool
    subConsensus(InfoSub::Ref) override
    {
        return {};
    }

    bool
    unsubConsensus(std::uint64_t) override
    {
        return {};
    }

    void
    subMPT(InfoSub::Ref, HashSet<MPTID> const&) override
    {
    }

    void
    unsubMPT(InfoSub::Ref, HashSet<MPTID> const&) override
    {
    }

    InfoSub::pointer
    findRpcSub(std::string const&) override
    {
        return {};
    }

    InfoSub::pointer
    addRpcSub(std::string const&, InfoSub::Ref) override
    {
        return {};
    }

    bool
    tryRemoveRpcSub(std::string const&) override
    {
        return {};
    }

    [[nodiscard]] beast::Journal const&
    journal() const override
    {
        return journal_;
    }

private:
    beast::Journal journal_{beast::Journal::getNullSink()};
};

/**
 * A subscriber that records each message that it receives.
 */
class Recorder : public InfoSub
{
public:
    /**
     * One call of send.
     */
    struct Sent
    {
        json::Value message;
        bool broadcast;
    };

    /**
     * Makes a subscriber of @p source.
     *
     * @param source The source that the subscriber leaves when it ends.
     * @param canReceiveNotifications The answer of canReceiveNotifications.
     */
    explicit Recorder(Source& source, bool canReceiveNotifications = true)
        : InfoSub(source), canReceiveNotifications_(canReceiveNotifications)
    {
    }

    void
    send(json::Value const& jvObj, bool broadcast) override
    {
        sent.push_back({.message = jvObj, .broadcast = broadcast});
    }

    [[nodiscard]] bool
    canReceiveNotifications() const noexcept override
    {
        return canReceiveNotifications_;
    }

    /**
     * Each message, in the order of the calls.
     */
    std::vector<Sent> sent;

private:
    bool canReceiveNotifications_;
};

/**
 * A stream event as a publisher builds it.
 *
 * @return A `ledgerClosed` message with one more member.
 */
json::Value
ledgerEvent()
{
    json::Value event(json::ValueType::Object);
    event[jss::type] = "ledgerClosed";
    event[jss::ledger_index] = 3;
    return event;
}

/**
 * Names a case by its API version.
 *
 * @param info The case.
 * @return The name, such as `version_2`.
 */
[[nodiscard]] std::string
versionName(::testing::TestParamInfo<unsigned int> const& info)
{
    return std::format("version_{}", info.param);
}

/**
 * A subscriber that receives a stream failure, and the form that it gets.
 */
struct StreamErrorCase
{
    /**
     * The API version of the subscriber.
     */
    unsigned int version;

    /**
     * The answer of canReceiveNotifications.
     */
    bool receives;

    /**
     * Whether the subscriber gets the notification.
     */
    bool notified;
};

constexpr auto kStreamErrorCases = std::to_array<Named<StreamErrorCase>>({
    {.value = {.version = 1, .receives = true, .notified = false}, .name = "version_1"},
    {.value = {.version = 2, .receives = true, .notified = false}, .name = "version_2"},
    {
        .value = {.version = rpc::kApiMinimumSpecVersion, .receives = false, .notified = false},
        .name = "version_3_without_notifications",
    },
    {
        .value = {.version = rpc::kApiMinimumSpecVersion, .receives = true, .notified = true},
        .name = "version_3_with_notifications",
    },
});

}  // namespace

// The per-connection subscription cap is enforced by the pure predicate
// exceedsSubscriptionCap(current, additional). Testing it directly (rather than
// by subscribing the real cap through a WebSocket, which would exceed the frame
// limit and drop the connection before the check runs) lets the boundary be
// asserted exactly.
TEST(InfoSubSubscriptionCap, boundary)
{
    constexpr std::size_t cap = kMaxSubscriptionsPerConnection;

    // Empty connection: anything up to the cap is admitted, cap+1 is not.
    EXPECT_FALSE(exceedsSubscriptionCap(0, 0));
    EXPECT_FALSE(exceedsSubscriptionCap(0, cap));
    EXPECT_TRUE(exceedsSubscriptionCap(0, cap + 1));

    // Exactly at the cap: zero more is fine, one more is rejected.
    EXPECT_FALSE(exceedsSubscriptionCap(cap, 0));
    EXPECT_TRUE(exceedsSubscriptionCap(cap, 1));

    // One below the cap: exactly one more reaches the cap; two exceed it.
    EXPECT_FALSE(exceedsSubscriptionCap(cap - 1, 1));
    EXPECT_TRUE(exceedsSubscriptionCap(cap - 1, 2));
}

TEST(InfoSubSubscriptionCap, no_overflow)
{
    constexpr std::size_t cap = kMaxSubscriptionsPerConnection;
    constexpr std::size_t max = std::numeric_limits<std::size_t>::max();

    // current + additional must not wrap: a huge additional is rejected even
    // when current is 0 (the additional > cap term guards the subtraction).
    EXPECT_TRUE(exceedsSubscriptionCap(0, max));
    EXPECT_TRUE(exceedsSubscriptionCap(cap, max));
}

TEST(InfoSubSubscriptionCap, explicit_cap)
{
    // A configured override is honored: the boundary tracks the passed cap, not
    // the built-in default. This is the seam doSubscribe uses to enforce a
    // per-connection cap set via [max_subscriptions_per_connection].
    constexpr std::size_t cap = 5;

    EXPECT_FALSE(exceedsSubscriptionCap(0, cap, cap));
    EXPECT_TRUE(exceedsSubscriptionCap(0, cap + 1, cap));
    EXPECT_FALSE(exceedsSubscriptionCap(cap, 0, cap));
    EXPECT_TRUE(exceedsSubscriptionCap(cap, 1, cap));
    EXPECT_FALSE(exceedsSubscriptionCap(cap - 1, 1, cap));
    EXPECT_TRUE(exceedsSubscriptionCap(cap - 1, 2, cap));

    // The overflow guard still holds with a small explicit cap.
    EXPECT_TRUE(exceedsSubscriptionCap(0, std::numeric_limits<std::size_t>::max(), cap));
}

TEST(InfoSubNotification, shapes_a_message_from_version_3)
{
    // A message can have an `id`, as a `path_find` update has. It is a member as each other one.
    json::Value event = ledgerEvent();
    event[jss::id] = 7;

    auto const shaped = shapeAsNotification(event, rpc::kApiMinimumSpecVersion);
    ASSERT_TRUE(shaped.has_value());
    json::Value const notification = shaped.value_or(json::Value{});
    EXPECT_EQ(notification[jss::jsonrpc], rpc::kJsonRpcVersion);
    EXPECT_EQ(notification[jss::method], "ledgerClosed");
    EXPECT_EQ(notification[jss::params][jss::ledger_index], 3);
    EXPECT_EQ(notification[jss::params][jss::id], 7);
    // Exactly the three members: no `id`, and no `type` in `params`.
    EXPECT_EQ(notification.size(), 3u);
    EXPECT_EQ(notification[jss::params].size(), 2u);

    // Each version from 3 on shapes.
    EXPECT_TRUE(shapeAsNotification(ledgerEvent(), 4).has_value());
}

namespace {

struct InfoSubNotificationVersionTest : ::testing::TestWithParam<unsigned int>
{
};

}  // namespace

TEST_P(InfoSubNotificationVersionTest, shapes_nothing_below_version_3)
{
    EXPECT_FALSE(shapeAsNotification(ledgerEvent(), GetParam()).has_value());
}

INSTANTIATE_TEST_SUITE_P(
    InfoSubNotification,
    InfoSubNotificationVersionTest,
    ::testing::Values(rpc::kApiInvalidVersion, 1u, 2u),
    versionName);

TEST(InfoSubNotificationDeathTest, the_type_of_a_message_is_not_read_below_version_3)
{
#if defined(NDEBUG) || defined(ENABLE_VOIDSTAR)
    GTEST_SKIP() << "With no fatal assertion, a read of the type has no effect that a test sees.";
#else
    // The call runs in a child process, so that an assertion that fails there is a failure of
    // this test only.
    EXPECT_EXIT(
        {
            bool const shaped = shapeAsNotification(rpcError(RpcInternal), 2).has_value();
            std::exit(shaped ? 1 : 0);
        },
        ::testing::ExitedWithCode(0),
        "");
#endif
}

TEST(InfoSubNotificationDeathTest, a_message_with_no_string_type_is_not_shaped)
{
    json::Value numbered(json::ValueType::Object);
    numbered[jss::type] = 1;

#if defined(NDEBUG) || defined(ENABLE_VOIDSTAR)
    // With no fatal assertion the message goes to the subscriber as it is.
    for (auto const& message : {rpcError(RpcInternal), numbered, json::Value{"text"}})
    {
        EXPECT_FALSE(shapeAsNotification(message, rpc::kApiMinimumSpecVersion).has_value());

        NullSource source;
        Recorder subscriber(source);
        sendShapedAt(subscriber, rpc::kApiMinimumSpecVersion, json::Value{message}, true);
        ASSERT_EQ(subscriber.sent.size(), 1u);
        EXPECT_EQ(subscriber.sent[0].message, message);
    }
#else
    EXPECT_DEATH(
        (void)shapeAsNotification(rpcError(RpcInternal), rpc::kApiMinimumSpecVersion),
        "the message has a string type");
    EXPECT_DEATH(
        (void)shapeAsNotification(numbered, rpc::kApiMinimumSpecVersion),
        "the message has a string type");
#endif
}

namespace {

struct InfoSubSendTest : ::testing::Test
{
    /**
     * The source of each subscriber of a test.
     */
    NullSource source;
};

struct InfoSubSendVersionTest : InfoSubSendTest, ::testing::WithParamInterface<unsigned int>
{
};

}  // namespace

TEST_P(InfoSubSendVersionTest, shapes_nothing_for_a_subscriber_below_version_3)
{
    // The test sends with the form that moves the message, then with the form that copies it.
    json::Value const event = ledgerEvent();

    Recorder subscriber(source);
    EXPECT_TRUE(subscriber.claimApiVersion(GetParam()).has_value());
    sendShaped(subscriber, ledgerEvent());
    sendShaped(subscriber, event);
    ASSERT_EQ(subscriber.sent.size(), 2u);
    for (auto const& [message, broadcast] : subscriber.sent)
    {
        EXPECT_EQ(message, event);
        EXPECT_TRUE(broadcast);
    }
}

INSTANTIATE_TEST_SUITE_P(
    InfoSubSend,
    InfoSubSendVersionTest,
    ::testing::Values(1u, 2u),
    versionName);

TEST_F(InfoSubSendTest, shapes_for_a_subscriber_at_version_3)
{
    // The test sends with the form that moves the message, then with the form that copies it.
    json::Value const event = ledgerEvent();

    Recorder subscriber(source);
    EXPECT_TRUE(subscriber.claimApiVersion(rpc::kApiMinimumSpecVersion).has_value());
    sendShaped(subscriber, ledgerEvent());
    sendShaped(subscriber, event);
    ASSERT_EQ(subscriber.sent.size(), 2u);
    for (auto const& [message, broadcast] : subscriber.sent)
    {
        EXPECT_EQ(message[jss::method], "ledgerClosed");
        EXPECT_EQ(message[jss::params][jss::ledger_index], 3);
        EXPECT_FALSE(message.isMember(jss::type));
        EXPECT_TRUE(broadcast);
    }
    // The copied event is not changed.
    EXPECT_EQ(event, ledgerEvent());
}

TEST_F(InfoSubSendTest, shapes_for_an_explicit_version)
{
    json::Value update(json::ValueType::Object);
    update[jss::type] = "path_find";
    update[jss::id] = 7;

    // A subscriber with no version of its own, as a connection that only uses `path_find`.
    Recorder unsubscribed(source);
    sendShapedAt(unsubscribed, rpc::kApiMinimumSpecVersion, json::Value{update}, false);
    ASSERT_EQ(unsubscribed.sent.size(), 1u);
    EXPECT_EQ(unsubscribed.sent[0].message[jss::method], "path_find");
    EXPECT_EQ(unsubscribed.sent[0].message[jss::params][jss::id], 7);
    EXPECT_FALSE(unsubscribed.sent[0].broadcast);

    // The explicit version decides, not the version of the subscriber.
    Recorder subscribed(source);
    EXPECT_TRUE(subscribed.claimApiVersion(rpc::kApiMinimumSpecVersion).has_value());
    sendShapedAt(subscribed, 2, json::Value{update}, false);
    ASSERT_EQ(subscribed.sent.size(), 1u);
    EXPECT_EQ(subscribed.sent[0].message, update);
}

TEST_F(InfoSubSendTest, does_not_shape_for_a_subscriber_that_can_receive_no_notification)
{
    json::Value const event = ledgerEvent();

    Recorder subscriber(source, /*canReceiveNotifications=*/false);
    EXPECT_TRUE(subscriber.claimApiVersion(rpc::kApiMinimumSpecVersion).has_value());
    sendShaped(subscriber, ledgerEvent());
    sendShaped(subscriber, event);
    sendShapedAt(subscriber, rpc::kApiMinimumSpecVersion, ledgerEvent(), false);
    ASSERT_EQ(subscriber.sent.size(), 3u);
    for (auto const& sent : subscriber.sent)
        EXPECT_EQ(sent.message, event);
}

TEST_F(InfoSubSendTest, receives_notifications_only_from_version_3)
{
    Recorder const subscriber(source);

    EXPECT_FALSE(subscriber.receivesNotificationsAt(1));
    EXPECT_FALSE(subscriber.receivesNotificationsAt(2));
    EXPECT_TRUE(subscriber.receivesNotificationsAt(rpc::kApiMinimumSpecVersion));
}

namespace {

struct InfoSubStreamErrorTest : InfoSubSendTest,
                                ::testing::WithParamInterface<Named<StreamErrorCase>>
{
};

}  // namespace

TEST_P(InfoSubStreamErrorTest, sends_a_stream_failure_in_the_form_of_the_subscriber)
{
    auto const& testCase = GetParam().value;
    json::Value const failure = rpcError(RpcInternal);

    // The notification has the stream as its method, and the error is all of `params`.
    json::Value notification(json::ValueType::Object);
    notification[jss::jsonrpc] = rpc::kJsonRpcVersion;
    notification[jss::method] = jss::account_history_tx_stream;
    notification[jss::params] = failure;

    Recorder subscriber(source, testCase.receives);
    EXPECT_TRUE(subscriber.claimApiVersion(testCase.version).has_value());
    sendStreamError(subscriber, failure, jss::account_history_tx_stream);
    ASSERT_EQ(subscriber.sent.size(), 1u);
    EXPECT_EQ(subscriber.sent[0].message, testCase.notified ? notification : failure);
    EXPECT_TRUE(subscriber.sent[0].broadcast);
}

INSTANTIATE_TEST_SUITE_P(
    InfoSubSend,
    InfoSubStreamErrorTest,
    ::testing::ValuesIn(kStreamErrorCases),
    test::CaseName());
