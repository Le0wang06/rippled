#include <test/jtx/Account.h>
#include <test/jtx/Env.h>
#include <test/jtx/RpcReply.h>
#include <test/jtx/RpcRequests.h>
#include <test/jtx/envconfig.h>

#include <xrpl/beast/unit_test/suite.h>
#include <xrpl/json/json_value.h>
#include <xrpl/json/to_string.h>
#include <xrpl/protocol/JsonRpc.h>
#include <xrpl/protocol/jss.h>

#include <format>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace xrpl::test {

class ApiVersion3_test : public beast::unit_test::Suite
{
    // What a reply to `tx_history` shows. The command runs at API version 1 and is unknown at
    // versions 2 and 3.
    static constexpr std::string_view kRan = "ran at version 1";
    static constexpr std::string_view kUnknown = "unknownCmd";
    static constexpr std::string_view kInvalid = "invalid_API_version";
    static constexpr std::string_view kUnparsable = "params unparsable";
    static constexpr std::string_view kInParams = "Request names api_version in params";

    /**
     * Builds a `tx_history` request that can name a version in two places.
     *
     * @param topLevel The `api_version` beside the method, or null for none.
     * @param inParams The `api_version` in the parameters, or null for none.
     * @return The request, with its parameters in a one-element array.
     */
    static json::Value
    txHistoryNaming(json::Value const& topLevel, json::Value const& inParams = {})
    {
        json::Value params(json::ValueType::Object);
        params[jss::start] = 0u;
        if (!inParams.isNull())
            params[jss::api_version] = inParams;

        json::Value request = makeRequest("tx_history", std::move(params));
        if (!topLevel.isNull())
            request[jss::api_version] = topLevel;
        return request;
    }

    /**
     * Builds a `tx_history` request with no `params` member.
     *
     * @param apiVersion The `api_version` beside the method, or null for none.
     * @return The request.
     */
    static json::Value
    flatTxHistory(json::Value const& apiVersion)
    {
        json::Value entry;
        entry[jss::method] = "tx_history";
        entry[jss::start] = 0u;
        if (!apiVersion.isNull())
            entry[jss::api_version] = apiVersion;
        return entry;
    }

    /**
     * Names what the reply to one `tx_history` request shows.
     *
     * @param reply The reply object of a lone request, or one element of the
     *        reply of a batch.
     * @return kRan, kUnknown, kInvalid, kUnparsable, or the reply as text.
     */
    static std::string
    txHistoryOutcome(json::Value const& reply)
    {
        auto const& result = memberOf(reply, jss::result);
        // The handler of a batch entry below version 3 does not read `params`, so it runs and
        // finds no `start`.
        if ((memberOf(result, jss::status) == "success" && result.isMember(jss::txs)) ||
            memberOf(result, jss::error) == "invalidParams")
            return std::string{kRan};
        if (memberOf(result, jss::error) == "unknownCmd")
            return std::string{kUnknown};

        auto const& rejection = memberOf(errorObject(reply), jss::error);
        if (memberOf(rejection, jss::code) == rpc::kJsonRpcWrongVersion &&
            memberOf(rejection, jss::message) == jss::invalid_API_version)
            return std::string{kInvalid};
        if (memberOf(rejection, jss::code) == rpc::kJsonRpcInvalidParams &&
            memberOf(rejection, jss::message) == std::string{kUnparsable})
            return std::string{kUnparsable};
        return to_string(reply);
    }

    /**
     * Names what the HTTP reply to a lone `tx_history` request shows.
     *
     * @param reply The reply of the server.
     * @return kInvalid for the plain text of a version that is not served,
     *         kInParams for the plain text of that reason, else what
     *         txHistoryOutcome() gives for the body.
     */
    static std::string
    txHistoryOutcome(HttpReply const& reply)
    {
        if (reply.status == kBadRequest && reply.body == "invalid_API_version\r\n")
            return std::string{kInvalid};
        if (reply.status == kBadRequest && reply.body == std::format("{}\r\n", kInParams))
            return std::string{kInParams};
        return txHistoryOutcome(reply.json);
    }

    /**
     * Builds a `method: "batch"` body that can name a version at its top
     * level.
     *
     * @param topLevel The `api_version` of the body, or null for none.
     * @param entries The entries, in order.
     * @return The body.
     */
    static json::Value
    batchNaming(json::Value const& topLevel, std::vector<json::Value> const& entries)
    {
        json::Value body = makeBatch(entries);
        if (!topLevel.isNull())
            body[jss::api_version] = topLevel;
        return body;
    }

    void
    testTopLevelVersion()
    {
        testcase("A lone request can name API version 3 or above beside its method");

        using namespace jtx;
        Env env{*this};
        Env noBeta{*this, envconfig(noBetaApi)};

        json::Value const none;
        struct Case
        {
            json::Value topLevel;
            json::Value inParams;
            std::string_view outcome;
            bool beta = true;
        };
        for (auto const& c : {
                 Case{.topLevel = none, .inParams = 2u, .outcome = kUnknown},
                 // A top-level value that is not an integer of 3 or above is not read.
                 Case{.topLevel = 0, .inParams = none, .outcome = kRan},
                 Case{.topLevel = -1, .inParams = none, .outcome = kRan},
                 Case{.topLevel = -3, .inParams = none, .outcome = kRan},
                 Case{.topLevel = 1u, .inParams = none, .outcome = kRan},
                 Case{.topLevel = 2u, .inParams = none, .outcome = kRan},
                 Case{.topLevel = 3.5, .inParams = none, .outcome = kRan},
                 Case{.topLevel = "abc", .inParams = none, .outcome = kRan},
                 Case{.topLevel = "3", .inParams = none, .outcome = kRan},
                 // Version 3 is served, because the server has `[beta_rpc_api]`.
                 Case{.topLevel = 3u, .inParams = none, .outcome = kUnknown},
                 // An integer above each version that the server serves is refused in the two
                 // places.
                 Case{.topLevel = 99u, .inParams = none, .outcome = kInvalid},
                 Case{.topLevel = 3000000000u, .inParams = none, .outcome = kInvalid},
                 Case{.topLevel = none, .inParams = 99u, .outcome = kInvalid},
                 // A request that names a version of 3 or above at its top level is refused when
                 // its parameters have an `api_version`, with each value.
                 Case{.topLevel = 3u, .inParams = 3u, .outcome = kInParams},
                 Case{.topLevel = 3u, .inParams = 2u, .outcome = kInParams},
                 Case{.topLevel = 3u, .inParams = 1u, .outcome = kInParams},
                 Case{.topLevel = 3u, .inParams = "3", .outcome = kInParams},
                 // A top-level version that the server does not serve is refused for the version.
                 Case{.topLevel = 99u, .inParams = 1u, .outcome = kInvalid},
                 // The parameters cannot name a version of 3 or above. One that the server serves
                 // at the top level gets the reason.
                 Case{.topLevel = none, .inParams = 3u, .outcome = kInParams},
                 Case{.topLevel = 2u, .inParams = 3u, .outcome = kInParams},
                 Case{.topLevel = none, .inParams = "3", .outcome = kInvalid},
                 // A top-level value below 3 is not read, so the parameters name the version.
                 Case{.topLevel = 1u, .inParams = 2u, .outcome = kUnknown},
                 Case{.topLevel = 2u, .inParams = 1u, .outcome = kRan},
                 // With no `[beta_rpc_api]` the server does not serve version 3.
                 Case{.topLevel = 3u, .inParams = none, .outcome = kInvalid, .beta = false},
                 Case{.topLevel = none, .inParams = 3u, .outcome = kInvalid, .beta = false},
                 Case{.topLevel = 2u, .inParams = none, .outcome = kRan, .beta = false},
                 Case{.topLevel = 3u, .inParams = 1u, .outcome = kInvalid, .beta = false},
             })
        {
            auto const reply = post(c.beta ? env : noBeta, txHistoryNaming(c.topLevel, c.inParams));
            BEAST_EXPECTS(
                txHistoryOutcome(reply) == c.outcome,
                std::format(
                    "top level {}, parameters {}, beta {}: {}",
                    to_string(c.topLevel),
                    to_string(c.inParams),
                    c.beta,
                    reply.body));
        }

        // A top-level null is no version: the parameters name the version.
        {
            json::Value request = txHistoryNaming(none, 2u);
            request[jss::api_version] = json::Value{};
            auto const reply = post(env, request);
            BEAST_EXPECTS(txHistoryOutcome(reply) == kUnknown, reply.body);
        }

        // The refusal applies to an `api_version` in a `params` object, and to a null one.
        for (auto const& inParams : {json::Value{3u}, json::Value{}})
        {
            json::Value request = txHistoryNaming(3u);
            json::Value params = request[jss::params][0u];
            params[jss::api_version] = inParams;
            request[jss::params] = std::move(params);
            auto const reply = post(env, request);
            BEAST_EXPECTS(txHistoryOutcome(reply) == kInParams, reply.body);
        }
    }

    void
    testBatchBodyVersion()
    {
        testcase("A batch body that names version 3 at its top level is served at one version");

        using namespace jtx;
        Env env{*this};
        Env noBeta{*this, envconfig(noBetaApi)};

        json::Value const none;

        // Builds a `tx_history` entry that names a version in a `params` object, and can name
        // one at its top level.
        auto const namingInObject = [](json::Value const& topLevel, json::Value const& version) {
            json::Value entry = txHistoryNaming(topLevel, version);
            json::Value params = entry[jss::params][0u];
            entry[jss::params] = std::move(params);
            return entry;
        };

        struct Served
        {
            std::string_view label;
            json::Value body;
            std::vector<std::string_view> entries;  ///< The outcome of each entry.
            bool beta = true;
        };
        for (auto const& c : {
                 // A body that names no version of 3 or above serves each entry at its own version,
                 // and the top level is not read.
                 Served{
                     .label = "entries at 1 and 2",
                     .body =
                         batchNaming(none, {txHistoryNaming(none, 1u), txHistoryNaming(none, 2u)}),
                     .entries = {kRan, kUnknown},
                 },
                 Served{
                     .label = "no version beside 2",
                     .body = batchNaming(
                         none, {txHistoryNaming(none), flatTxHistory(none), flatTxHistory(2u)}),
                     .entries = {kRan, kRan, kUnknown},
                 },
                 Served{
                     .label = "top-level string 2",
                     .body = batchNaming("2", {flatTxHistory(none), flatTxHistory(1u)}),
                     .entries = {kRan, kRan},
                 },
                 Served{
                     .label = "top-level integer 2",
                     .body = batchNaming(2u, {flatTxHistory(none), flatTxHistory(1u)}),
                     .entries = {kRan, kRan},
                 },
                 Served{
                     .label = "top-level string 3",
                     .body = batchNaming("3", {flatTxHistory(none)}),
                     .entries = {kRan},
                 },
                 Served{
                     .label = "entry at 99 beside 1 and 2",
                     .body = batchNaming(
                         none, {flatTxHistory(99u), flatTxHistory(1u), flatTxHistory(2u)}),
                     .entries = {kInvalid, kRan, kUnknown},
                 },
                 // Version 1 in the parameters of an entry yields to version 2 at its top level.
                 Served{
                     .label = "an entry with 1 in the parameters and 2 at its top level",
                     .body = batchNaming(none, {txHistoryNaming(2u, 1u)}),
                     .entries = {kUnknown},
                 },
                 // An entry cannot name version 3 in a body whose top level names no version of 3
                 // or above. The entry gets its own rejection, and each other entry is served.
                 Served{
                     .label = "an entry at 3 in a body that names no version",
                     .body = batchNaming(
                         none, {flatTxHistory(none), flatTxHistory(3u), txHistoryNaming(none)}),
                     .entries = {kRan, kInvalid, kRan},
                 },
                 Served{
                     .label = "entries at 2 and 3",
                     .body = batchNaming(none, {flatTxHistory(2u), flatTxHistory(3u)}),
                     .entries = {kUnknown, kInvalid},
                 },
                 Served{
                     .label = "entries at 3 and 1 in the parameters",
                     .body = batchNaming(none, {flatTxHistory(3u), txHistoryNaming(none, 1u)}),
                     .entries = {kInvalid, kRan},
                 },
                 Served{
                     .label = "top level 2 and an entry with 3 in a params array",
                     .body = batchNaming(2u, {txHistoryNaming(2u, 3u), flatTxHistory(none)}),
                     .entries = {kInvalid, kRan},
                 },
                 Served{
                     .label = "an entry with 1 in the parameters and 3 at its top level",
                     .body = batchNaming(none, {txHistoryNaming(3u, 1u)}),
                     .entries = {kInvalid},
                 },
                 // A `params` object of such an entry is not read.
                 Served{
                     .label = "an entry at 3 in a params object",
                     .body = batchNaming(none, {flatTxHistory(none), namingInObject(none, 3u)}),
                     .entries = {kRan, kRan},
                 },
                 Served{
                     .label = "an entry with 3 in a params object and 2 at its top level",
                     .body = batchNaming(none, {namingInObject(2u, 3u), flatTxHistory(none)}),
                     .entries = {kUnknown, kRan},
                 },
                 Served{
                     .label = "an entry with 2 in a params object and 3 at its top level",
                     .body = batchNaming(none, {namingInObject(3u, 2u)}),
                     .entries = {kInvalid},
                 },
                 // A `params` object that names a version below 3 is not read.
                 Served{
                     .label = "an entry at 2 in a params object",
                     .body = batchNaming(none, {namingInObject(none, 2u)}),
                     .entries = {kRan},
                 },
                 // A body that names version 3 at its top level: one version for each entry. An
                 // entry names it at its own top level, or names none.
                 Served{
                     .label = "top level 3",
                     .body = batchNaming(
                         3u, {flatTxHistory(none), flatTxHistory(3u), txHistoryNaming(none)}),
                     .entries = {kUnknown, kUnknown, kUnknown},
                 },
                 Served{
                     .label = "top level 3 and an entry at 3 beside its params",
                     .body = batchNaming(3u, {txHistoryNaming(3u)}),
                     .entries = {kUnknown},
                 },
                 Served{
                     .label = "an entry at 99 in a version 3 body",
                     .body = batchNaming(3u, {flatTxHistory(99u), flatTxHistory(none)}),
                     .entries = {kInvalid, kUnknown},
                 },
                 // With no `[beta_rpc_api]` no body is served at one version.
                 Served{
                     .label = "no beta: an entry at 3 beside 2 and none",
                     .body = batchNaming(
                         none, {flatTxHistory(3u), flatTxHistory(2u), flatTxHistory(none)}),
                     .entries = {kInvalid, kUnknown, kRan},
                     .beta = false,
                 },
                 Served{
                     .label = "no beta: an entry at 3 in a params object",
                     .body = batchNaming(none, {namingInObject(none, 3u)}),
                     .entries = {kRan},
                     .beta = false,
                 },
             })
        {
            auto const posted = post(c.beta ? env : noBeta, c.body);
            auto const label = std::format("{}: {}", c.label, posted.body);
            auto const& reply = expectEntries(*this, posted, c.entries.size(), label);
            for (auto i = 0u; i < reply.size(); ++i)
                BEAST_EXPECTS(txHistoryOutcome(reply[i]) == c.entries[i], label);
        }

        struct Refused
        {
            std::string_view label;
            json::Value body;
            std::string_view reason;
            bool beta = true;
        };
        for (auto const& c : {
                 Refused{
                     .label = "top level 3 and an entry at 2",
                     .body = batchNaming(3u, {flatTxHistory(2u)}),
                     .reason = "Batch entries name different versions",
                 },
                 // An `api_version` in the `params` of one entry of a version 3 body refuses the
                 // body, with each value, and no entry is served.
                 Refused{
                     .label = "top level 3 and an entry with 3 in a params array",
                     .body = batchNaming(
                         3u, {flatTxHistory(none), txHistoryNaming(none, 3u), flatTxHistory(3u)}),
                     .reason = "Batch entry names api_version in params",
                 },
                 Refused{
                     .label = "top level 3 and an entry with 3 in a params object",
                     .body = batchNaming(3u, {flatTxHistory(none), namingInObject(none, 3u)}),
                     .reason = "Batch entry names api_version in params",
                 },
                 Refused{
                     .label = "top level 3 and an entry with 2 in a params object",
                     .body = batchNaming(3u, {namingInObject(3u, 2u), flatTxHistory(none)}),
                     .reason = "Batch entry names api_version in params",
                 },
                 Refused{
                     .label = "top level 3 and an entry with a string in a params array",
                     .body = batchNaming(3u, {flatTxHistory(none), txHistoryNaming(none, "3")}),
                     .reason = "Batch entry names api_version in params",
                 },
                 Refused{
                     .label = "no beta: top level 3",
                     .body = batchNaming(3u, {flatTxHistory(none)}),
                     .reason = "invalid_API_version",
                     .beta = false,
                 },
             })
        {
            auto const posted = post(c.beta ? env : noBeta, c.body);
            auto const label = std::format("{}: {}", c.label, posted.body);
            BEAST_EXPECTS(posted.status == kBadRequest, label);
            BEAST_EXPECTS(posted.body == std::format("{}\r\n", c.reason), label);
        }
    }

    void
    testAnEntryOfAVersion3BatchIsReadAsALoneRequest()
    {
        testcase("An entry of a version 3 batch names its arguments in params");

        using namespace jtx;
        Env env{*this};
        auto const account = Account::kMaster.human();

        // Builds an `account_info` entry from its top-level members and its `params`.
        auto const entry = [](json::Value topLevel, json::Value const& params) {
            topLevel[jss::method] = "account_info";
            if (!params.isNull())
                topLevel[jss::params] = params;
            return topLevel;
        };
        json::Value named(json::ValueType::Object);
        named[jss::account] = account;
        json::Value inArray(json::ValueType::Array);
        inArray.append(named);
        json::Value emptyInArray(json::ValueType::Array);
        emptyInArray.append(json::Value{json::ValueType::Object});
        // `entry` adds no `params` member for null, so the member is set here.
        json::Value nullParams = entry(named, json::Value{});
        nullParams[jss::params] = json::Value{};

        static constexpr std::string_view kServed = "served";
        static constexpr std::string_view kNoAccount = "Missing field 'account'.";
        auto const outcome = [](json::Value const& reply) -> std::string {
            auto const& result = memberOf(reply, jss::result);
            if (result.isMember(jss::account_data))
                return std::string{kServed};
            if (result.isMember(jss::error_message))
                return result[jss::error_message].asString();
            return txHistoryOutcome(reply);
        };

        struct Case
        {
            std::string_view label;
            json::Value entry;
            std::string_view atVersion3;
            std::string_view below;
        };
        for (auto const& c : {
                 Case{
                     .label = "arguments in a params object",
                     .entry = entry(json::Value{json::ValueType::Object}, named),
                     .atVersion3 = kServed,
                     .below = kNoAccount,
                 },
                 Case{
                     .label = "arguments in a params array",
                     .entry = entry(json::Value{json::ValueType::Object}, inArray),
                     .atVersion3 = kServed,
                     .below = kNoAccount,
                 },
                 Case{
                     .label = "arguments at the top level, no params",
                     .entry = entry(named, json::Value{}),
                     .atVersion3 = kServed,
                     .below = kServed,
                 },
                 Case{
                     .label = "arguments at the top level, empty params",
                     .entry = entry(named, emptyInArray),
                     .atVersion3 = kNoAccount,
                     .below = kServed,
                 },
                 Case{
                     .label = "arguments at the top level, params is a number",
                     .entry = entry(named, 7),
                     .atVersion3 = kUnparsable,
                     .below = kServed,
                 },
                 Case{
                     .label = "arguments at the top level, params is null",
                     .entry = nullParams,
                     .atVersion3 = kUnparsable,
                     .below = kServed,
                 },
                 Case{
                     .label = "arguments at the top level, params is an empty string",
                     .entry = entry(named, ""),
                     .atVersion3 = kUnparsable,
                     .below = kServed,
                 },
                 Case{
                     .label = "arguments at the top level, params is an empty array",
                     .entry = entry(named, json::Value{json::ValueType::Array}),
                     .atVersion3 = kNoAccount,
                     .below = kServed,
                 },
             })
        {
            for (auto const version3 : {true, false})
            {
                auto const posted =
                    post(env, batchNaming(version3 ? json::Value{3u} : json::Value{}, {c.entry}));
                auto const label =
                    std::format("{}, version 3 {}: {}", c.label, version3, posted.body);
                auto const& reply = expectEntries(*this, posted, 1, label);
                BEAST_EXPECTS(outcome(reply[0u]) == (version3 ? c.atVersion3 : c.below), label);
            }
        }

        // An entry that names version 3 in a `params` object does not select the version of
        // the body, and the command does not read that object.
        {
            json::Value versioned = named;
            versioned[jss::api_version] = 3u;
            auto const posted = post(
                env,
                batchNaming(
                    json::Value{}, {entry(json::Value{json::ValueType::Object}, versioned)}));
            auto const& reply = expectEntries(*this, posted, 1, posted.body);
            BEAST_EXPECTS(outcome(reply[0u]) == kNoAccount, posted.body);
        }

        // The reply of an entry has the `jsonrpc`, `ripplerpc` and `id` of the entry, also
        // when its `params` has other values for the three.
        json::Value others(json::ValueType::Object);
        others[jss::jsonrpc] = "1.0";
        others[jss::ripplerpc] = "3.0";
        others[jss::id] = 99;
        for (auto const& params : {emptyInArray, others})
        {
            json::Value ping;
            ping[jss::method] = "ping";
            ping[jss::jsonrpc] = "2.0";
            ping[jss::ripplerpc] = "2.0";
            ping[jss::id] = 7;
            ping[jss::params] = params;
            auto const posted = post(env, batchNaming(3u, {ping}));
            auto const& reply = expectEntries(*this, posted, 1, posted.body);
            for (auto const& name : {jss::jsonrpc, jss::ripplerpc, jss::id})
                BEAST_EXPECTS(memberOf(reply[0u], name) == ping[name], posted.body);
        }
    }

public:
    void
    run() override
    {
        testTopLevelVersion();
        testBatchBodyVersion();
        testAnEntryOfAVersion3BatchIsReadAsALoneRequest();
    }
};

BEAST_DEFINE_TESTSUITE(ApiVersion3, rpc, xrpl);

}  // namespace xrpl::test
