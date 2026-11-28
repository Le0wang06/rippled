#include <xrpld/rpc/ServerHandler.h>

#include <xrpld/app/main/Application.h>
#include <xrpld/overlay/Overlay.h>
#include <xrpld/rpc/RPCHandler.h>
#include <xrpld/rpc/Role.h>
#include <xrpld/rpc/detail/SpecBridge.hpp>
#include <xrpld/rpc/detail/Tuning.h>
#include <xrpld/rpc/detail/WSInfoSub.h>

#include <xrpl/basics/Log.h>
#include <xrpl/basics/StringUtilities.h>
#include <xrpl/basics/base64.h>
#include <xrpl/basics/contract.h>
#include <xrpl/basics/make_SSLContext.h>
#include <xrpl/beast/net/IPAddress.h>
#include <xrpl/beast/net/IPAddressConversion.h>
#include <xrpl/beast/rfc2616.h>
#include <xrpl/beast/utility/Journal.h>
#include <xrpl/config/Constants.h>
#include <xrpl/core/Job.h>
#include <xrpl/core/JobQueue.h>
#include <xrpl/json/Output.h>
#include <xrpl/json/Secret.h>
#include <xrpl/json/json_forwards.h>
#include <xrpl/json/json_reader.h>
#include <xrpl/json/json_value.h>
#include <xrpl/json/json_writer.h>
#include <xrpl/json/to_string.h>
#include <xrpl/protocol/ApiVersion.h>
#include <xrpl/protocol/BuildInfo.h>
#include <xrpl/protocol/ErrorCodes.h>
#include <xrpl/protocol/JsonRpc.h>
#include <xrpl/protocol/RPCErr.h>
#include <xrpl/protocol/SystemParameters.h>
#include <xrpl/protocol/jss.h>
#include <xrpl/resource/Charge.h>
#include <xrpl/resource/Consumer.h>
#include <xrpl/resource/Fees.h>
#include <xrpl/resource/ResourceManager.h>
#include <xrpl/server/Handoff.h>
#include <xrpl/server/InfoSub.h>
#include <xrpl/server/NetworkOPs.h>
#include <xrpl/server/Port.h>
#include <xrpl/server/Server.h>
#include <xrpl/server/Session.h>
#include <xrpl/server/SimpleWriter.h>
#include <xrpl/server/WSSession.h>
#include <xrpl/server/detail/JSONRPCUtil.h>

#include <boost/asio/buffer.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core/multi_buffer.hpp>
#include <boost/beast/http/fields.hpp>
#include <boost/beast/http/status.hpp>
#include <boost/beast/http/string_body.hpp>
#include <boost/beast/http/verb.hpp>
#include <boost/beast/websocket/impl/rfc6455.hpp>
#include <boost/beast/websocket/rfc6455.hpp>
#include <boost/container/small_vector.hpp>
#include <boost/system/detail/error_code.hpp>

#include <rpcspec/Errors.hpp>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstddef>
#include <exception>
#include <expected>
#include <format>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace xrpl {

class Peer;
class LedgerMaster;
class Transaction;
class ValidatorKeys;
class CanonicalTXSet;

static bool
isStatusRequest(HttpRequestType const& request)
{
    return request.version() >= 11 && request.target() == "/" && request.body().size() == 0 &&
        request.method() == boost::beast::http::verb::get;
}

static Handoff
statusRequestResponse(HttpRequestType const& request, boost::beast::http::status status)
{
    using namespace boost::beast::http;
    Handoff handoff;
    response<string_body> msg;
    msg.version(request.version());
    msg.result(status);
    msg.insert("Server", build_info::getFullVersionString());
    msg.insert("Content-Type", "text/html");
    msg.insert("Connection", "close");
    msg.body() = "Invalid protocol.";
    msg.prepare_payload();
    handoff.response = std::make_shared<SimpleWriter>(msg);
    return handoff;
}

namespace {

/**
 * The reasons that a client receives for a request that is rejected before it
 * reaches a handler.
 */
/** @{ */
constexpr std::string_view kRequestIsNotParsable = "Unable to parse request";
constexpr std::string_view kRequestIsTooLarge = "Request is too large";
constexpr std::string_view kRequestIsEmpty = "Request is empty";
constexpr std::string_view kRequestIsNotObject = "Request is not a JSON object";
constexpr std::string_view kRequestIsForbidden = "Forbidden";
constexpr std::string_view kServiceIsUnavailable = "Service Unavailable";
constexpr std::string_view kServerIsOverloaded = "Server is overloaded";
constexpr std::string_view kIdIsUnusable = "id is not a string, a number or null";
constexpr std::string_view kMethodIsMissing = "Missing method";
constexpr std::string_view kLegacyMethodIsMissing = "Null method";
constexpr std::string_view kMethodIsNotString = "method is not a string";
constexpr std::string_view kLegacyMethodIsNotString = "method is not string";
constexpr std::string_view kMethodIsEmpty = "method is empty";
constexpr std::string_view kMethodsDisagree = "command and method disagree";
constexpr std::string_view kRipplerpcIsNotString = "ripplerpc is not a string";
constexpr std::string_view kRipplerpcIsNotSupported = "ripplerpc is not a supported version";
constexpr std::string_view kParamsAreUnparsable = "params unparsable";
constexpr std::string_view kBatchIsMalformed = "Malformed batch request";
constexpr std::string_view kBatchHasTooManyEntries = "Batch has too many entries";
constexpr std::string_view kBatchVersionsDiffer = "Batch entries name different versions";
constexpr std::string_view kBatchEntryNamesVersionInParams =
    "Batch entry names api_version in params";
constexpr std::string_view kRequestNamesVersionInParams = "Request names api_version in params";
constexpr std::string_view kBatchRequiresSpecVersion = "Batch requires API version 3 or above";
constexpr std::string_view kThresholdIsExceeded = "threshold exceeded";
/** @} */

/**
 * A rejection of a request before it reaches a handler.
 */
struct Rejection
{
    json::Int code;             ///< The JSON-RPC error code in the reply to a batch entry.
    std::string_view reason;    ///< The reason that the client receives.
    int status = 400;           ///< The HTTP status of the reply to a lone request.
    bool underRequest = false;  ///< The reply to a batch entry has the entry under `request`.
    bool charged = true;        ///< The sender pays the fee of a malformed request.
};

/**
 * The rejection of a request whose role is Role::FORBID.
 */
constexpr Rejection kForbiddenRejection{
    .code = rpc::kJsonRpcForbidden,
    .reason = kRequestIsForbidden,
    .status = 403,
};

/**
 * The rules that checkMethod() applies.
 */
enum class MethodRules {
    /**
     * rpc::kApiMinimumSpecVersion or above: the code and the reasons of the
     * JSON-RPC 2.0 envelope.
     */
    Spec,
    /**
     * The JSON-RPC transport below rpc::kApiMinimumSpecVersion: the
     * method-not-found code and the legacy reasons.
     */
    LegacyJsonRpc,
    /**
     * The WebSocket transport below rpc::kApiMinimumSpecVersion: as
     * LegacyJsonRpc, but an empty name is not refused, so that the handler
     * lookup answers for it.
     */
    LegacyWebSocket,
};

/**
 * A reply body and the HTTP status of the reply.
 */
struct ShapedReply
{
    json::Value body;  ///< The reply object.
    int status = 200;  ///< The HTTP status of the reply to a lone request.
};

}  // namespace

static json::Value
makeJsonError(json::Int code, json::Value&& message)
{
    json::Value sub{json::ValueType::Object};
    sub["code"] = code;
    sub["message"] = std::move(message);
    json::Value r{json::ValueType::Object};
    r["error"] = sub;
    return r;
}

/**
 * Returns the reply to a batch entry that is rejected.
 *
 * @param entry The entry.
 * @param rejection The rejection.
 * @return The error object, beside the members of the entry or beside
 *         `request`.
 */
static json::Value
rejectedEntry(json::Value const& entry, Rejection const& rejection)
{
    json::Value r = rejection.underRequest ? json::Value{json::ValueType::Object} : entry;
    if (rejection.underRequest)
        r[jss::request] = entry;
    r[jss::error] = makeJsonError(rejection.code, std::string{rejection.reason});
    return r;
}

/**
 * Returns whether the JSON-RPC 2.0 specification allows @p id as the `id` of
 * a request.
 *
 * @param id The `id` member, or null for a request that has none.
 * @return True for a string, a number or null.
 */
[[nodiscard]] static bool
isSpecId(json::Value const& id)
{
    // isNumeric() is not used, because it is true for a boolean.
    return id.isNull() || id.isString() || id.isInt() || id.isUInt() || id.isDouble();
}

/**
 * Returns the two members that each JSON-RPC 2.0 reply has: `jsonrpc` and
 * `id`.
 *
 * @param request The request, which need not be an object.
 * @return The object. `id` is the top-level `id` of @p request, or null when
 *         the request has none or has one that isSpecId() refuses.
 */
[[nodiscard]] static json::Value
specEnvelope(json::Value const& request)
{
    json::Value envelope(json::ValueType::Object);
    envelope[jss::jsonrpc] = rpc::kJsonRpcVersion;
    json::Value& id = envelope[jss::id];
    if (request.isObject())
    {
        if (auto const& named = request[jss::id]; isSpecId(named))
            id = named;
    }
    return envelope;
}

/**
 * Returns the `message` that the JSON-RPC 2.0 specification fixes for the
 * @p code of a rejection.
 *
 * @param code A JSON-RPC error code, from JsonRpc.h.
 * @return The text for rpc::kJsonRpcInvalidRequest and
 *         rpc::kJsonRpcInvalidParams, nullopt for each other code.
 */
[[nodiscard]] static constexpr std::optional<json::StaticString>
fixedSpecMessage(json::Int code) noexcept
{
    switch (code)
    {
        case rpc::kJsonRpcInvalidRequest:
            return rpc::kJsonRpcInvalidRequestMessage;
        case rpc::kJsonRpcInvalidParams:
            return rpc::kJsonRpcInvalidParamsMessage;
        default:
            return std::nullopt;
    }
}

/**
 * Returns the JSON-RPC 2.0 error reply for a request that is rejected before
 * it reaches a handler.
 *
 * For a code that fixedSpecMessage() knows, `message` is the fixed text and
 * `data` is the reason. For each other code, `message` is the reason.
 *
 * @param request The rejected request, which need not be an object. Only its
 *        `id` is read.
 * @param rejection The rejection.
 * @return The reply.
 */
[[nodiscard]] static json::Value
specError(json::Value const& request, Rejection const& rejection)
{
    json::Value error(json::ValueType::Object);
    error[jss::code] = rejection.code;
    if (auto const fixed = fixedSpecMessage(rejection.code))
    {
        error[jss::message] = *fixed;
        error[jss::data] = std::string{rejection.reason};
    }
    else
    {
        error[jss::message] = std::string{rejection.reason};
    }

    json::Value reply = specEnvelope(request);
    reply[jss::error] = std::move(error);
    return reply;
}

/**
 * Writes the HTTP reply to a lone request, or to a whole body, that is
 * rejected.
 *
 * @param request The request or the body. Only its `id` is read.
 * @param rejection The rejection, with the HTTP status of the reply.
 * @param spec Whether the reply is the error object of specError(). Else it
 *        is the reason as plain text.
 * @param output Where the reply bytes are written.
 * @param j The journal the reply is logged to.
 */
static void
writeRejection(
    json::Value const& request,
    Rejection const& rejection,
    bool spec,
    json::Output const& output,
    beast::Journal j)
{
    if (spec)
    {
        httpJsonReply(rejection.status, specError(request, rejection), output, j);
    }
    else
    {
        httpTextReply(rejection.status, rejection.reason, output, j);
    }
}

/**
 * Checks that a request names one method that the server can look up.
 *
 * @param first The first name, or nullptr when the request does not have it.
 * @param second The second name, or nullptr when the request does not have it
 *        or the rules do not read it.
 * @param rules The rules of the transport and of the API version.
 * @return Nothing, or the rejection: no name, a name that is not a string,
 *         two names that differ, or an empty name. MethodRules::LegacyWebSocket
 *         does not refuse an empty name.
 */
[[nodiscard]] static std::expected<void, Rejection>
checkMethod(json::Value const* first, json::Value const* second, MethodRules rules)
{
    bool const spec = rules == MethodRules::Spec;
    auto const refusal = [spec](std::string_view reason, std::string_view legacyReason) {
        return std::unexpected(
            Rejection{
                .code = spec ? rpc::kJsonRpcInvalidRequest : rpc::kJsonRpcMethodNotFound,
                .reason = spec ? reason : legacyReason,
            });
    };

    if (first == nullptr && second == nullptr)
        return refusal(kMethodIsMissing, kLegacyMethodIsMissing);
    if ((first != nullptr && !first->isString()) || (second != nullptr && !second->isString()))
        return refusal(kMethodIsNotString, kLegacyMethodIsNotString);
    if (first != nullptr && second != nullptr && *first != *second)
        return refusal(kMethodsDisagree, kMethodsDisagree);
    if (rules != MethodRules::LegacyWebSocket && *(first != nullptr ? first : second) == "")
        return refusal(kMethodIsEmpty, kMethodIsEmpty);
    return {};
}

/**
 * Checks the `id`, the method and the role of one JSON-RPC request.
 *
 * From rpc::kApiMinimumSpecVersion the order of the checks is the `id`, the
 * method, the role, and a `method` in the parameters is a second name of the
 * method. Below that version the role is checked first and the `id` is not
 * checked.
 *
 * @param request The lone request or the batch entry, an object.
 * @param presented The result of requestParams() for @p request.
 * @param role The role of the request.
 * @param spec Whether the request is served at rpc::kApiMinimumSpecVersion or
 *        above.
 * @return Nothing, or the rejection.
 */
[[nodiscard]] static std::expected<void, Rejection>
checkRequest(json::Value const& request, json::Value const& presented, Role role, bool spec)
{
    // The const `operator[]` gives null for an absent member.
    if (spec && !isSpecId(request[jss::id]))
    {
        return std::unexpected(
            Rejection{.code = rpc::kJsonRpcInvalidRequest, .reason = kIdIsUnusable});
    }

    // A null `method` is no method.
    json::Value const& named = request[jss::method];
    json::Value const* const method = named.isNull() ? nullptr : &named;
    // A null `method` in the parameters is no second name.
    bool const second = spec && method != nullptr && presented.isMember(jss::method) &&
        !presented[jss::method].isNull();
    json::Value const* const inParams = second ? &presented[jss::method] : nullptr;
    auto const checked =
        checkMethod(method, inParams, spec ? MethodRules::Spec : MethodRules::LegacyJsonRpc);
    if (spec && !checked)
        return checked;

    if (role == Role::FORBID)
        return std::unexpected(kForbiddenRejection);
    return checked;
}

/**
 * Adds the load notice to a handler @p result that is served at
 * rpc::kApiMinimumSpecVersion or above: one more entry of the `warnings`
 * array, which shapeSpecReply() moves to the top level of the reply.
 *
 * @param result The handler result.
 */
static void
addLoadWarning(json::Value& result)
{
    rpc::injectSpecWarnings(
        result, {{.code = ::rpc::WarningCode::WarnRpcRateLimit, .field = "", .message = ""}});
}

/**
 * The HTTP status that a reply at rpc::kApiMinimumSpecVersion or above
 * reports for @p code.
 *
 * @param code The error code that the reply reports.
 * @return 404 for RpcUnknownCommand, 403 for RpcNoPermission, and for each
 *         other code the status that the error table names.
 */
static int
specHttpStatus(ErrorCodeI code)
{
    switch (code)
    {
        case RpcUnknownCommand:
            return 404;
        case RpcNoPermission:
            return 403;
        default:
            return rpc::errorCodeHttpStatus(code);
    }
}

/**
 * Shapes the result of a handler into a JSON-RPC 2.0 response object.
 *
 * Each top-level notice (`warning`, `warnings`, `deprecated`) moves to the
 * top level of the reply. An error has rpc::kJsonRpcServerError, the text of
 * the handler in `message` (`error_exception`, else `error_message`, else
 * the token) and the XRPL token, code and other members in `data`.
 * `unknownCmd` has rpc::kJsonRpcMethodNotFound and its fixed text.
 *
 * @param result The result of the handler.
 * @param request The lone request or the batch entry, where `id` is read.
 * @param journal Where an error is logged.
 * @return The reply and its HTTP status: what specHttpStatus() gives for an
 *         error with an XRPL code, else 200.
 */
[[nodiscard]] static ShapedReply
shapeSpecReply(json::Value result, json::Value const& request, beast::Journal journal)
{
    ShapedReply shaped{.body = specEnvelope(request)};

    for (auto const& name : {jss::warning, jss::warnings, jss::deprecated})
    {
        // removeMember() returns null for a name that the result does not have.
        if (json::Value notice = result.removeMember(name); !notice.isNull())
            shaped.body[name] = std::move(notice);
    }

    if (!result.isMember(jss::error))
    {
        // `result` or `error` states the outcome, so `status` is removed.
        result.removeMember(jss::status);
        shaped.body[jss::result] = std::move(result);
        return shaped;
    }

    // A const reference, because the non-const `operator[]` inserts a member.
    json::Value const& reported = result;

    JLOG(journal.debug()) << "rpcError: " << reported[jss::error] << ": "
                          << reported[jss::error_message];

    // The reply has the code of the token. The ledger_entry helpers report `invalidParams` (31)
    // with each `malformed*` token. A token that no row of the error table has gives the
    // `error_code` of the handler, where RpcUnknown is no code.
    json::Value const& reportedToken = reported[jss::error];
    auto code =
        reportedToken.isString() ? rpc::codeForToken(reportedToken.asString()) : std::nullopt;
    if (!code && reported[jss::error_code].isInt())
    {
        auto const own = static_cast<ErrorCodeI>(reported[jss::error_code].asInt());
        if (own != RpcUnknown)
            code = own;
    }

    bool const methodNotFound = code == RpcUnknownCommand;
    json::Value error(json::ValueType::Object);
    error[jss::code] = methodNotFound ? rpc::kJsonRpcMethodNotFound : rpc::kJsonRpcServerError;
    if (methodNotFound)
    {
        error[jss::message] = rpc::kJsonRpcMethodNotFoundMessage;
    }
    else if (reported.isMember(jss::error_exception))
    {
        // The `error_message` of the command stays in `data`.
        error[jss::message] = result.removeMember(jss::error_exception);
    }
    else if (reported.isMember(jss::error_message))
    {
        error[jss::message] = result.removeMember(jss::error_message);
    }
    else
    {
        error[jss::message] = reported[jss::error];
    }

    // The result becomes `data`: the token, the code of the token, and each member that the
    // envelope does not replace.
    result.removeMember(jss::status);
    if (code)
    {
        result[jss::error_code] = *code;
        shaped.status = specHttpStatus(*code);
    }
    else
    {
        result.removeMember(jss::error_code);
    }
    error[jss::data] = std::move(result);

    shaped.body[jss::error] = std::move(error);
    return shaped;
}

// VFALCO TODO Rewrite to use boost::beast::http::fields
static bool
authorized(Port const& port, std::map<std::string, std::string> const& h)
{
    if (port.user.empty() || port.password.empty())
        return true;

    auto const it = h.find("authorization");
    if ((it == h.end()) || (!it->second.starts_with("Basic ")))
        return false;
    std::string strUserPass64 = it->second.substr(6);
    strUserPass64 = trimWhitespace(strUserPass64);
    std::string const strUserPass = base64Decode(strUserPass64);
    std::string::size_type const nColon = strUserPass.find(':');
    if (nColon == std::string::npos)
        return false;
    std::string const strUser = strUserPass.substr(0, nColon);
    std::string const strPassword = strUserPass.substr(nColon + 1);
    return strUser == port.user && strPassword == port.password;
}

ServerHandler::ServerHandler(
    ServerHandlerCreator const&,
    Application& app,
    boost::asio::io_context& ioContext,
    JobQueue& jobQueue,
    NetworkOPs& networkOPs,
    resource::Manager& resourceManager,
    CollectorManager& cm)
    : app_(app)
    , resourceManager_(resourceManager)
    , journal_(app_.getJournal("Server"))
    , networkOPs_(networkOPs)
    , server_(makeServer(*this, ioContext, app_.getJournal("Server")))
    , jobQueue_(jobQueue)
{
    auto const& group(cm.group("rpc"));
    rpcRequests_ = group->makeCounter("requests");
    rpcSize_ = group->makeEvent("size");
    rpcTime_ = group->makeEvent("time");
}

ServerHandler::~ServerHandler()
{
    server_ = nullptr;
}

void
ServerHandler::setup(Setup const& setup, beast::Journal journal)
{
    setup_ = setup;
    endpoints_ = server_->ports(setup.ports);

    // fix auto ports
    for (auto& port : setup_.ports)
    {
        if (auto const it = endpoints_.find(port.name); it != endpoints_.end())
        {
            auto const endpointPort = it->second.port();
            if (port.port == 0u)
                port.port = endpointPort;

            if ((setup_.client.port == 0u) &&
                (port.protocol.contains("http") || port.protocol.contains("https")))
                setup_.client.port = endpointPort;

            if ((setup_.overlay.port() == 0u) && port.protocol.contains("peer"))
                setup_.overlay.port(endpointPort);
        }
    }
}

//------------------------------------------------------------------------------

void
ServerHandler::stop()
{
    server_->close();
    {
        std::unique_lock lock(mutex_);
        condition_.wait(lock, [this] { return stopped_; });
    }
}

//------------------------------------------------------------------------------

bool
ServerHandler::onAccept(Session& session, boost::asio::ip::tcp::endpoint endpoint)
{
    auto const& port = session.port();

    auto const c = [this, &port] {
        std::scoped_lock const lock(mutex_);
        return ++count_[port];
    }();

    if ((port.limit != 0) && c >= port.limit)
    {
        JLOG(journal_.trace()) << port.name << " is full; dropping " << endpoint;
        return false;
    }

    return true;
}

Handoff
ServerHandler::onHandoff(
    Session& session,
    std::unique_ptr<StreamType>&& bundle,
    HttpRequestType&& request,
    boost::asio::ip::tcp::endpoint const& remoteAddress)
{
    using namespace boost::beast;
    auto const& p{session.port().protocol};
    bool const isWs{
        p.contains("ws") || p.contains("ws2") || p.contains("wss") || p.contains("wss2"),
    };

    if (websocket::is_upgrade(request))
    {
        if (!isWs)
            return statusRequestResponse(request, http::status::unauthorized);

        std::shared_ptr<WSSession> ws;
        try
        {
            ws = session.websocketUpgrade();
        }
        catch (std::exception const& e)
        {
            JLOG(journal_.error()) << "Exception upgrading websocket: " << e.what() << "\n";
            return statusRequestResponse(request, http::status::internal_server_error);
        }

        auto is{std::make_shared<WSInfoSub>(networkOPs_, ws)};
        auto const beastRemoteAddress = beast::IPAddressConversion::fromAsio(remoteAddress);
        is->getConsumer() = requestInboundEndpoint(
            resourceManager_,
            beastRemoteAddress,
            requestRole(Role::GUEST, session.port(), json::Value(), beastRemoteAddress, is->user()),
            is->user(),
            is->forwardedFor());
        ws->appDefined = std::move(is);
        ws->run();

        Handoff handoff;
        handoff.moved = true;
        return handoff;
    }

    if (bundle && p.contains("peer"))
        return app_.getOverlay().onHandoff(std::move(bundle), std::move(request), remoteAddress);

    if (isWs && isStatusRequest(request))
        return statusResponse(request);

    // Otherwise pass to legacy onRequest or websocket
    return {};
}

static inline json::Output
makeOutput(Session& session)
{
    return [&](std::string_view b) { session.write(b.data(), b.size()); };
}

static std::map<std::string, std::string>
buildMap(boost::beast::http::fields const& h)
{
    std::map<std::string, std::string> c;
    for (auto const& e : h)
    {
        // key cannot be a std::string_view because it needs to be used in
        // map and along with iterators
        std::string key(e.name_string());
        std::ranges::transform(
            key, key.begin(), [](auto kc) { return std::tolower(static_cast<unsigned char>(kc)); });
        c[key] = e.value();
    }
    return c;
}

template <class ConstBufferSequence>
static std::string
buffersToString(ConstBufferSequence const& bs)
{
    using boost::asio::buffer_size;
    std::string s;
    s.reserve(buffer_size(bs));
    // Use auto&& so the right thing happens whether bs returns a copy or
    // a reference
    for (auto&& b : bs)
        s.append(static_cast<char const*>(b.data()), buffer_size(b));
    return s;
}

void
ServerHandler::onRequest(Session& session)
{
    // Make sure RPC is enabled on the port
    if (!session.port().protocol.contains("http") && !session.port().protocol.contains("https"))
    {
        httpTextReply(403, kRequestIsForbidden, makeOutput(session), app_.getJournal("RPC"));
        session.close(true);
        return;
    }

    // Check user/password authorization
    if (!authorized(session.port(), buildMap(session.request())))
    {
        httpTextReply(403, kRequestIsForbidden, makeOutput(session), app_.getJournal("RPC"));
        session.close(true);
        return;
    }

    std::shared_ptr<Session> const detachedSession = session.detach();
    auto const postResult = jobQueue_.postCoro(
        JtClientRpc, "RPC-Client", [this, detachedSession](std::shared_ptr<JobQueue::Coro> coro) {
            processSession(detachedSession, coro);
        });
    if (postResult == nullptr)
    {
        // The coroutine was rejected, probably because we're shutting down.
        httpTextReply(
            503, kServiceIsUnavailable, makeOutput(*detachedSession), app_.getJournal("RPC"));
        detachedSession->close(true);
        return;
    }
}

/**
 * Marks the `url` member of the parameters of a request as a secret of the
 * request when it holds a login, so that no log line shows the login.
 *
 * Call it for a request that is served at rpc::kApiMinimumSpecVersion or
 * above, before the first log line of the request.
 *
 * @param params The parameters. Only an object has members.
 */
static void
markUrlLogin(json::Value& params)
{
    if (!params.isObject() || !params.isMember(jss::url))
        return;

    json::Value& url = params[jss::url];
    if (url.isString() && urlHoldsLogin(url.asString()))
        json::markSecret(url, json::SecretOrigin::Request);
}

void
ServerHandler::onWSMessage(
    std::shared_ptr<WSSession> session,
    std::vector<boost::asio::const_buffer> const& buffers)
{
    json::Value jv;
    auto const size = boost::asio::buffer_size(buffers);
    if (size > rpc::tuning::kMaxRequestSize || !json::Reader{}.parse(jv, buffers) || !jv.isObject())
    {
        // The frame does not reach processSession, so it is charged here: the fee of a malformed
        // request, and at the drop threshold also the drop fee of disconnect(). The connection
        // is then closed with no reply.
        auto const is = std::static_pointer_cast<WSInfoSub>(session->appDefined);
        is->getConsumer().charge(resource::kFeeMalformedRpc);
        if (is->getConsumer().disconnect(journal_))
        {
            session->close({boost::beast::websocket::policy_error, kThresholdIsExceeded});
            return;
        }

        // The reply has only the size of the frame, clamped to json::UInt.
        json::Value jvResult(json::ValueType::Object);
        jvResult[jss::type] = jss::error;
        jvResult[jss::error] = "jsonInvalid";
        jvResult[jss::size] =
            json::UInt(std::min<std::size_t>(size, std::numeric_limits<json::UInt>::max()));
        boost::beast::multi_buffer sb;
        json::stream(jvResult, [&sb](auto const p, auto const n) {
            sb.commit(boost::asio::buffer_copy(sb.prepare(n), boost::asio::buffer(p, n)));
        });
        JLOG(journal_.trace()) << "Websocket sending '" << jvResult << "'";
        session->send(std::make_shared<StreambufWSMsg<decltype(sb)>>(std::move(sb)));
        session->complete();
        return;
    }

    // The secrets of the request are marked before its first log line.
    json::markSecretMembers(jv, json::SecretOrigin::Request);
    if (jv.isMember(jss::url) &&
        rpc::isSpecVersion(rpc::getAPIVersionNumber(jv, app_.config().betaRpcApi)))
        markUrlLogin(jv);

    JLOG(journal_.trace()) << "Websocket received '" << jv << "'";

    auto const postResult = jobQueue_.postCoro(
        JtClientWebsocket,
        "WS-Client",
        [this, session, jv = std::move(jv)](std::shared_ptr<JobQueue::Coro> const& coro) {
            auto const jr = this->processSession(session, coro, jv);
            // The client receives a key that the server generated for it.
            auto const s = to_string(jr, json::SecretPolicy::RevealReply);
            auto const n = s.length();
            boost::beast::multi_buffer sb(n);
            sb.commit(boost::asio::buffer_copy(sb.prepare(n), boost::asio::buffer(s.c_str(), n)));
            session->send(std::make_shared<StreambufWSMsg<decltype(sb)>>(std::move(sb)));
            session->complete();
        });
    if (postResult == nullptr)
    {
        // The coroutine was rejected, probably because we're shutting down.
        session->close({boost::beast::websocket::going_away, "Shutting Down"});
    }
}

void
ServerHandler::onClose(Session& session, boost::system::error_code const&)
{
    std::scoped_lock const lock(mutex_);
    --count_[session.port()];
}

void
ServerHandler::onStopped(Server&)
{
    std::scoped_lock const lock(mutex_);
    stopped_ = true;
    condition_.notify_one();
}

//------------------------------------------------------------------------------

template <class T>
void
logDuration(json::Value const& request, T const& duration, beast::Journal& journal)
{
    using namespace std::chrono_literals;
    auto const level = [&] {
        if (duration >= 10s)
            return journal.error();
        if (duration >= 1s)
            return journal.warn();
        return journal.debug();
    }();

    JLOG(level) << "RPC request processing duration = "
                << std::chrono::duration_cast<std::chrono::microseconds>(duration).count()
                << " microseconds. request = " << request;
}

/**
 * Marks a JSON-RPC 2.0 reply as the reply to a WebSocket request.
 *
 * @param reply The reply.
 * @return The reply with `type: "response"`, which tells a client that the
 *         message is not one that the server starts.
 */
[[nodiscard]] static json::Value
asWsResponse(json::Value reply)
{
    reply[jss::type] = jss::response;
    return reply;
}

/**
 * Checks the `id` and the method of one WebSocket message.
 *
 * From rpc::kApiMinimumSpecVersion the `id` is checked first, a name that is
 * null is an absent name, and an empty name is refused. Below that version
 * the `id` is not checked, a name that is null is not a string, and the
 * handler lookup gets an empty name.
 *
 * @param message The message, an object.
 * @param spec Whether the message is served at rpc::kApiMinimumSpecVersion or
 *        above.
 * @return Nothing, or the rejection.
 */
[[nodiscard]] static std::expected<void, Rejection>
checkMessage(json::Value const& message, bool spec)
{
    // The const `operator[]` gives null for an absent member.
    if (spec && !isSpecId(message[jss::id]))
    {
        return std::unexpected(
            Rejection{.code = rpc::kJsonRpcInvalidRequest, .reason = kIdIsUnusable});
    }

    auto const name = [&message, spec](json::StaticString const& member) -> json::Value const* {
        json::Value const& named = message[member];
        bool const absent = spec ? named.isNull() : !message.isMember(member);
        return absent ? nullptr : &named;
    };
    return checkMethod(
        name(jss::command),
        name(jss::method),
        spec ? MethodRules::Spec : MethodRules::LegacyWebSocket);
}

json::Value
ServerHandler::processSession(
    std::shared_ptr<WSSession> const& session,
    std::shared_ptr<JobQueue::Coro> const& coro,
    json::Value const& jv)
{
    auto const is = std::static_pointer_cast<WSInfoSub>(session->appDefined);
    if (is->getConsumer().disconnect(journal_))
    {
        session->close({boost::beast::websocket::policy_error, kThresholdIsExceeded});
        // FIX: This rpcError is not delivered since the session
        // was just closed.
        return rpcError(RpcSlowDown);
    }

    // Requests without "command" are invalid.
    json::Value jr(json::ValueType::Object);
    resource::Charge loadType = resource::kFeeReferenceRpc;
    // A version that the server does not serve is not rpc::kApiMinimumSpecVersion or above, so
    // its reply has the legacy shape.
    auto const apiVersion = rpc::getAPIVersionNumber(jv, app_.config().betaRpcApi);
    bool const spec = rpc::isSpecVersion(apiVersion);
    try
    {
        auto const checked = checkMessage(jv, spec);
        if (spec && !checked)
        {
            is->getConsumer().charge(resource::kFeeMalformedRpc);
            return asWsResponse(specError(jv, checked.error()));
        }

        if (apiVersion == rpc::kApiInvalidVersion || !checked)
        {
            jr[jss::type] = jss::response;
            jr[jss::status] = jss::error;
            jr[jss::error] = apiVersion == rpc::kApiInvalidVersion ? jss::invalid_API_version
                                                                   : jss::missingCommand;
            jr[jss::request] = jv;
            if (jv.isMember(jss::id))
                jr[jss::id] = jv[jss::id];
            if (jv.isMember(jss::jsonrpc))
                jr[jss::jsonrpc] = jv[jss::jsonrpc];
            if (jv.isMember(jss::ripplerpc))
                jr[jss::ripplerpc] = jv[jss::ripplerpc];
            if (jv.isMember(jss::api_version))
                jr[jss::api_version] = jv[jss::api_version];

            is->getConsumer().charge(resource::kFeeMalformedRpc);
            return jr;
        }

        auto const required = rpc::roleRequired(
            apiVersion,
            app_.config().betaRpcApi,
            (jv[jss::command].isString() ? jv[jss::command] : jv[jss::method]).asString());
        auto const role = requestRole(
            required,
            session->port(),
            jv,
            beast::ip::fromAsio(session->remoteEndpoint().address()),
            is->user());
        if (Role::FORBID == role)
        {
            loadType = resource::kFeeMalformedRpc;
            // From rpc::kApiMinimumSpecVersion a refused role is a rejection.
            if (spec)
            {
                is->getConsumer().charge(loadType);
                return asWsResponse(specError(jv, kForbiddenRejection));
            }
            jr[jss::result] = rpcError(RpcForbidden);
        }
        else
        {
            rpc::JsonContext context{
                {
                    .j = app_.getJournal("RPCHandler"),
                    .app = app_,
                    .loadType = loadType,
                    .netOps = app_.getOPs(),
                    .ledgerMaster = app_.getLedgerMaster(),
                    .consumer = is->getConsumer(),
                    .role = role,
                    .coro = coro,
                    .infoSub = is,
                    .apiVersion = apiVersion,
                },
                jv,
                {.user = is->user(), .forwardedFor = is->forwardedFor()},
            };

            auto const start = std::chrono::system_clock::now();
            rpc::doCommand(context, jr[jss::result]);
            auto const end = std::chrono::system_clock::now();
            logDuration(jv, end - start, journal_);
        }
    }
    catch (std::exception const& ex)
    {
        jr[jss::result] = rpc::makeError(RpcInternal);
        JLOG(journal_.error()) << "Exception while processing WS: " << ex.what() << "\n"
                               << "Input JSON: " << json::Compact{json::Value{jv}};
    }

    is->getConsumer().charge(loadType);

    // From rpc::kApiMinimumSpecVersion the reply is a JSON-RPC 2.0 response object, and the load
    // notice is an entry of `warnings`.
    if (spec)
    {
        if (is->getConsumer().warn())
            addLoadWarning(jr[jss::result]);
        return asWsResponse(shapeSpecReply(std::move(jr[jss::result]), jv, journal_).body);
    }

    if (is->getConsumer().warn())
        jr[jss::warning] = jss::load;

    // Currently we will simply unwrap errors returned by the RPC
    // API, in the future maybe we can make the responses
    // consistent.
    //
    // Regularize result. This is duplicate code.
    if (jr[jss::result].isMember(jss::error))
    {
        jr = jr[jss::result];
        jr[jss::status] = jss::error;

        jr[jss::request] = jv;
    }
    else
    {
        jr[jss::status] = jss::success;
    }

    if (jv.isMember(jss::id))
        jr[jss::id] = jv[jss::id];
    if (jv.isMember(jss::jsonrpc))
        jr[jss::jsonrpc] = jv[jss::jsonrpc];
    if (jv.isMember(jss::ripplerpc))
        jr[jss::ripplerpc] = jv[jss::ripplerpc];
    if (jv.isMember(jss::api_version))
        jr[jss::api_version] = jv[jss::api_version];

    jr[jss::type] = jss::response;
    return jr;
}

// Run as a coroutine.
void
ServerHandler::processSession(
    std::shared_ptr<Session> const& session,
    std::shared_ptr<JobQueue::Coro> coro)
{
    processRequest(
        session->port(),
        buffersToString(session->request().body().data()),
        session->remoteAddress().atPort(0),
        makeOutput(*session),
        coro,
        forwardedFor(session->request()),
        [&] -> std::string_view {
            auto const iter = session->request().find("X-User");
            if (iter != session->request().end())
                return iter->value();
            return {};
        }());

    if (beast::rfc2616::isKeepAlive(session->request()))
    {
        session->complete();
    }
    else
    {
        session->close(true);
    }
}

namespace {

/**
 * How a request names its parameters, its API version and its admin login.
 */
enum class RequestForm {
    /**
     * A request that is the whole body. `params` has the three. A request
     * that names a version of rpc::kApiMinimumSpecVersion or above names it
     * at its top level only.
     */
    Lone,
    /**
     * An entry of a `method: "batch"` body below rpc::kApiMinimumSpecVersion.
     * The entry itself is the parameter object.
     */
    LegacyEntry,
    /**
     * An entry of a `method: "batch"` body that is served at
     * rpc::kApiMinimumSpecVersion or above. `params` has the parameters and
     * the admin login when the entry has that member, else the entry itself
     * has them. The entry names its version at its top level only.
     */
    SpecEntry,
    /**
     * An entry of a body that is an array. `params` has the parameters and
     * the admin login, as in a RequestForm::Lone. The entry names its version
     * at its top level only.
     */
    ArrayEntry,
};

}  // namespace

/**
 * Returns the object in which a request presents its admin login, and its
 * API version below rpc::kApiMinimumSpecVersion, before the form of `params`
 * is checked.
 *
 * That is `params` when it is an object, or the first element of a non-empty
 * array. An entry of a `method: "batch"` body with no `params` member is
 * itself that object. A RequestForm::LegacyEntry does not present the two in
 * a `params` that is an object. Each other form gives an empty object.
 *
 * @param request The lone request or the batch entry.
 * @param form The form of @p request.
 * @return An object, or null for `params: [null]`. The result refers into
 *         @p request or to a static empty object.
 */
static json::Value const&
requestParams(json::Value const& request, RequestForm form)
{
    static json::Value const kNoParams{json::ValueType::Object};
    if (!request.isObject())
        return kNoParams;
    bool const methodBatchEntry =
        form == RequestForm::LegacyEntry || form == RequestForm::SpecEntry;
    if (methodBatchEntry && !request.isMember(jss::params))
        return request;

    auto const& params = request[jss::params];
    if (params.isArray() && params.size() > 0 && params[0u].isObjectOrNull())
        return params[0u];
    if (form != RequestForm::LegacyEntry && params.isObject())
        return params;

    return kNoParams;
}

// The result of requestParams() refers into the request, so a temporary request is refused.
static json::Value const&
requestParams(json::Value const&&, RequestForm) = delete;

/**
 * Returns the object that the handler of @p request reads.
 *
 * `params` has that object: the object itself, or an array that holds it. A
 * RequestForm::LegacyEntry is itself that object, and so is a
 * RequestForm::SpecEntry with no `params` member.
 *
 * From rpc::kApiMinimumSpecVersion an absent `params` and an empty array are
 * an empty object. Below that version `null` and an empty string are an empty
 * object too.
 *
 * @param request The lone request or the batch entry, an object.
 * @param form The form of @p request.
 * @param spec Whether the request is served at rpc::kApiMinimumSpecVersion or
 *        above.
 * @return The parameters, or the rejection of a `params` that has another
 *         form.
 */
static std::expected<json::Value, Rejection>
dispatchParams(json::Value const& request, RequestForm form, bool spec)
{
    if (form == RequestForm::LegacyEntry ||
        (form == RequestForm::SpecEntry && !request.isMember(jss::params)))
        return request;

    json::Value params = request[jss::params];
    // `operator bool` is false for null and for an empty string, array or object.
    bool const empty =
        spec ? !request.isMember(jss::params) || (params.isArray() && params.size() == 0) : !params;
    if (empty)
    {
        params = json::Value{json::ValueType::Object};
    }
    else if (params.isArray() && params.size() == 1 && params[0u].isObjectOrNull())
    {
        json::Value first = std::move(params[0u]);
        params = std::move(first);
    }
    else if (!params.isObject())
    {
        return std::unexpected(
            Rejection{.code = rpc::kJsonRpcInvalidParams, .reason = kParamsAreUnparsable});
    }
    return params;
}

/**
 * Returns whether a top-level `api_version` is one that a lone request or a
 * `method: "batch"` body can name there.
 *
 * @param named The value of the member.
 * @return True for an integer of rpc::kApiMinimumSpecVersion or above.
 */
static bool
namesSpecVersion(json::Value const& named)
{
    return (named.isUInt() || (named.isInt() && named.asInt() > 0)) &&
        named.asUInt() >= rpc::kApiMinimumSpecVersion;
}

/**
 * Returns whether a request has an `api_version` member in its `params`.
 *
 * @param request The lone request or the batch entry. An entry need not be an
 *        object.
 * @return True when `params` is an object, or an array whose first element is
 *         an object, that has the member with any value.
 */
static bool
namesVersionInParams(json::Value const& request)
{
    return requestParams(request, RequestForm::Lone).isMember(jss::api_version);
}

/**
 * Reads the API version that a JSON-RPC @p request names.
 *
 * A version of rpc::kApiMinimumSpecVersion or above is named at a top level
 * only. A RequestForm::Lone names such a version at its top level. Each
 * other RequestForm::Lone names its version in its parameters. A
 * RequestForm::SpecEntry and a RequestForm::ArrayEntry name their version at
 * their top level. A RequestForm::LegacyEntry names it in its parameters, and
 * at its top level when the parameters name no version or version 1.
 *
 * @param request The lone request or the batch entry. An entry need not be an
 *        object.
 * @param form The form of @p request.
 * @param betaEnabled Whether the server serves the beta version.
 * @return The version, rpc::kApiInvalidVersion for a version that the server
 *         does not serve, or nullopt when the request names no version. A
 *         RequestForm::LegacyEntry that names none gives
 *         rpc::kApiVersionIfUnspecified.
 * @note The result is rpc::kApiInvalidVersion also for a version of
 *       rpc::kApiMinimumSpecVersion or above that the parameters or a
 *       RequestForm::LegacyEntry name.
 */
static std::optional<unsigned>
apiVersionOf(json::Value const& request, RequestForm form, bool betaEnabled)
{
    if (form == RequestForm::SpecEntry || form == RequestForm::ArrayEntry)
    {
        if (!request.isObject() || !request.isMember(jss::api_version))
            return std::nullopt;
        return rpc::getAPIVersionNumber(request, betaEnabled);
    }

    // The const `operator[]` gives null for an absent member.
    if (form == RequestForm::Lone && namesSpecVersion(request[jss::api_version]))
        return rpc::getAPIVersionNumber(request, betaEnabled);

    auto const& params = requestParams(request, form);
    if (form == RequestForm::Lone && !params.isMember(jss::api_version))
        return std::nullopt;

    auto named = rpc::getAPIVersionNumber(params, betaEnabled);
    if (form == RequestForm::LegacyEntry && named == rpc::kApiVersionIfUnspecified)
        named = rpc::getAPIVersionNumber(request, betaEnabled);
    return named < rpc::kApiMinimumSpecVersion ? named : rpc::kApiInvalidVersion.value;
}

namespace {

/**
 * Version of the JSON-RPC reply envelope, which the `ripplerpc` request
 * parameter selects. No handler reads it.
 */
enum class RpcVersion {
    /**
     * An error is under `result`, has `error_message` and has the request
     * with its secrets masked. The HTTP status is 200.
     */
    V1,
    /**
     * An error is under `error`, has `message` and does not have the request.
     * The HTTP status is 200.
     */
    V2,
    /**
     * As V2, but the error code selects the HTTP status.
     */
    V3,
};

/**
 * The envelope of a request that has no `ripplerpc` member.
 */
constexpr RpcVersion kRpcVersionIfUnspecified = RpcVersion::V1;

}  // namespace

/**
 * Reads a `ripplerpc` value.
 *
 * @param value The text of the `ripplerpc` member.
 * @return The envelope version, or nullopt for a text that is not exactly
 *         `1.0`, `2.0` or `3.0`.
 */
[[nodiscard]] static constexpr std::optional<RpcVersion>
rpcVersion(std::string_view value) noexcept
{
    if (value == rpc::kRippleRpcVersion1)
        return RpcVersion::V1;
    if (value == rpc::kRippleRpcVersion2)
        return RpcVersion::V2;
    if (value == rpc::kRippleRpcVersion3)
        return RpcVersion::V3;
    return std::nullopt;
}

/**
 * Selects the reply envelope of a request.
 *
 * @param params The object that the handler reads.
 * @return The envelope, or the rejection for a `ripplerpc` that is not a
 *         string or that the server does not support.
 */
static std::expected<RpcVersion, Rejection>
selectEnvelope(json::Value const& params)
{
    if (!params.isMember(jss::ripplerpc))
        return kRpcVersionIfUnspecified;

    // A `ripplerpc` that is not a string reports the method-not-found code, which clients match
    // on. A string that is not supported is a bad parameter.
    auto const& ripplerpc = params[jss::ripplerpc];
    if (!ripplerpc.isString())
    {
        return std::unexpected(
            Rejection{.code = rpc::kJsonRpcMethodNotFound, .reason = kRipplerpcIsNotString});
    }
    if (auto const version = rpcVersion(ripplerpc.asString()))
        return *version;
    return std::unexpected(
        Rejection{.code = rpc::kJsonRpcInvalidParams, .reason = kRipplerpcIsNotSupported});
}

/**
 * The HTTP status the `ripplerpc: "3.0"` envelope reports for @p code.
 *
 * The codes below answer 200. Every other code answers the status that the
 * error table names.
 *
 * @param code The error code the reply reports.
 * @return The HTTP status the reply is sent with.
 */
static int
legacyHttpStatus(ErrorCodeI code)
{
    switch (code)
    {
        case RpcActMalformed:
        case RpcActNotFound:
        case RpcAlreadyMultisig:
        case RpcAlreadySingleSig:
            return 200;
        default:
            return rpc::errorCodeHttpStatus(code);
    }
}

/**
 * Shapes the result of a handler into the reply envelope of @p version.
 *
 * @param version The envelope of the reply.
 * @param result The result of the handler.
 * @param request The parameters of the request. An error in the V1 envelope
 *        has a copy of them. The `jsonrpc`, `ripplerpc` and `id` members of
 *        the reply come from them.
 * @param journal Where an error is logged.
 * @return The reply and its HTTP status. Only RpcVersion::V3 takes the
 *         status from the error code. The other versions give 200.
 */
[[nodiscard]] static ShapedReply
shapeReply(
    RpcVersion version,
    json::Value result,
    json::Value const& request,
    beast::Journal journal)
{
    ShapedReply shaped{.body = json::Value{json::ValueType::Object}};

    if (!result.isMember(jss::error))
    {
        result[jss::status] = jss::success;
        shaped.body[jss::result] = std::move(result);
    }
    else
    {
        // A const reference, because the non-const `operator[]` inserts a member.
        json::Value const& reported = result;

        JLOG(journal.debug()) << "rpcError: " << reported[jss::error] << ": "
                              << reported[jss::error_message];

        if (version == RpcVersion::V3 && reported[jss::error_code].isInt())
        {
            shaped.status =
                legacyHttpStatus(static_cast<ErrorCodeI>(reported[jss::error_code].asInt()));
        }

        result[jss::status] = jss::error;

        if (version == RpcVersion::V1)
        {
            result[jss::request] = request;
            shaped.body[jss::result] = std::move(result);
        }
        else
        {
            result[jss::code] = result[jss::error_code];
            result[jss::message] = result[jss::error_message];
            result.removeMember(jss::error_message);
            shaped.body[jss::error] = std::move(result);
        }
    }

    if (request.isMember(jss::jsonrpc))
        shaped.body[jss::jsonrpc] = request[jss::jsonrpc];
    if (request.isMember(jss::ripplerpc))
        shaped.body[jss::ripplerpc] = request[jss::ripplerpc];
    if (request.isMember(jss::id))
        shaped.body[jss::id] = request[jss::id];

    return shaped;
}

namespace {

/**
 * The rejection of an HTTP body that the server cannot read as a request.
 */
struct UnreadBody
{
    std::string_view reason;  ///< The fixed text, which the log line holds.
    std::string text;         ///< The plain text that the client receives.
};

}  // namespace

/**
 * Parses the body of an HTTP request.
 *
 * @param request The raw body.
 * @return The parsed document, which is an object with one or more members
 *         or an array, or the rejection: the body is above the size limit,
 *         does not parse, or is `{}` or `null`. For a body that does not
 *         parse, the text has the message of the parser.
 */
[[nodiscard]] static std::expected<json::Value, UnreadBody>
parseBody(std::string const& request)
{
    auto const fixed = [](std::string_view reason) {
        return std::unexpected(UnreadBody{.reason = reason, .text = std::string{reason}});
    };

    if (request.size() > rpc::tuning::kMaxRequestSize)
        return fixed(kRequestIsTooLarge);

    json::Value body;
    json::Reader reader;
    if (!reader.parse(request, body))
    {
        return std::unexpected(
            UnreadBody{
                .reason = kRequestIsNotParsable,
                .text = std::format(
                    "{}: {}", kRequestIsNotParsable, reader.getFormattedErrorMessages()),
            });
    }

    // The document is `{}` or `null`. An array is a batch, which screenBody() checks.
    if (!body && !body.isArray())
        return fixed(kRequestIsEmpty);

    return body;
}

namespace {

/**
 * The form of a request body.
 */
enum class BodyForm {
    Lone,         ///< One request, an object.
    MethodBatch,  ///< A `method: "batch"` object, with its entries in `params`.
    ArrayBatch,   ///< An array of requests, the batch form of JSON-RPC 2.0.
};

/**
 * The form of a request body, and the API version of each request in it.
 */
struct BodyShape
{
    BodyForm form = BodyForm::Lone;  ///< The form of the body.

    /**
     * The form of each request in the body.
     */
    RequestForm requestForm = RequestForm::Lone;

    /**
     * The HTTP status of the reply to a batch body: 400 for an array in which
     * no entry is an object, else 200.
     */
    int status = 200;

    /**
     * The one version of a body that is served at rpc::kApiMinimumSpecVersion
     * or above. An entry of a batch body that names no version is served at
     * it.
     */
    std::optional<unsigned> version;

    /**
     * What apiVersionOf() gives for each request, in the order of the body.
     */
    boost::container::small_vector<std::optional<unsigned>, rpc::tuning::kMaxBatchEntries> named;

    /**
     * Returns whether each reply to the body follows the JSON-RPC 2.0
     * specification.
     *
     * @return True for a body that is served at rpc::kApiMinimumSpecVersion or
     *         above, and for each body that is an array.
     */
    [[nodiscard]] bool
    spec() const
    {
        return form == BodyForm::ArrayBatch || version.has_value();
    }

    /**
     * Returns the API version that one request of the body is served at.
     *
     * @param index The position of the request in the body.
     * @return The version that the request names. A request that names none
     *         is served at the version of the body, or else at
     *         rpc::kApiVersionIfUnspecified.
     */
    [[nodiscard]] unsigned
    servedAt(unsigned index) const
    {
        return named[index].value_or(version.value_or(rpc::kApiVersionIfUnspecified));
    }
};

/**
 * The refusal of a whole request body.
 */
struct RefusedBody
{
    Rejection rejection;  ///< The code and the reason that the client receives.

    /**
     * Whether the reply is the error object of specError(), which is the
     * reply to an array and to a body that is served at
     * rpc::kApiMinimumSpecVersion or above. Each other body gets the reason as
     * plain text.
     */
    bool spec;
};

}  // namespace

/**
 * Calls markUrlLogin() for each request of a body that is served at
 * rpc::kApiMinimumSpecVersion or above.
 *
 * The parameters of a request are the request, its `params`, or the first
 * element of its `params`, so each of the three is marked.
 *
 * @param body The request body.
 * @param shape What screenBody() gives for @p body.
 */
static void
markUrlLogins(json::Value& body, BodyShape const& shape)
{
    json::Value& requests = shape.form == BodyForm::MethodBatch ? body[jss::params] : body;
    for (unsigned i = 0; i < shape.named.size(); ++i)
    {
        if (!rpc::isSpecVersion(shape.servedAt(i)))
            continue;

        json::Value& request = shape.form == BodyForm::Lone ? body : requests[i];
        markUrlLogin(request);
        if (!request.isObject() || !request.isMember(jss::params))
            continue;

        json::Value& params = request[jss::params];
        markUrlLogin(params);
        if (params.isArray() && params.size() > 0)
            markUrlLogin(params[0u]);
    }
}

/**
 * Finds the form of a request body and the API version that each request in
 * it names.
 *
 * A `method: "batch"` body is served at one version when its top level names
 * a served version of rpc::kApiMinimumSpecVersion or above. Its entries are
 * then RequestForm::SpecEntry, and an entry that has an `api_version` in its
 * `params` refuses the body. Each other such body serves each
 * RequestForm::LegacyEntry at the version of the entry.
 *
 * An array is served at one such version, which one entry or more must name,
 * and its entries are RequestForm::ArrayEntry. An entry that has an
 * `api_version` in its `params` refuses the array. An array with no object
 * entry is not refused: each entry gets its own rejection.
 *
 * A lone request has the version of its body when it names a served version
 * of rpc::kApiMinimumSpecVersion or above at its top level. It is refused
 * when it then has an `api_version` in its `params`, and when its `params`
 * names such a version and its top level names none.
 *
 * @param body The parsed body, an object or an array.
 * @param betaEnabled Whether the server serves the beta version.
 * @return The form, or the refusal of the body. The refusal of an array,
 *         and of a body whose version is known, is an error object.
 */
[[nodiscard]] static std::expected<BodyShape, RefusedBody>
screenBody(json::Value const& body, bool betaEnabled)
{
    BodyShape shape;
    bool const array = body.isArray();
    auto const refuse = [&shape](std::string_view reason) {
        return std::unexpected(
            RefusedBody{
                .rejection = {.code = rpc::kJsonRpcInvalidRequest, .reason = reason},
                .spec = shape.spec(),
            });
    };

    if (!array && (!body.isMember(jss::method) || body[jss::method] != "batch"))
    {
        auto const named = apiVersionOf(body, RequestForm::Lone, betaEnabled);
        if (named && rpc::isSpecVersion(*named))
            shape.version = named;

        // The const `operator[]` gives null for an absent member. The version reader gives a
        // version of rpc::kApiMinimumSpecVersion or above only when the server serves it.
        bool const misplaced = namesSpecVersion(body[jss::api_version])
            ? named != rpc::kApiInvalidVersion && namesVersionInParams(body)
            : rpc::getAPIVersionNumber(requestParams(body, RequestForm::Lone), betaEnabled) >=
                rpc::kApiMinimumSpecVersion;
        if (misplaced)
            return refuse(kRequestNamesVersionInParams);
        shape.named.push_back(named);
        return shape;
    }
    shape.form = array ? BodyForm::ArrayBatch : BodyForm::MethodBatch;

    if (!array && body.isMember(jss::api_version) && namesSpecVersion(body[jss::api_version]))
    {
        // The body is not served at a version, so the refusal is plain text.
        auto const named = rpc::getAPIVersionNumber(body, betaEnabled);
        if (named == rpc::kApiInvalidVersion)
            return refuse(jss::invalid_API_version.cStr());
        shape.version = named;
    }

    auto const& entries = array ? body : body[jss::params];
    if (!entries.isArray())
        return refuse(kBatchIsMalformed);

    // The count is checked before an entry is read.
    if (entries.size() == 0)
        return refuse(kRequestIsEmpty);
    if (entries.size() > rpc::tuning::kMaxBatchEntries)
        return refuse(kBatchHasTooManyEntries);

    if (array)
    {
        shape.requestForm = RequestForm::ArrayEntry;
        bool object = false;    // An entry is an object.
        bool unserved = false;  // An entry names a version that the server does not serve.
        bool other = false;     // An entry names a served version that is not the body version.
        for (auto const& entry : entries)
        {
            object = object || entry.isObject();
            if (namesVersionInParams(entry))
                return refuse(kBatchEntryNamesVersionInParams);
            auto const named = apiVersionOf(entry, shape.requestForm, betaEnabled);
            shape.named.push_back(named);
            if (!named)
                continue;

            if (named == rpc::kApiInvalidVersion)
            {
                unserved = true;
            }
            else if (!shape.version && rpc::isSpecVersion(*named))
            {
                shape.version = named;
            }
            else
            {
                other = other || named != shape.version;
            }
        }

        // No entry is a request, so each entry gets its own rejection.
        if (!object)
        {
            shape.status = 400;
            return shape;
        }

        if (!shape.version)
        {
            // An array that names only versions that the server does not serve is refused for
            // the version.
            if (unserved && !other)
            {
                return std::unexpected(
                    RefusedBody{
                        .rejection =
                            {
                                .code = rpc::kJsonRpcWrongVersion,
                                .reason = jss::invalid_API_version.cStr(),
                            },
                        .spec = true,
                    });
            }
            return refuse(kBatchRequiresSpecVersion);
        }
        if (other)
            return refuse(kBatchVersionsDiffer);
        return shape;
    }

    // In a body with one version, an entry that names a version that the server does not serve
    // gets its own rejection.
    shape.requestForm = shape.version ? RequestForm::SpecEntry : RequestForm::LegacyEntry;
    for (auto const& entry : entries)
    {
        if (shape.version && namesVersionInParams(entry))
            return refuse(kBatchEntryNamesVersionInParams);
        auto const named = apiVersionOf(entry, shape.requestForm, betaEnabled);
        if (shape.version && named && named != rpc::kApiInvalidVersion && named != shape.version)
            return refuse(kBatchVersionsDiffer);
        shape.named.push_back(named);
    }
    return shape;
}

void
ServerHandler::processRequest(
    Port const& port,
    std::string const& request,
    beast::ip::Endpoint const& remoteIPAddress,
    Output const& output,
    std::shared_ptr<JobQueue::Coro> coro,
    std::string_view const forwardedFor,
    std::string_view const user)
{
    auto const rpcJ = app_.getJournal("RPC");

    // Returns the resource entry that pays for a request that is rejected before its role is
    // read, from the login in `presented`. The required role is GUEST, because no method is read.
    auto const payerWithoutRole = [&](json::Value const& presented =
                                          json::Value{json::ValueType::Object}) {
        return requestInboundEndpoint(
            resourceManager_,
            remoteIPAddress,
            requestRole(Role::GUEST, port, presented, remoteIPAddress, user),
            user,
            forwardedFor);
    };

    auto parsed = parseBody(request);
    if (!parsed)
    {
        payerWithoutRole().charge(resource::kFeeMalformedRpc);
        // The client receives the parser's message. The log line holds only the fixed text.
        logHttpReply(rpcJ, 400, parsed.error().reason);
        writeHttpReply(400, parsed.error().text, output);
        return;
    }
    json::Value& jsonOrig = *parsed;

    // The secrets of the request are marked before its first log line.
    json::markSecretMembers(jsonOrig, json::SecretOrigin::Request);

    auto const shape = screenBody(jsonOrig, app_.config().betaRpcApi);
    if (!shape)
    {
        payerWithoutRole().charge(resource::kFeeMalformedRpc);
        writeRejection(jsonOrig, shape.error().rejection, shape.error().spec, output, rpcJ);
        return;
    }
    // From rpc::kApiMinimumSpecVersion a `url` that holds a login is a secret of its request.
    markUrlLogins(jsonOrig, *shape);
    bool const batch = shape->form != BodyForm::Lone;
    bool const spec = shape->spec();
    json::Value const& entries =
        shape->form == BodyForm::MethodBatch ? jsonOrig[jss::params] : jsonOrig;
    unsigned const size = batch ? entries.size() : 1;

    json::Value reply(batch ? json::ValueType::Array : json::ValueType::Object);
    // Only a lone request selects the status from its reply.
    int httpStatus = shape->status;
    // The first drop verdict holds for each later request of the body that has a limit, so one
    // body gets one warn line and one drop fee. Behind a secure gateway the requests of a body
    // can have the resource entry of the gateway or that of the forwarded address: a drop of
    // one entry refuses the requests of the two.
    bool dropped = false;
    auto const start(std::chrono::high_resolution_clock::now());
    for (unsigned i = 0; i < size; ++i)
    {
        json::Value const& jsonRPC = batch ? entries[i] : jsonOrig;

        unsigned const apiVersion = shape->servedAt(i);

        // Charges `payer` and answers a rejected request. A batch entry gets its error object in
        // the reply array, and a lone request gets the HTTP reply. Returns true when the loop
        // continues.
        auto const reject = [&](Rejection const& rejection, resource::Consumer& payer) {
            if (rejection.charged)
                payer.charge(resource::kFeeMalformedRpc);
            if (batch)
            {
                reply.append(
                    spec ? specError(jsonRPC, rejection) : rejectedEntry(jsonRPC, rejection));
                return true;
            }
            writeRejection(jsonRPC, rejection, spec, output, rpcJ);
            return false;
        };

        // Only an entry of a batch can be a non-object, because a lone request is checked before
        // the loop. In a body with the JSON-RPC 2.0 envelope it is an invalid request. In each
        // other body the entry has no members, so its copy goes under `request`.
        if (!jsonRPC.isObject())
        {
            // The entry has no login.
            payerWithoutRole().charge(resource::kFeeMalformedRpc);
            if (spec)
            {
                reply.append(specError(
                    jsonRPC, {.code = rpc::kJsonRpcInvalidRequest, .reason = kRequestIsNotObject}));
            }
            else
            {
                reply.append(rejectedEntry(
                    jsonRPC,
                    {
                        .code = rpc::kJsonRpcMethodNotFound,
                        .reason = rpc::kJsonRpcMethodNotFoundMessage.cStr(),
                        .underRequest = true,
                    }));
            }
            continue;
        }

        // A request presents its admin login with its parameters.
        json::Value const& presented = requestParams(jsonRPC, shape->requestForm);

        if (apiVersion == rpc::kApiInvalidVersion)
        {
            auto payer = payerWithoutRole(presented);
            if (!reject(
                    {
                        .code = rpc::kJsonRpcWrongVersion,
                        .reason = jss::invalid_API_version.cStr(),
                        .underRequest = true,
                    },
                    payer))
            {
                return;
            }
            continue;
        }

        /* ------------------------------------------------------------------ */
        // The const `operator[]` gives null for an absent member.
        json::Value const& method = jsonRPC[jss::method];
        std::string const strMethod = method.isString() ? method.asString() : std::string{};

        auto required = Role::FORBID;
        if (method.isString())
            required = rpc::roleRequired(apiVersion, app_.config().betaRpcApi, strMethod);

        auto const role = requestRole(required, port, presented, remoteIPAddress, user);

        auto usage =
            requestInboundEndpoint(resourceManager_, remoteIPAddress, role, user, forwardedFor);

        // disconnect() charges the drop fee, so the rejection has no other charge.
        if (!isUnlimited(role) && !dropped)
            dropped = usage.disconnect(journal_);
        if (!isUnlimited(role) && dropped)
        {
            if (!reject(
                    {
                        .code = rpc::kJsonRpcServerOverloaded,
                        .reason = kServerIsOverloaded,
                        .status = 503,
                        .charged = false,
                    },
                    usage))
            {
                return;
            }
            continue;
        }

        if (auto const checked = checkRequest(jsonRPC, presented, role, spec); !checked)
        {
            if (!reject(checked.error(), usage))
                return;
            continue;
        }

        auto dispatched = dispatchParams(jsonRPC, shape->requestForm, spec);
        if (!dispatched)
        {
            if (!reject(dispatched.error(), usage))
                return;
            continue;
        }
        json::Value& params = *dispatched;

        // A reply with the JSON-RPC 2.0 envelope has no `ripplerpc` envelope, so the member is
        // not read.
        std::optional<RpcVersion> envelope;
        if (!spec)
        {
            auto const selected = selectEnvelope(params);
            if (!selected)
            {
                if (!reject(selected.error(), usage))
                    return;
                continue;
            }
            envelope = *selected;
        }

        // `forwardedFor` and `user` come from the HTTP headers, so they are the same for every
        // entry. Only an entry whose role is IDENTIFIED or PROXY passes them to its handler.
        bool const identified = role == Role::IDENTIFIED || role == Role::PROXY;
        std::string_view const entryForwardedFor = identified ? forwardedFor : std::string_view{};
        std::string_view const entryUser = identified ? user : std::string_view{};

        JLOG(journal_.debug()) << "Query: " << rpc::loggableCommandName(strMethod) << params;

        // Provide the JSON-RPC method as the field "command" in the request.
        params[jss::command] = strMethod;
        JLOG(journal_.trace()) << "doRpcCommand:" << rpc::loggableCommandName(strMethod) << ":"
                               << params;

        resource::Charge loadType = resource::kFeeReferenceRpc;

        rpc::JsonContext context{
            {
                .j = journal_,
                .app = app_,
                .loadType = loadType,
                .netOps = networkOPs_,
                .ledgerMaster = app_.getLedgerMaster(),
                .consumer = usage,
                .role = role,
                .coro = coro,
                .infoSub = InfoSub::pointer(),
                .apiVersion = apiVersion,
            },
            params,
            {.user = entryUser, .forwardedFor = entryForwardedFor},
        };
        json::Value result;

        auto const start = std::chrono::system_clock::now();

        try
        {
            rpc::doCommand(context, result);
        }
        catch (std::exception const& ex)
        {
            result = rpc::makeError(RpcInternal);
            JLOG(journal_.error())
                << "Internal error : " << ex.what()
                << " when processing request: " << json::Compact{json::Value{params}};
        }

        auto const end = std::chrono::system_clock::now();

        logDuration(params, end - start, journal_);

        usage.charge(loadType);
        if (usage.warn())
        {
            // With the JSON-RPC 2.0 envelope the load notice is an entry of `warnings`, so that
            // the `warning` of a command stays.
            if (spec)
            {
                addLoadWarning(result);
            }
            else
            {
                result[jss::warning] = jss::load;
            }
        }

        auto shaped = envelope ? shapeReply(*envelope, std::move(result), params, journal_)
                               : shapeSpecReply(std::move(result), jsonRPC, journal_);
        if (batch)
        {
            reply.append(std::move(shaped.body));
        }
        else
        {
            reply = std::move(shaped.body);
            httpStatus = shaped.status;
        }

        // The JSON-RPC 2.0 envelope has a fixed shape, so a `result` member of a handler result
        // stays where it is.
        if (!spec && reply.isMember(jss::result) && reply[jss::result].isMember(jss::result))
        {
            reply = reply[jss::result];
            if (reply.isMember(jss::status))
            {
                reply[jss::result][jss::status] = reply[jss::status];
                reply.removeMember(jss::status);
            }
        }
    }

    JLOG(journal_.debug()) << "Reply: " << reply;

    // The reported size excludes the end of line after the reply.
    auto const replySize = httpJsonReply(httpStatus, reply, output, rpcJ);

    rpcTime_.notify(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::high_resolution_clock::now() - start));
    ++rpcRequests_;
    rpcSize_.notify(beast::insight::Event::value_type{replySize});
}

//------------------------------------------------------------------------------

/*  This response is used with load balancing.
    If the server is overloaded, status 500 is reported. Otherwise status 200
    is reported, meaning the server can accept more connections.
*/
Handoff
ServerHandler::statusResponse(HttpRequestType const& request) const
{
    using namespace boost::beast::http;
    Handoff handoff;
    response<string_body> msg;
    std::string reason;
    if (app_.serverOkay(reason))
    {
        msg.result(boost::beast::http::status::ok);
        msg.body() = "<!DOCTYPE html><html><head><title>Test page for " + systemName() +
            "</title></head><body><h1>Test</h1><p>This page shows " + systemName() +
            " http(s) connectivity is working.</p></body></html>";
    }
    else
    {
        msg.result(boost::beast::http::status::internal_server_error);
        msg.body() = "<HTML><BODY>Server cannot accept clients: " + reason + "</BODY></HTML>";
    }
    msg.version(request.version());
    msg.insert("Server", build_info::getFullVersionString());
    msg.insert("Content-Type", "text/html");
    msg.insert("Connection", "close");
    msg.prepare_payload();
    handoff.response = std::make_shared<SimpleWriter>(msg);
    return handoff;
}

//------------------------------------------------------------------------------

void
ServerHandler::Setup::makeContexts()
{
    for (auto& p : ports)
    {
        if (p.secure())
        {
            if (p.sslKey.empty() && p.sslCert.empty() && p.sslChain.empty())
            {
                p.context = makeSslContext(p.sslCiphers);
            }
            else
            {
                p.context = makeSslContextAuthed(p.sslKey, p.sslCert, p.sslChain, p.sslCiphers);
            }
        }
        else
        {
            p.context =
                std::make_shared<boost::asio::ssl::context>(boost::asio::ssl::context::sslv23);
        }
    }
}

static Port
toPort(ParsedPort const& parsed, std::ostream& log)
{
    Port p;
    p.name = parsed.name;

    if (!parsed.ip)
    {
        log << "Missing 'ip' in [" << p.name << "]";
        Throw<std::exception>();
    }
    p.ip = *parsed.ip;

    if (!parsed.port)
    {
        log << "Missing 'port' in [" << p.name << "]";
        Throw<std::exception>();
    }
    p.port = *parsed.port;

    if (parsed.protocol.empty())
    {
        log << "Missing 'protocol' in [" << p.name << "]";
        Throw<std::exception>();
    }
    p.protocol = parsed.protocol;

    p.user = parsed.user;
    p.password = parsed.password;
    p.adminUser = parsed.adminUser;
    p.adminPassword = parsed.adminPassword;
    p.sslKey = parsed.sslKey;
    p.sslCert = parsed.sslCert;
    p.sslChain = parsed.sslChain;
    p.sslCiphers = parsed.sslCiphers;
    p.pmdOptions = parsed.pmdOptions;
    p.wsQueueLimit = parsed.wsQueueLimit;
    p.limit = parsed.limit;
    p.adminNetsV4 = parsed.adminNetsV4;
    p.adminNetsV6 = parsed.adminNetsV6;
    p.secureGatewayNetsV4 = parsed.secureGatewayNetsV4;
    p.secureGatewayNetsV6 = parsed.secureGatewayNetsV6;

    return p;
}

static std::vector<Port>
parsePorts(Config const& config, std::ostream& log)
{
    std::vector<Port> result;

    if (!config.exists(Sections::kServer))
    {
        log << "Required section [server] is missing";
        Throw<std::exception>();
    }

    ParsedPort common;
    parsePort(common, config[Sections::kServer], log);

    auto const& names = config.section(Sections::kServer).values();
    result.reserve(names.size());
    for (auto const& name : names)
    {
        if (!config.exists(name))
        {
            log << "Missing section: [" << name << "]";
            Throw<std::exception>();
        }

        // grpc ports are parsed by GRPCServer class. Do not validate
        // grpc port information in this file.
        if (name == Sections::kPortGrpc)
            continue;

        ParsedPort parsed = common;
        parsePort(parsed, config[name], log);
        result.push_back(toPort(parsed, log));
    }

    if (config.standalone())
    {
        auto it = result.begin();

        while (it != result.end())
        {
            auto& p = it->protocol;

            // Remove the peer protocol, and if that would
            // leave the port empty, remove the port as well
            if ((p.erase("peer") != 0u) && p.empty())
            {
                it = result.erase(it);
            }
            else
            {
                ++it;
            }
        }
    }
    else
    {
        auto const count = std::ranges::count_if(
            result, [](Port const& p) { return p.protocol.contains("peer"); });

        if (count > 1)
        {
            log << "Error: More than one peer protocol configured in [server]";
            Throw<std::exception>();
        }

        if (count == 0)
            log << "Warning: No peer protocol configured";
    }

    return result;
}

// Fill out the client portion of the Setup
static void
setupClient(ServerHandler::Setup& setup)
{
    decltype(setup.ports)::const_iterator iter;
    for (iter = setup.ports.cbegin(); iter != setup.ports.cend(); ++iter)
    {
        if (iter->protocol.contains("http") || iter->protocol.contains("https"))
            break;
    }
    if (iter == setup.ports.cend())
        return;
    setup.client.secure = iter->protocol.contains("https");
    if (beast::ip::isUnspecified(iter->ip))
    {
        // VFALCO HACK! to make localhost work
        setup.client.ip = iter->ip.is_v6() ? "::1" : "127.0.0.1";
    }
    else
    {
        setup.client.ip = iter->ip.to_string();
    }
    setup.client.port = iter->port;
    setup.client.user = iter->user;
    setup.client.password = iter->password;
    setup.client.adminUser = iter->adminUser;
    setup.client.adminPassword = iter->adminPassword;
}

// Fill out the overlay portion of the Setup
static void
setupOverlay(ServerHandler::Setup& setup)
{
    auto const iter = std::ranges::find_if(
        setup.ports, [](Port const& port) { return port.protocol.contains("peer"); });
    if (iter == setup.ports.cend())
    {
        setup.overlay = {};
        return;
    }
    setup.overlay = {iter->ip, iter->port};
}

ServerHandler::Setup
setupServerHandler(Config const& config, std::ostream& log)
{
    ServerHandler::Setup setup;
    setup.ports = parsePorts(config, log);

    setupClient(setup);
    setupOverlay(setup);

    return setup;
}

std::unique_ptr<ServerHandler>
makeServerHandler(
    Application& app,
    boost::asio::io_context& ioContext,
    JobQueue& jobQueue,
    NetworkOPs& networkOPs,
    resource::Manager& resourceManager,
    CollectorManager& cm)
{
    return std::make_unique<ServerHandler>(
        ServerHandler::ServerHandlerCreator(),
        app,
        ioContext,
        jobQueue,
        networkOPs,
        resourceManager,
        cm);
}

}  // namespace xrpl
