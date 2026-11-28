#include <test/jtx/Account.h>
#include <test/jtx/Env.h>
#include <test/jtx/HandlerContext.h>
#include <test/jtx/JTx.h>
#include <test/jtx/NetworkOPsStub.h>
#include <test/jtx/amount.h>
#include <test/jtx/noop.h>
#include <test/jtx/pay.h>

#include <xrpld/app/misc/Transaction.h>
#include <xrpld/rpc/Role.h>
#include <xrpld/rpc/handlers/Handlers.h>

#include <xrpl/basics/strHex.h>
#include <xrpl/beast/unit_test/suite.h>
#include <xrpl/json/json_value.h>
#include <xrpl/json/to_string.h>
#include <xrpl/protocol/ErrorCodes.h>
#include <xrpl/protocol/Seed.h>
#include <xrpl/protocol/jss.h>
#include <xrpl/server/NetworkOPs.h>

#include <memory>
#include <stdexcept>

namespace xrpl::test {

class Submit_test : public beast::unit_test::Suite
{
public:
    void
    testFailHardValidation()
    {
        testcase("fail_hard parameter validation");
        using namespace jtx;
        Env env(*this);
        Account const alice{"alice"};
        Account const bob{"bob"};
        env.fund(XRP(10000), alice, bob);
        env.close();

        // Lambda to test invalid fail_hard parameter types
        auto const testInvalidFailHard = [&](auto const& param) {
            // Test with tx_blob path
            {
                JTx const jt = env.jt(pay(alice, bob, XRP(1)));
                auto const txBlob = strHex(jt.stx->getSerializer().slice());

                json::Value params;
                params[jss::tx_blob] = txBlob;
                params[jss::fail_hard] = param;
                auto const jrr = env.rpc("json", "submit", to_string(params))[jss::result];
                BEAST_EXPECT(jrr[jss::error] == "invalidParams");
                BEAST_EXPECT(jrr[jss::error_code] == RpcInvalidParams);
                BEAST_EXPECT(jrr[jss::error_message] == "Invalid field 'fail_hard', not boolean.");
            }

            // Test with tx_json path (deprecated signing)
            {
                json::Value params;
                params[jss::secret] = toBase58(generateSeed("alice"));
                params[jss::tx_json] = pay("alice", "bob", XRP(1));
                params[jss::fail_hard] = param;
                auto const jrr = env.rpc("json", "submit", to_string(params))[jss::result];
                BEAST_EXPECT(jrr[jss::error] == "invalidParams");
                BEAST_EXPECT(jrr[jss::error_code] == RpcInvalidParams);
                BEAST_EXPECT(jrr[jss::error_message] == "Invalid field 'fail_hard', not boolean.");
            }
        };

        // Test all invalid types
        testInvalidFailHard("true");
        testInvalidFailHard("yes");
        testInvalidFailHard(1);
        testInvalidFailHard(0);
        testInvalidFailHard(1.5);
        testInvalidFailHard(json::Value(json::ValueType::Object));
        testInvalidFailHard(json::Value(json::ValueType::Array));

        // Valid boolean values should work (not return invalidParams)
        {
            JTx const jt = env.jt(pay(alice, bob, XRP(1)));
            auto const txBlob = strHex(jt.stx->getSerializer().slice());

            json::Value params;
            params[jss::tx_blob] = txBlob;
            params[jss::fail_hard] = true;
            auto const jrr = env.rpc("json", "submit", to_string(params))[jss::result];
            BEAST_EXPECT(!jrr.isMember(jss::error) || jrr[jss::error] != "invalidParams");
        }
        {
            JTx const jt = env.jt(pay(alice, bob, XRP(1)));
            auto const txBlob = strHex(jt.stx->getSerializer().slice());

            json::Value params;
            params[jss::tx_blob] = txBlob;
            params[jss::fail_hard] = false;
            auto const jrr = env.rpc("json", "submit", to_string(params))[jss::result];
            BEAST_EXPECT(!jrr.isMember(jss::error) || jrr[jss::error] != "invalidParams");
        }
    }

    void
    testProcessingExceptionIsReported()
    {
        testcase("An exception from processTransaction is reported");
        using namespace jtx;
        Env env{*this};

        struct ThrowingNetworkOPs : NetworkOPsStub
        {
            void
            processTransaction(std::shared_ptr<Transaction>&, bool, bool, FailHard) override
            {
                throw std::runtime_error("processTransaction failed");
            }
        };

        auto const submitThrough = [&env](NetworkOPs& netOps, unsigned apiVersion) {
            HandlerContext call{env, Role::USER, netOps, env.journal};
            call.context.apiVersion = apiVersion;
            auto const jt = env.jt(noop(env.master));
            call.context.params[jss::tx_blob] = strHex(jt.stx->getSerializer().slice());
            return doSubmit(call.context);
        };

        ThrowingNetworkOPs throwing;
        for (auto const apiVersion : {1u, 2u, 3u})
        {
            auto const result = submitThrough(throwing, apiVersion);
            BEAST_EXPECTS(result[jss::error] == "internalSubmit", to_string(result));
            BEAST_EXPECTS(
                result[jss::error_exception] == "processTransaction failed", to_string(result));
            if (apiVersion < 3u)
            {
                // The reply has the token and the text of the exception only.
                BEAST_EXPECTS(result.size() == 2, to_string(result));
            }
            else
            {
                BEAST_EXPECTS(result[jss::error_code] == RpcInternalSubmit, to_string(result));
                BEAST_EXPECTS(
                    result[jss::error_message] == "Internal error during submit.",
                    to_string(result));
            }
        }

        // The same request has no error with a stub that does not throw, which shows that the
        // error comes from the exception.
        NetworkOPsStub quiet;
        auto const other = submitThrough(quiet, 1u);
        BEAST_EXPECTS(!other.isMember(jss::error), to_string(other));
    }

    void
    run() override
    {
        testFailHardValidation();
        testProcessingExceptionIsReported();
    }
};

BEAST_DEFINE_TESTSUITE(Submit, rpc, xrpl);

}  // namespace xrpl::test
