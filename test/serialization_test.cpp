#include <doctest.h>
#include "serialization.hpp"

using namespace std;
using namespace nplex;
using namespace nplex::msgs;

TEST_CASE("create_pong_msg")
{
    auto buf = create_pong_msg(1024, "abcde");
    auto verifier = fb::Verifier(buf.data(), buf.size());
    auto msg = fb::GetRoot<Message>(buf.data());

    REQUIRE(verifier.VerifyBuffer<Message>(nullptr));
    CHECK(msg->content_type() == MsgContent::PONG);

    auto resp = msg->content_as_PONG();
    REQUIRE(resp != nullptr);

    CHECK(resp->cid() == 1024);
    CHECK(resp->payload()->str() == "abcde");
}

TEST_CASE("create_login_response")
{
    auto buf = create_login_response(66666, 1024, LoginCode::INVALID_CREDENTIALS);
    auto verifier = fb::Verifier(buf.data(), buf.size());
    auto msg = fb::GetRoot<Message>(buf.data());

    REQUIRE(verifier.VerifyBuffer<Message>(nullptr));
    CHECK(msg->content_type() == MsgContent::LOGIN_RESPONSE);

    auto resp = msg->content_as_LOGIN_RESPONSE();
    REQUIRE(resp != nullptr);

    CHECK(resp->seq() == 66666);
    CHECK(resp->cid() == 1024);
    CHECK(resp->code() == LoginCode::INVALID_CREDENTIALS);
    CHECK(resp->rev0() == 0);
    CHECK(resp->crev() == 0);
    CHECK(resp->can_force() == false);
    CHECK(resp->can_monitor() == false);
    CHECK(resp->keepalive() == 0);
    CHECK(resp->permissions() == nullptr);
}

TEST_CASE("create_keepalive_push")
{
    auto buf = create_keepalive_msg(66666, 1024);
    auto verifier = fb::Verifier(buf.data(), buf.size());
    auto msg = fb::GetRoot<Message>(buf.data());

    REQUIRE(verifier.VerifyBuffer<Message>(nullptr));
    CHECK(msg->content_type() == MsgContent::KEEPALIVE);

    auto push = msg->content_as_KEEPALIVE();
    REQUIRE(push != nullptr);

    CHECK(push->seq() == 66666);
    CHECK(push->crev() == 1024);
}

TEST_CASE("create_submit_response")
{
    auto buf = create_submit_response(66666, 1024, 10042, msgs::SubmitCode::ACCEPTED, 10045);
    auto verifier = fb::Verifier(buf.data(), buf.size());
    auto msg = fb::GetRoot<Message>(buf.data());

    REQUIRE(verifier.VerifyBuffer<Message>(nullptr));
    CHECK(msg->content_type() == MsgContent::SUBMIT_RESPONSE);

    auto resp = msg->content_as_SUBMIT_RESPONSE();
    REQUIRE(resp != nullptr);

    CHECK(resp->seq() == 66666);
    CHECK(resp->cid() == 1024);
    CHECK(resp->crev() == 10042);
    CHECK(resp->code() == msgs::SubmitCode::ACCEPTED);
    CHECK(resp->erev() == 10045);
}

TEST_CASE("create_snapshot_response_reject")
{
    auto buf = create_snapshot_response_reject(66666, 1024, 10042, 512);
    auto verifier = fb::Verifier(buf.data(), buf.size());
    auto msg = fb::GetRoot<Message>(buf.data());

    REQUIRE(verifier.VerifyBuffer<Message>(nullptr));
    CHECK(msg->content_type() == MsgContent::SNAPSHOT_RESPONSE);

    auto resp = msg->content_as_SNAPSHOT_RESPONSE();
    REQUIRE(resp != nullptr);

    CHECK(resp->seq() == 66666);
    CHECK(resp->cid() == 1024);
    CHECK(resp->crev() == 10042);
    CHECK(resp->rev0() == 512);
    CHECK(resp->accepted() == false);
    CHECK(resp->snapshot() == nullptr);
}

TEST_CASE("create_updates_response")
{
    auto buf = create_updates_response(66666, 1024, 10042, 512, true);
    auto verifier = fb::Verifier(buf.data(), buf.size());
    auto msg = fb::GetRoot<Message>(buf.data());

    REQUIRE(verifier.VerifyBuffer<Message>(nullptr));
    CHECK(msg->content_type() == MsgContent::UPDATES_RESPONSE);

    auto resp = msg->content_as_UPDATES_RESPONSE(); 
    REQUIRE(resp != nullptr);

    CHECK(resp->seq() == 66666);
    CHECK(resp->cid() == 1024);
    CHECK(resp->crev() == 10042);
    CHECK(resp->rev0() == 512);
    CHECK(resp->accepted() == true);
}
