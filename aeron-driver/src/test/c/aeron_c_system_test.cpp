/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <functional>
#include <chrono>
#include <cstdio>
#include <cstdlib>

#include <gtest/gtest.h>
#include <gmock/gmock.h>

#include "aeron_test_base.h"

extern "C"
{
#include "aeron_counters.h"
#include "aeron_image.h"
#include "agent/aeron_driver_agent.h"
#include "aeron_driver_context.h"
}

#define PUB_URI "aeron:udp?endpoint=localhost:24325"
#define STREAM_ID (117)

using testing::_;
using testing::HasSubstr;

class CSystemTest : public CSystemTestBase, public testing::TestWithParam<std::tuple<const char *>>
{
protected:
    CSystemTest() : CSystemTestBase(
        std::vector<std::pair<std::string, std::string>>
            {
                { AERON_RECEIVER_IO_VECTOR_CAPACITY_ENV_VAR, "17" },
                { AERON_SENDER_IO_VECTOR_CAPACITY_ENV_VAR, "17" },
                { AERON_NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND_ENV_VAR, "17" }
            })
    {
    }
};

INSTANTIATE_TEST_SUITE_P(
    CSystemTestWithParams,
    CSystemTest,
    testing::Values(std::make_tuple(PUB_URI), std::make_tuple(AERON_IPC_CHANNEL)));

static int64_t set_reserved_value(void *clientd, uint8_t *buffer, size_t frame_length)
{
    return *(int64_t *)clientd;
}

static int64_t subscription_registration_id(aeron_subscription_t *subscription)
{
    aeron_subscription_constants_t constants;
    aeron_subscription_constants(subscription, &constants);
    return constants.registration_id;
}

TEST_F(CSystemTest, shouldSpinUpDriverAndConnectSuccessfully)
{
    aeron_context_t *context;
    aeron_t *aeron;

    ASSERT_EQ(aeron_context_init(&context), 0);
    ASSERT_EQ(aeron_init(&aeron, context), 0);

    ASSERT_EQ(aeron_start(aeron), 0);

    aeron_close(aeron);
    aeron_context_close(context);
}

TEST_F(CSystemTest, shouldReallocateBindingsClientd)
{
    aeron_driver_context_t *context = nullptr;
    aeron_driver_t *driver = nullptr;
    char aeron_dir[AERON_MAX_PATH] = { 0 };
    const char *name0 = "name0";
    int val0 = 10;
    const char *name1 = "name1";
    int val1 = 11;

    aeron_temp_filename(aeron_dir, sizeof(aeron_dir));

    aeron_env_set("AERON_UDP_CHANNEL_INCOMING_INTERCEPTORS", "loss");

    ASSERT_EQ(aeron_driver_context_init(&context), 0);

    aeron_driver_context_set_dir(context, aeron_dir);
    aeron_driver_context_set_dir_delete_on_shutdown(context, true);

    ASSERT_EQ(2U, context->num_bindings_clientd_entries);

    context->bindings_clientd_entries[0].name = name0;
    context->bindings_clientd_entries[0].clientd = &val0;
    context->bindings_clientd_entries[1].name = name1;
    context->bindings_clientd_entries[1].clientd = &val1;

    aeron_driver_agent_logging_events_init("FRAME_IN", "");
    aeron_driver_agent_init_logging_events_interceptors(context);

    ASSERT_EQ(0, aeron_driver_init(&driver, context)) << aeron_errmsg();

    ASSERT_EQ(4U, context->num_bindings_clientd_entries);

    ASSERT_STREQ(name0, context->bindings_clientd_entries[0].name);
    ASSERT_EQ((void *)&val0, context->bindings_clientd_entries[0].clientd);
    ASSERT_STREQ(name1, context->bindings_clientd_entries[1].name);
    ASSERT_EQ((void *)&val1, context->bindings_clientd_entries[1].clientd);

    aeron_driver_close(driver);
    aeron_driver_context_close(context);
}

TEST_P(CSystemTest, shouldAddAndClosePublication)
{
    std::atomic<bool> publicationClosedFlag(false);
    aeron_async_add_publication_t *async = nullptr;
    aeron_publication_constants_t publication_constants;

    aeron_async_add_subscription_t *asyncSub = nullptr;

    ASSERT_TRUE(connect());

    ASSERT_EQ(aeron_async_add_subscription(
        &asyncSub, m_aeron, std::get<0>(GetParam()), STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);
    aeron_subscription_t *subscription = awaitSubscriptionOrError(asyncSub);
    ASSERT_TRUE(subscription) << aeron_errmsg();

    ASSERT_EQ(aeron_async_add_publication(&async, m_aeron, std::get<0>(GetParam()), STREAM_ID), 0);
    std::int64_t registration_id = aeron_async_add_publication_get_registration_id(async);

    aeron_publication_t *publication = awaitPublicationOrError(async);
    ASSERT_TRUE(publication) << aeron_errmsg();

    ASSERT_EQ(0, aeron_publication_constants(publication, &publication_constants)) << aeron_errmsg();
    ASSERT_EQ(registration_id, publication_constants.registration_id);

    while (!aeron_publication_is_connected(publication))
    {
        std::this_thread::yield();
    }

    const auto countersReader = aeron_counters_reader(m_aeron);
    const int32_t pubPosCounterId = aeron_counters_reader_find_by_type_id_and_registration_id(
        countersReader, AERON_COUNTER_PUBLISHER_POSITION_TYPE_ID, registration_id);
    ASSERT_NE(AERON_NULL_COUNTER_ID, pubPosCounterId);
    int counterState;
    ASSERT_EQ(0, aeron_counters_reader_counter_state(countersReader, pubPosCounterId, &counterState));
    ASSERT_EQ(AERON_COUNTER_RECORD_ALLOCATED, counterState);

    ASSERT_EQ(0, aeron_publication_close(publication, setFlagOnClose, &publicationClosedFlag));
    ASSERT_TRUE(aeron_publication_is_closed(publication));

    while (!publicationClosedFlag)
    {
        std::this_thread::yield();
    }

    do
    {
        ASSERT_EQ(0, aeron_counters_reader_counter_state(countersReader, pubPosCounterId, &counterState));
        std::this_thread::yield();
    }
    while (AERON_COUNTER_RECORD_RECLAIMED != counterState);

    ASSERT_EQ(0, aeron_subscription_close(subscription, nullptr, nullptr));
}

TEST_P(CSystemTest, shouldNotifyOnPublicationCreated)
{
    std::atomic<int64_t> notifiedRegistrationId(-1);
    aeron_async_add_publication_t *async = nullptr;
    aeron_publication_constants_t publication_constants;

    ASSERT_EQ(0, aeron_context_init(&m_context));

    auto on_publication_callback = [](
        void *clientd,
        const char *channel,
        int32_t stream_id,
        int32_t session_id,
        int64_t correlation_id)
    {
        EXPECT_STREQ(std::get<0>(GetParam()), channel);
        EXPECT_EQ(STREAM_ID, stream_id);
        auto registrationId = static_cast<std::atomic<int64_t>*>(clientd);
        registrationId->store(correlation_id);
    };

    ASSERT_EQ(0, aeron_context_set_on_new_publication(m_context, on_publication_callback, &notifiedRegistrationId));

    ASSERT_EQ(0, aeron_init(&m_aeron, m_context));
    ASSERT_EQ(0, aeron_start(m_aeron));

    ASSERT_EQ(aeron_async_add_publication(&async, m_aeron, std::get<0>(GetParam()), STREAM_ID), 0);
    std::int64_t registration_id = aeron_async_add_publication_get_registration_id(async);

    // await callback notification
    while (notifiedRegistrationId < 0)
    {
        std::this_thread::yield();
    }
    EXPECT_EQ(registration_id, notifiedRegistrationId);

    aeron_publication_t *publication;
    EXPECT_EQ(1, aeron_async_add_publication_poll(&publication, async));
    EXPECT_TRUE(publication) << aeron_errmsg();

    EXPECT_EQ(0, aeron_publication_constants(publication, &publication_constants)) << aeron_errmsg();
    EXPECT_EQ(registration_id, publication_constants.registration_id);

    EXPECT_EQ(0, aeron_publication_close(publication, nullptr, nullptr));
}

TEST_P(CSystemTest, shouldAddAndCloseExclusivePublication)
{
    std::atomic<bool> publicationClosedFlag(false);
    aeron_async_add_exclusive_publication_t *async = nullptr;
    aeron_publication_constants_t publication_constants;
    aeron_async_add_subscription_t *asyncSub = nullptr;

    ASSERT_TRUE(connect());

    ASSERT_EQ(aeron_async_add_subscription(
        &asyncSub, m_aeron, std::get<0>(GetParam()), STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);
    aeron_subscription_t *subscription = awaitSubscriptionOrError(asyncSub);
    ASSERT_TRUE(subscription) << aeron_errmsg();

    ASSERT_EQ(aeron_async_add_exclusive_publication(&async, m_aeron, std::get<0>(GetParam()), STREAM_ID), 0);
    std::int64_t registration_id = aeron_async_add_exclusive_publication_get_registration_id(async);

    aeron_exclusive_publication_t *publication = awaitExclusivePublicationOrError(async);
    ASSERT_TRUE(publication) << aeron_errmsg();
    ASSERT_EQ(0, aeron_exclusive_publication_constants(publication, &publication_constants));
    ASSERT_EQ(registration_id, publication_constants.registration_id);

    while (!aeron_exclusive_publication_is_connected(publication))
    {
        std::this_thread::yield();
    }

    const auto countersReader = aeron_counters_reader(m_aeron);
    const int32_t pubPosCounterId = aeron_counters_reader_find_by_type_id_and_registration_id(
        countersReader, AERON_COUNTER_PUBLISHER_POSITION_TYPE_ID, registration_id);
    ASSERT_NE(AERON_NULL_COUNTER_ID, pubPosCounterId);
    int counterState;
    ASSERT_EQ(0, aeron_counters_reader_counter_state(countersReader, pubPosCounterId, &counterState));
    ASSERT_EQ(AERON_COUNTER_RECORD_ALLOCATED, counterState);

    ASSERT_EQ(0, aeron_exclusive_publication_close(publication, setFlagOnClose, &publicationClosedFlag));
    ASSERT_TRUE(aeron_exclusive_publication_is_closed(publication));

    while (!publicationClosedFlag)
    {
        std::this_thread::yield();
    }

    do
    {
        ASSERT_EQ(0, aeron_counters_reader_counter_state(countersReader, pubPosCounterId, &counterState));
        std::this_thread::yield();
    }
    while (AERON_COUNTER_RECORD_RECLAIMED != counterState);

    ASSERT_EQ(0, aeron_subscription_close(subscription, nullptr, nullptr));
}

TEST_P(CSystemTest, shouldNotifyOnExclusivePublicationCreated)
{
    std::atomic<int64_t> notifiedRegistrationId(-1);
    aeron_async_add_exclusive_publication_t *async = nullptr;
    aeron_publication_constants_t publication_constants;

    ASSERT_EQ(0, aeron_context_init(&m_context));

    auto on_exclusive_publication_callback = [](
        void *clientd,
        const char *channel,
        int32_t stream_id,
        int32_t session_id,
        int64_t correlation_id)
    {
        EXPECT_STREQ(std::get<0>(GetParam()), channel);
        EXPECT_EQ(STREAM_ID, stream_id);
        auto registrationId = static_cast<std::atomic<int64_t>*>(clientd);
        registrationId->store(correlation_id);
    };

    ASSERT_EQ(0, aeron_context_set_on_new_exclusive_publication(m_context, on_exclusive_publication_callback, &notifiedRegistrationId));

    ASSERT_EQ(0, aeron_init(&m_aeron, m_context));
    ASSERT_EQ(0, aeron_start(m_aeron));

    ASSERT_EQ(aeron_async_add_exclusive_publication(&async, m_aeron, std::get<0>(GetParam()), STREAM_ID), 0);
    std::int64_t registration_id = aeron_async_add_exclusive_publication_get_registration_id(async);

    // await callback notification
    while (notifiedRegistrationId < 0)
    {
        std::this_thread::yield();
    }
    EXPECT_EQ(registration_id, notifiedRegistrationId);

    aeron_exclusive_publication_t *publication;
    EXPECT_EQ(1, aeron_async_add_exclusive_publication_poll(&publication, async));
    EXPECT_TRUE(publication) << aeron_errmsg();

    EXPECT_EQ(0, aeron_exclusive_publication_constants(publication, &publication_constants)) << aeron_errmsg();
    EXPECT_EQ(registration_id, publication_constants.registration_id);

    EXPECT_EQ(0, aeron_exclusive_publication_close(publication, nullptr, nullptr));
}

TEST_P(CSystemTest, shouldAddAndCloseSubscription)
{
    std::atomic<bool> subscriptionClosedFlag(false);
    aeron_async_add_subscription_t *async = nullptr;
    aeron_async_add_exclusive_publication_t *asyncPub = nullptr;

    ASSERT_TRUE(connect());

    ASSERT_EQ(aeron_async_add_exclusive_publication(&asyncPub, m_aeron, std::get<0>(GetParam()), STREAM_ID), 0);
    aeron_exclusive_publication_t *publication = awaitExclusivePublicationOrError(asyncPub);
    ASSERT_TRUE(publication) << aeron_errmsg();

    ASSERT_EQ(aeron_async_add_subscription(
        &async, m_aeron, std::get<0>(GetParam()), STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);

    const int64_t registrationId = aeron_async_add_subscription_get_registration_id(async);
    aeron_subscription_t *subscription = awaitSubscriptionOrError(async);
    ASSERT_TRUE(subscription) << aeron_errmsg();

    while (!aeron_subscription_is_connected(subscription))
    {
        std::this_thread::yield();
    }

    const auto countersReader = aeron_counters_reader(m_aeron);
    const int32_t subPosCounterId = aeron_counters_reader_find_by_type_id_and_registration_id(
        countersReader, AERON_COUNTER_SUBSCRIPTION_POSITION_TYPE_ID, registrationId);
    ASSERT_NE(AERON_NULL_COUNTER_ID, subPosCounterId);
    int counterState;
    ASSERT_EQ(0, aeron_counters_reader_counter_state(countersReader, subPosCounterId, &counterState));
    ASSERT_EQ(AERON_COUNTER_RECORD_ALLOCATED, counterState);

    ASSERT_EQ(0, aeron_subscription_close(subscription, setFlagOnClose, &subscriptionClosedFlag));

    while (!subscriptionClosedFlag)
    {
        std::this_thread::yield();
    }

    do
    {
        ASSERT_EQ(0, aeron_counters_reader_counter_state(countersReader, subPosCounterId, &counterState));
        std::this_thread::yield();
    }
    while (AERON_COUNTER_RECORD_RECLAIMED != counterState);

    ASSERT_EQ(0, aeron_exclusive_publication_close(publication, nullptr, nullptr));
}

TEST_P(CSystemTest, shouldNotifyOnSubscriptionCreated)
{
    std::atomic<int64_t> notifiedRegistrationId(-1);
    aeron_async_add_subscription_t *async = nullptr;
    aeron_subscription_constants_t subscription_constants;

    ASSERT_EQ(0, aeron_context_init(&m_context));

    auto on_subscription_callback = [](
        void *clientd,
        const char *channel,
        int32_t stream_id,
        int64_t correlation_id)
    {
        EXPECT_STREQ(std::get<0>(GetParam()), channel);
        EXPECT_EQ(STREAM_ID, stream_id);
        auto registrationId = static_cast<std::atomic<int64_t>*>(clientd);
        registrationId->store(correlation_id);
    };

    ASSERT_EQ(0, aeron_context_set_on_new_subscription(m_context, on_subscription_callback, &notifiedRegistrationId));

    ASSERT_EQ(0, aeron_init(&m_aeron, m_context));
    ASSERT_EQ(0, aeron_start(m_aeron));

    ASSERT_EQ(aeron_async_add_subscription(&async, m_aeron, std::get<0>(GetParam()), STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);
    std::int64_t registration_id = aeron_async_add_subscription_get_registration_id(async);

    // await callback notification
    while (notifiedRegistrationId < 0)
    {
        std::this_thread::yield();
    }
    EXPECT_EQ(registration_id, notifiedRegistrationId);

    aeron_subscription_t *subscription;
    EXPECT_EQ(1, aeron_async_add_subscription_poll(&subscription, async));
    EXPECT_TRUE(subscription) << aeron_errmsg();

    EXPECT_EQ(0, aeron_subscription_constants(subscription, &subscription_constants)) << aeron_errmsg();
    EXPECT_EQ(registration_id, subscription_constants.registration_id);

    EXPECT_EQ(0, aeron_subscription_close(subscription, nullptr, nullptr));
}

TEST_P(CSystemTest, shouldCancelAddingSubscriptionAndRemoveByRegistrationId)
{
    const auto channel = std::get<0>(GetParam());

    ASSERT_TRUE(connect());

    aeron_async_add_exclusive_publication_t *asyncPub = nullptr;
    ASSERT_EQ(aeron_async_add_exclusive_publication(&asyncPub, m_aeron, channel, STREAM_ID), 0);
    aeron_exclusive_publication_t *publication = awaitExclusivePublicationOrError(asyncPub);
    ASSERT_TRUE(publication) << aeron_errmsg();

    aeron_async_add_subscription_t *async = nullptr;
    ASSERT_EQ(aeron_async_add_subscription(&async, m_aeron, channel, STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);

    int64_t subRegistrationId = aeron_async_add_subscription_get_registration_id(async);
    int32_t receiveChannelCounterId = AERON_NULL_COUNTER_ID;
    const auto countersReader = aeron_counters_reader(m_aeron);
    aeron_uri_t uri;
    ASSERT_EQ(0, aeron_uri_parse(strlen(channel), channel, &uri));
    while (AERON_URI_UDP == uri.type &&
        AERON_NULL_COUNTER_ID == (receiveChannelCounterId = aeron_counters_reader_find_by_type_id_and_registration_id(
        countersReader, AERON_COUNTER_RECEIVE_CHANNEL_STATUS_TYPE_ID, subRegistrationId)))
    {
        std::this_thread::yield();
    }

    ASSERT_EQ(aeron_async_add_subscription_cancel(m_aeron, async), 0);

    while (AERON_NULL_COUNTER_ID != receiveChannelCounterId)
    {
        int32_t counter_state;
        ASSERT_EQ(0, aeron_counters_reader_counter_state(countersReader, receiveChannelCounterId, &counter_state));
        if (AERON_COUNTER_RECORD_ALLOCATED != counter_state)
        {
            break;
        }
        std::this_thread::yield();
    }

    ASSERT_EQ(aeron_async_add_subscription(&async, m_aeron, channel, STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);
    aeron_subscription_t *subscription = awaitSubscriptionOrError(async);
    ASSERT_TRUE(subscription) << aeron_errmsg();

    awaitConnected(publication);

    aeron_subscription_constants_t constants;
    aeron_subscription_constants(subscription, &constants);
    std::atomic<bool> removed(false);
    ASSERT_EQ(aeron_async_remove_subscription(constants.registration_id, m_aeron, setFlagOnClose, &removed), 0);
    while (!removed)
    {
        std::this_thread::yield();
    }

    while (aeron_exclusive_publication_is_connected(publication))
    {
        std::this_thread::yield();
    }

    ASSERT_EQ(0, aeron_exclusive_publication_close(publication, nullptr, nullptr));
}

TEST_P(CSystemTest, shouldCancelAddingPublicationAndRemoveByRegistrationId)
{
    const auto channel = std::get<0>(GetParam());

    ASSERT_TRUE(connect());

    aeron_async_add_subscription_t *asyncSub = nullptr;
    ASSERT_EQ(aeron_async_add_subscription(&asyncSub, m_aeron, channel, STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);
    aeron_subscription_t *subscription = awaitSubscriptionOrError(asyncSub);
    ASSERT_TRUE(subscription) << aeron_errmsg();

    aeron_async_add_publication_t *async = nullptr;
    ASSERT_EQ(aeron_async_add_publication(&async, m_aeron, channel, STREAM_ID), 0);
    ASSERT_EQ(aeron_async_add_publication_cancel(m_aeron, async), 0);

    ASSERT_EQ(aeron_async_add_publication(&async, m_aeron, channel, STREAM_ID), 0);
    aeron_publication_t *publication = awaitPublicationOrError(async);
    ASSERT_TRUE(publication) << aeron_errmsg();

    awaitConnected(subscription);

    aeron_publication_constants_t constants;
    aeron_publication_constants(publication, &constants);
    std::atomic<bool> removed(false);
    ASSERT_EQ(aeron_async_remove_publication(constants.registration_id, m_aeron, setFlagOnClose, &removed), 0);
    while (!removed)
    {
        std::this_thread::yield();
    }

    while (aeron_subscription_is_connected(subscription))
    {
        std::this_thread::yield();
    }

    ASSERT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldCancelAddingExclusivePublicationAndRemoveByRegistrationId)
{
    const auto channel = std::get<0>(GetParam());

    ASSERT_TRUE(connect());

    aeron_async_add_subscription_t *asyncSub = nullptr;
    ASSERT_EQ(aeron_async_add_subscription(&asyncSub, m_aeron, channel, STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);
    aeron_subscription_t *subscription = awaitSubscriptionOrError(asyncSub);
    ASSERT_TRUE(subscription) << aeron_errmsg();

    aeron_async_add_exclusive_publication_t *async = nullptr;
    ASSERT_EQ(aeron_async_add_exclusive_publication(&async, m_aeron, channel, STREAM_ID), 0);
    ASSERT_EQ(aeron_async_add_exclusive_publication_cancel(m_aeron, async), 0);

    ASSERT_EQ(aeron_async_add_exclusive_publication(&async, m_aeron, channel, STREAM_ID), 0);
    aeron_exclusive_publication_t *publication = awaitExclusivePublicationOrError(async);
    ASSERT_TRUE(publication) << aeron_errmsg();

    awaitConnected(subscription);

    aeron_publication_constants_t constants;
    aeron_exclusive_publication_constants(publication, &constants);
    std::atomic<bool> removed(false);
    ASSERT_EQ(aeron_async_remove_exclusive_publication(constants.registration_id, m_aeron, setFlagOnClose, &removed), 0);
    while (!removed)
    {
        std::this_thread::yield();
    }

    while (aeron_subscription_is_connected(subscription))
    {
        std::this_thread::yield();
    }

    ASSERT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_F(CSystemTest, shouldCancelAddingCounterAndRemoveByRegistrationId)
{
    constexpr auto type_id = 55555;
    constexpr auto static_type_id = 1234;

    ASSERT_TRUE(connect());
    aeron_counters_reader_t *counters_reader = aeron_counters_reader(m_aeron);

    aeron_async_add_counter_t *async = nullptr;
    ASSERT_EQ(aeron_async_add_counter(&async, m_aeron, type_id, nullptr, 0, "counter1", strlen("counter1")), 0);
    int64_t registrationId1 = aeron_async_add_counter_get_registration_id(async);
    ASSERT_EQ(aeron_async_add_counter_cancel(m_aeron, async), 0);
    async = nullptr;

    ASSERT_EQ(aeron_async_add_counter(&async, m_aeron, type_id, nullptr, 0, "counter2", strlen("counter2")), 0);
    int64_t registrationId2 = aeron_async_add_counter_get_registration_id(async);
    aeron_counter_t *counter2 = awaitCounterOrError(async);
    ASSERT_TRUE(counter2) << aeron_errmsg();

    std::atomic<bool> removed(false);
    ASSERT_EQ(aeron_async_remove_counter(registrationId2, m_aeron, setFlagOnClose, &removed), 0);
    while (!removed)
    {
        std::this_thread::yield();
    }

    ASSERT_EQ(aeron_async_add_static_counter(&async, m_aeron, static_type_id, nullptr, 0, "counter3", strlen("counter3"), 5678), 0);
    int64_t registrationId3 = aeron_async_add_counter_get_registration_id(async);
    ASSERT_EQ(aeron_async_add_counter_cancel(m_aeron, async), 0);
    async = nullptr;

    ASSERT_EQ(aeron_async_add_static_counter(&async, m_aeron, static_type_id, nullptr, 0, "counter4", strlen("counter4"), 9876), 0);
    int64_t registrationId4 = aeron_async_add_counter_get_registration_id(async);
    ASSERT_NE(registrationId3, registrationId4);
    aeron_counter_t *counter4 = awaitCounterOrError(async);
    ASSERT_TRUE(counter4) << aeron_errmsg();

    removed = false;
    ASSERT_EQ(aeron_async_remove_counter(registrationId4, m_aeron, setFlagOnClose, &removed), 0);
    while (!removed)
    {
        std::this_thread::yield();
    }

    while (true)
    {
        int counterId1 = aeron_counters_reader_find_by_type_id_and_registration_id(counters_reader, type_id, registrationId1);
        int counterId2 = aeron_counters_reader_find_by_type_id_and_registration_id(counters_reader, type_id, registrationId2);
        if (AERON_NULL_COUNTER_ID == counterId1 && AERON_NULL_COUNTER_ID == counterId2)
        {
            break;
        }
        std::this_thread::yield();
    }

    EXPECT_EQ(AERON_NULL_COUNTER_ID, aeron_counters_reader_find_by_type_id_and_registration_id(counters_reader, type_id, registrationId1));
    EXPECT_EQ(AERON_NULL_COUNTER_ID, aeron_counters_reader_find_by_type_id_and_registration_id(counters_reader, type_id, registrationId2));
    EXPECT_NE(AERON_NULL_COUNTER_ID, aeron_counters_reader_find_by_type_id_and_registration_id(counters_reader, static_type_id, 5678));
    EXPECT_NE(AERON_NULL_COUNTER_ID, aeron_counters_reader_find_by_type_id_and_registration_id(counters_reader, static_type_id, 9876));
}

TEST_F(CSystemTest, shouldFreePendingRemoveCmdsOnClose)
{
    constexpr int N = 16;

    ASSERT_TRUE(connect());

    aeron_async_add_subscription_t *asyncSubs[N] = {};
    int64_t registrationIds[N] = {};
    for (int i = 0; i < N; i++)
    {
        ASSERT_EQ(
            aeron_async_add_subscription(
                &asyncSubs[i], m_aeron, AERON_IPC_CHANNEL, STREAM_ID, nullptr, nullptr, nullptr, nullptr),
            0);
        aeron_subscription_t *subscription = awaitSubscriptionOrError(asyncSubs[i]);
        ASSERT_TRUE(subscription) << aeron_errmsg();
        aeron_subscription_constants_t constants;
        aeron_subscription_constants(subscription, &constants);
        registrationIds[i] = constants.registration_id;
    }

    std::atomic<int> completed(0);
    auto incrementCounter = [](void *clientd)
    {
        static_cast<std::atomic<int> *>(clientd)->fetch_add(1);
    };

    for (int i = 0; i < N; i++)
    {
        ASSERT_EQ(
            aeron_async_remove_subscription(registrationIds[i], m_aeron, incrementCounter, &completed),
            0);
    }

    aeron_close(m_aeron);
    m_aeron = nullptr;

    EXPECT_EQ(N, completed.load())
        << "Every on_complete should fire exactly once, whether processed by the conductor or "
           "drained at close.";
}

TEST_F(CSystemTest, shouldFreePendingCancelCmdsOnClose)
{
    constexpr int N = 16;

    ASSERT_TRUE(connect());

    aeron_async_add_publication_t *asyncPubs[N] = {};
    for (int i = 0; i < N; i++)
    {
        ASSERT_EQ(
            aeron_async_add_publication(&asyncPubs[i], m_aeron, AERON_IPC_CHANNEL, STREAM_ID),
            0);
    }

    for (int i = 0; i < N; i++)
    {
        ASSERT_EQ(aeron_async_add_publication_cancel(m_aeron, asyncPubs[i]), 0);
    }

    aeron_close(m_aeron);
    m_aeron = nullptr;
}

TEST_F(CSystemTest, shouldAddAndCloseCounter)
{
    std::atomic<bool> counterClosedFlag(false);
    aeron_async_add_counter_t *async = nullptr;
    aeron_counter_constants_t counter_constants;

    ASSERT_TRUE(connect());

    ASSERT_EQ(aeron_async_add_counter(
        &async, m_aeron, 12, nullptr, 0, "my counter", strlen("my counter")), 0);
    std::int64_t registration_id = aeron_async_add_counter_get_registration_id(async);

    aeron_counter_t *counter = awaitCounterOrError(async);
    ASSERT_TRUE(counter) << aeron_errmsg();
    ASSERT_EQ(0, aeron_counter_constants(counter, &counter_constants));
    ASSERT_EQ(registration_id, counter_constants.correlation_id);
    ASSERT_EQ(registration_id, counter_constants.registration_id);
    ASSERT_GT(counter_constants.counter_id, 0);

    aeron_counter_close(counter, setFlagOnClose, &counterClosedFlag);

    while (!counterClosedFlag)
    {
        std::this_thread::yield();
    }

    aeron_counters_reader_t *counters_reader = aeron_counters_reader(m_aeron);
    int32_t state = AERON_COUNTER_RECORD_ALLOCATED;
    while(AERON_COUNTER_RECORD_RECLAIMED != state)
    {
        ASSERT_EQ(0, aeron_counters_reader_counter_state(counters_reader, counter_constants.counter_id, &state));
    }
}

TEST_F(CSystemTest, shouldAddStaticCounter)
{
    std::atomic<bool> counterClosedFlag(false);
    aeron_async_add_counter_t *async = nullptr;
    aeron_counter_constants_t counter_constants;
    aeron_counter_constants_t counter_constants2;
    aeron_counter_constants_t counter_constants3;

    ASSERT_TRUE(connect());

    const char *key = "my static key";
    size_t key_length = strlen(key);
    const char *label = "my static counter label";
    size_t label_length = strlen(label);
    int type_id = 12;
    int64_t registration_id = -51515155188822;
    ASSERT_EQ(aeron_async_add_static_counter(
        &async, m_aeron, type_id, (uint8_t *)key, key_length, label, label_length, registration_id), 0);
    int64_t correlation_id = aeron_async_add_counter_get_registration_id(async);
    ASSERT_NE(registration_id, correlation_id);

    aeron_counter_t *counter = awaitStaticCounterOrError(async);
    ASSERT_TRUE(counter) << aeron_errmsg();
    ASSERT_EQ(0, aeron_counter_constants(counter, &counter_constants));
    ASSERT_EQ(correlation_id, counter_constants.correlation_id);
    ASSERT_EQ(registration_id, counter_constants.registration_id);

    ASSERT_EQ(aeron_async_add_static_counter(
        &async, m_aeron, type_id, nullptr, 0, "test", 4, registration_id), 0);
    int64_t correlation_id2 = aeron_async_add_counter_get_registration_id(async);
    ASSERT_NE(correlation_id, correlation_id2);

    aeron_counter_t *counter2 = awaitStaticCounterOrError(async);
    ASSERT_TRUE(counter2) << aeron_errmsg();
    ASSERT_EQ(0, aeron_counter_constants(counter2, &counter_constants2));
    ASSERT_EQ(correlation_id2, counter_constants2.correlation_id);
    ASSERT_EQ(counter_constants.registration_id, counter_constants2.registration_id);
    ASSERT_EQ(counter_constants.counter_id, counter_constants2.counter_id);
    ASSERT_NE(counter, counter2);

    counterClosedFlag = false;
    aeron_counter_close(counter, setFlagOnClose, &counterClosedFlag);
    while (!counterClosedFlag)
    {
        std::this_thread::yield();
    }

    counterClosedFlag = false;
    aeron_counter_close(counter2, setFlagOnClose, &counterClosedFlag);
    while (!counterClosedFlag)
    {
        std::this_thread::yield();
    }

    ASSERT_EQ(aeron_async_add_static_counter(
        &async, m_aeron, type_id, nullptr, 0, "another counter", 4, 999999999), 0);

    aeron_counter_t *counter3 = awaitStaticCounterOrError(async);
    ASSERT_TRUE(counter3) << aeron_errmsg();
    ASSERT_EQ(0, aeron_counter_constants(counter3, &counter_constants3));
    ASSERT_EQ(999999999, counter_constants3.registration_id);
    ASSERT_NE(counter_constants.counter_id, counter_constants3.counter_id);

    counterClosedFlag = false;
    aeron_counter_close(counter3, setFlagOnClose, &counterClosedFlag);
    while (!counterClosedFlag)
    {
        std::this_thread::yield();
    }

    // verify that the closed static counter was not deleted
    aeron_counters_reader_t *counters_reader = aeron_counters_reader(m_aeron);
    int32_t state;
    ASSERT_EQ(0, aeron_counters_reader_counter_state(counters_reader, counter_constants.counter_id, &state));
    ASSERT_EQ(AERON_COUNTER_RECORD_ALLOCATED, state);
}

TEST_F(CSystemTest, shouldGetNextAvailableSessionId)
{
    aeron_async_get_next_available_session_id_t *async = nullptr;

    ASSERT_TRUE(connect());

    ASSERT_EQ(aeron_async_next_session_id(&async, m_aeron, 555), 0);

    int64_t next_session_id = awaitNextSessionIdOrError(async);
    ASSERT_NE(next_session_id, INT64_MAX) << aeron_errmsg();

    async = nullptr;
    ASSERT_EQ(aeron_async_next_session_id(&async, m_aeron, 777), 0);

    int64_t next_session_id2 = awaitNextSessionIdOrError(async);
    ASSERT_NE(next_session_id, INT64_MAX) << aeron_errmsg();
    ASSERT_EQ(next_session_id2, next_session_id + 1);

    aeron_async_add_publication_t *asyncPub1 = nullptr, *asyncPub2 = nullptr;

    ASSERT_EQ(aeron_async_add_publication(
        &asyncPub1,
        m_aeron,
        std::string("aeron:ipc?term-length=64k").append("|session-id=").append(std::to_string(next_session_id2 + 1)).c_str(),
        555), 0);
    ASSERT_EQ(aeron_async_add_publication(
        &asyncPub2,
        m_aeron,
        std::string("aeron:udp?term-length=64k|endpoint=localhost:8989").append("|session-id=").append(std::to_string(next_session_id2 + 2)).c_str(),
        777), 0);

    aeron_publication_t *pub1 = awaitPublicationOrError(asyncPub1);
    ASSERT_TRUE(pub1) << aeron_errmsg();

    aeron_publication_t *pub2 = awaitPublicationOrError(asyncPub2);
    ASSERT_TRUE(pub2) << aeron_errmsg();

    async = nullptr;
    ASSERT_EQ(aeron_async_next_session_id(&async, m_aeron, 555), 0);

    next_session_id = awaitNextSessionIdOrError(async);
    ASSERT_NE(next_session_id, INT64_MAX) << aeron_errmsg();
    ASSERT_EQ(next_session_id, next_session_id2 + 2);

    async = nullptr;
    ASSERT_EQ(aeron_async_next_session_id(&async, m_aeron, 777), 0);

    next_session_id = awaitNextSessionIdOrError(async);
    ASSERT_NE(next_session_id, INT64_MAX) << aeron_errmsg();
    ASSERT_EQ(next_session_id, next_session_id2 + 3);

    EXPECT_EQ(aeron_publication_close(pub1, nullptr, nullptr), 0);
    EXPECT_EQ(aeron_publication_close(pub2, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldAddPublicationAndSubscription)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;

    ASSERT_TRUE(connect());

    ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, std::get<0>(GetParam()), STREAM_ID), 0);

    aeron_publication_t *publication = awaitPublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();

    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, std::get<0>(GetParam()), STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);

    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();

    awaitConnected(subscription);

    EXPECT_EQ(aeron_publication_close(publication, nullptr, nullptr), 0);
    EXPECT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldReportActiveChannelStatus)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_exclusive_publication_t *async_exclusive_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;

    ASSERT_TRUE(connect());

    ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, std::get<0>(GetParam()), STREAM_ID), 0);
    aeron_publication_t *publication = awaitPublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();

    ASSERT_EQ(aeron_async_add_exclusive_publication(
        &async_exclusive_pub, m_aeron, std::get<0>(GetParam()), STREAM_ID), 0);
    aeron_exclusive_publication_t *exclusive_publication = awaitExclusivePublicationOrError(async_exclusive_pub);
    ASSERT_TRUE(exclusive_publication) << aeron_errmsg();

    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, std::get<0>(GetParam()), STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);
    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();

    while (AERON_COUNTER_CHANNEL_ENDPOINT_STATUS_INITIALIZING == aeron_publication_channel_status(publication) ||
        AERON_COUNTER_CHANNEL_ENDPOINT_STATUS_INITIALIZING ==
            aeron_exclusive_publication_channel_status(exclusive_publication) ||
        AERON_COUNTER_CHANNEL_ENDPOINT_STATUS_INITIALIZING == aeron_subscription_channel_status(subscription))
    {
        std::this_thread::yield();
    }

    EXPECT_EQ(AERON_COUNTER_CHANNEL_ENDPOINT_STATUS_ACTIVE, aeron_publication_channel_status(publication));
    EXPECT_EQ(
        AERON_COUNTER_CHANNEL_ENDPOINT_STATUS_ACTIVE,
        aeron_exclusive_publication_channel_status(exclusive_publication));
    EXPECT_EQ(AERON_COUNTER_CHANNEL_ENDPOINT_STATUS_ACTIVE, aeron_subscription_channel_status(subscription));

    EXPECT_EQ(aeron_publication_close(publication, nullptr, nullptr), 0);
    EXPECT_EQ(aeron_exclusive_publication_close(exclusive_publication, nullptr, nullptr), 0);
    EXPECT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldOfferAndPollOneMessage)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;
    const char message[] = "message";

    ASSERT_TRUE(connect());
    ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, std::get<0>(GetParam()), STREAM_ID), 0);

    aeron_publication_t *publication = awaitPublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();

    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, std::get<0>(GetParam()), STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);

    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();
    awaitConnected(subscription);
    int64_t reserved_value = 0x12345678;

    while (aeron_publication_offer(
        publication, (const uint8_t *)message, strlen(message), set_reserved_value, &reserved_value) < 0)
    {
        std::this_thread::yield();
    }

    int poll_result;
    bool called = false;
    poll_handler_t handler = [&](const uint8_t *buffer, size_t length, aeron_header_t *header)
    {
        EXPECT_EQ(length, strlen(message));
        aeron_header_values_t header_values;
        aeron_header_values(header, &header_values);
        ASSERT_EQ(reserved_value, header_values.frame.reserved_value);
        called = true;
    };

    while ((poll_result = poll(subscription, handler, 1)) == 0)
    {
        std::this_thread::yield();
    }
    EXPECT_EQ(poll_result, 1) << aeron_errmsg();
    EXPECT_TRUE(called);

    EXPECT_EQ(aeron_publication_close(publication, nullptr, nullptr), 0);
    EXPECT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldOfferAndPollThreeTermsOfMessages)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;
    const char message[1024] = "message";
    size_t num_messages = 64 * 3 + 1;
    const char *uri = std::get<0>(GetParam());
    bool isIpc = 0 == strncmp(AERON_IPC_CHANNEL, uri, sizeof(AERON_IPC_CHANNEL));
    std::string pubUri = isIpc ? std::string(uri) : std::string(uri) + "|term-length=64k";

    ASSERT_TRUE(connect());
    ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, pubUri.c_str(), STREAM_ID), 0);

    aeron_publication_t *publication = awaitPublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();
    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, uri, STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);

    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();
    awaitConnected(subscription);

    for (size_t i = 0; i < num_messages; i++)
    {
        while (aeron_publication_offer(
            publication, (const uint8_t *)message, sizeof(message), nullptr, nullptr) < 0)
        {
            std::this_thread::yield();
        }

        int poll_result;
        bool called = false;
        poll_handler_t handler = [&](const uint8_t *buffer, size_t length, aeron_header_t *header)
        {
            EXPECT_EQ(length, sizeof(message));
            called = true;
        };

        while ((poll_result = poll(subscription, handler, 1)) == 0)
        {
            std::this_thread::yield();
        }
        EXPECT_EQ(poll_result, 1) << aeron_errmsg();
        EXPECT_TRUE(called);
    }

    EXPECT_EQ(aeron_publication_close(publication, nullptr, nullptr), 0);
    EXPECT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldOfferAndPollThreeTermsOfMessagesWithTryClaim)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;
    const char message[1024] = "message";
    size_t num_messages = 64 * 3 + 1;
    const char *uri = std::get<0>(GetParam());
    bool isIpc = 0 == strncmp(AERON_IPC_CHANNEL, uri, sizeof(AERON_IPC_CHANNEL));
    std::string pubUri = isIpc ? std::string(uri) : std::string(uri) + "|term-length=64k";

    ASSERT_TRUE(connect());
    ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, pubUri.c_str(), STREAM_ID), 0);

    aeron_publication_t *publication = awaitPublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();
    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, uri, STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);

    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();
    awaitConnected(subscription);

    for (size_t i = 0; i < num_messages; i++)
    {
        aeron_buffer_claim_t buffer_claim;

        while (aeron_publication_try_claim(publication, sizeof(message), &buffer_claim) < 0)
        {
            std::this_thread::yield();
        }

        memcpy(buffer_claim.data, message, sizeof(message));
        ASSERT_EQ(aeron_buffer_claim_commit(&buffer_claim), 0);

        int poll_result;
        bool called = false;
        poll_handler_t handler = [&](const uint8_t *buffer, size_t length, aeron_header_t *header)
        {
            EXPECT_EQ(length, sizeof(message));
            called = true;
        };

        while ((poll_result = poll(subscription, handler, 1)) == 0)
        {
            std::this_thread::yield();
        }
        EXPECT_EQ(poll_result, 1) << aeron_errmsg();
        EXPECT_TRUE(called);
    }

    EXPECT_EQ(aeron_publication_close(publication, nullptr, nullptr), 0);
    EXPECT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldOfferAndPollThreeTermsOfMessagesWithExclusivePublicationTryClaim)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;
    const char message[1024] = "message";
    size_t num_messages = 64 * 3 + 1;
    const char *uri = std::get<0>(GetParam());
    bool isIpc = 0 == strncmp(AERON_IPC_CHANNEL, uri, sizeof(AERON_IPC_CHANNEL));
    std::string pubUri = isIpc ? std::string(uri) : std::string(uri) + "|term-length=64k";

    ASSERT_TRUE(connect());
    ASSERT_EQ(aeron_async_add_exclusive_publication(&async_pub, m_aeron, pubUri.c_str(), STREAM_ID), 0);

    aeron_exclusive_publication_t *publication = awaitExclusivePublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();
    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, uri, STREAM_ID, nullptr, nullptr, nullptr, nullptr), 0);

    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();
    awaitConnected(subscription);

    for (size_t i = 0; i < num_messages; i++)
    {
        aeron_buffer_claim_t buffer_claim;

        while (aeron_exclusive_publication_try_claim(publication, sizeof(message), &buffer_claim) < 0)
        {
            std::this_thread::yield();
        }

        memcpy(buffer_claim.data, message, sizeof(message));
        ASSERT_EQ(aeron_buffer_claim_commit(&buffer_claim), 0);

        int poll_result;
        bool called = false;
        poll_handler_t handler = [&](const uint8_t *buffer, size_t length, aeron_header_t *header)
        {
            EXPECT_EQ(length, sizeof(message));
            called = true;
        };

        while ((poll_result = poll(subscription, handler, 1)) == 0)
        {
            std::this_thread::yield();
        }
        EXPECT_EQ(poll_result, 1) << aeron_errmsg();
        EXPECT_TRUE(called);
    }

    EXPECT_EQ(aeron_exclusive_publication_close(publication, nullptr, nullptr), 0);
    EXPECT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldAllowImageToGoUnavailableWithNoPollAfter)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;
    const char message[1024] = "message";
    size_t num_messages = 11;
    std::atomic<bool> on_unavailable_image_called = { false };
    const char *uri = std::get<0>(GetParam());
    bool isIpc = 0 == strncmp(AERON_IPC_CHANNEL, uri, sizeof(AERON_IPC_CHANNEL));
    std::string pubUri = isIpc ? std::string(uri) : std::string(uri) + "|linger=0";

    m_onUnavailableImage = [&](aeron_subscription_t *, aeron_image_t *)
    {
        on_unavailable_image_called = true;
    };

    ASSERT_TRUE(connect());
    ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, pubUri.c_str(), STREAM_ID), 0);

    aeron_publication_t *publication = awaitPublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();
    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, uri, STREAM_ID, nullptr, nullptr, onUnavailableImage, this), 0);

    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();
    awaitConnected(subscription);

    for (size_t i = 0; i < num_messages; i++)
    {
        while (aeron_publication_offer(
            publication, (const uint8_t *)message, sizeof(message), nullptr, nullptr) < 0)
        {
            std::this_thread::yield();
        }

        int poll_result;
        bool called = false;
        poll_handler_t handler = [&](const uint8_t *buffer, size_t length, aeron_header_t *header)
        {
            EXPECT_EQ(length, sizeof(message));
            called = true;
        };

        while ((poll_result = poll(subscription, handler, 10)) == 0)
        {
            std::this_thread::yield();
        }
        EXPECT_EQ(poll_result, 1) << aeron_errmsg();
        EXPECT_TRUE(called);
    }

    EXPECT_EQ(aeron_publication_close(publication, nullptr, nullptr), 0);

    while (!on_unavailable_image_called)
    {
        std::this_thread::yield();
    }

    EXPECT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldAllowImageToGoUnavailableWithPollAfter)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;
    const char message[1024] = "message";
    size_t num_messages = 11;
    std::atomic<bool> on_unavailable_image_called = { false };
    const char *uri = std::get<0>(GetParam());
    bool isIpc = 0 == strncmp(AERON_IPC_CHANNEL, uri, sizeof(AERON_IPC_CHANNEL));
    std::string pubUri = isIpc ? std::string(uri) : std::string(uri) + "|linger=0";

    m_onUnavailableImage = [&](aeron_subscription_t *, aeron_image_t *)
    {
        on_unavailable_image_called = true;
    };

    ASSERT_TRUE(connect());
    ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, pubUri.c_str(), STREAM_ID), 0);

    aeron_publication_t *publication = awaitPublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();
    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, uri, STREAM_ID, nullptr, nullptr, onUnavailableImage, this), 0);

    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();
    awaitConnected(subscription);

    for (size_t i = 0; i < num_messages; i++)
    {
        while (aeron_publication_offer(
            publication, (const uint8_t *)message, sizeof(message), nullptr, nullptr) < 0)
        {
            std::this_thread::yield();
        }

        int poll_result;
        bool called = false;
        poll_handler_t handler = [&](const uint8_t *buffer, size_t length, aeron_header_t *header)
        {
            EXPECT_EQ(length, sizeof(message));
            called = true;
        };

        while ((poll_result = poll(subscription, handler, 10)) == 0)
        {
            std::this_thread::yield();
        }
        EXPECT_EQ(poll_result, 1) << aeron_errmsg();
        EXPECT_TRUE(called);
    }

    EXPECT_EQ(aeron_publication_close(publication, nullptr, nullptr), 0);

    while (!on_unavailable_image_called)
    {
        std::this_thread::yield();
    }

    poll_handler_t handler = [&](const uint8_t *buffer, size_t length, aeron_header_t *header)
    {
    };

    poll(subscription, handler, 1);

    EXPECT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}


TEST_P(CSystemTest, shouldAllowImageToGoUnavailableAndThenRejoin)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;
    const char message[1024] = "message";
    size_t num_messages = 11;
    std::atomic<bool> on_unavailable_image_called = { false };
    const char *uri = std::get<0>(GetParam());
    bool isIpc = 0 == strncmp(AERON_IPC_CHANNEL, uri, sizeof(AERON_IPC_CHANNEL));
    
    // Fixed session id, to ensure rejoin
    std::string pubUri = isIpc ? std::string(uri) : std::string(uri) + "|linger=0|session-id=123";

    m_onUnavailableImage = [&](aeron_subscription_t *, aeron_image_t *)
    {
        on_unavailable_image_called = true;
    };

    ASSERT_TRUE(connect());

    // Setup subscription
    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, uri, STREAM_ID, nullptr, nullptr, onUnavailableImage, this), 0);

    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();

    auto createPublicationAndOffer = [&](){
        ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, pubUri.c_str(), STREAM_ID), 0);
        aeron_publication_t *publication = awaitPublicationOrError(async_pub);
        ASSERT_TRUE(publication) << aeron_errmsg();

        awaitConnected(subscription);

        for (size_t i = 0; i < num_messages; i++)
        {
            while (aeron_publication_offer(
                publication, (const uint8_t *)message, sizeof(message), nullptr, nullptr) < 0)
            {
                std::this_thread::yield();
            }

            int poll_result;
            bool called = false;
            poll_handler_t handler = [&](const uint8_t *buffer, size_t length, aeron_header_t *header)
            {
                EXPECT_EQ(length, sizeof(message));
                called = true;
            };

            while ((poll_result = poll(subscription, handler, 10)) == 0)
            {
                std::this_thread::yield();
            }
            EXPECT_EQ(poll_result, 1) << aeron_errmsg();
            EXPECT_TRUE(called);
        }

        EXPECT_EQ(aeron_publication_close(publication, nullptr, nullptr), 0);

        while (!on_unavailable_image_called)
        {
            std::this_thread::yield();
        }
    };

    createPublicationAndOffer();

    createPublicationAndOffer();

    EXPECT_EQ(aeron_subscription_close(subscription, nullptr, nullptr), 0);
}

TEST_P(CSystemTest, shouldAddMultipleSubscriptionsUsingSameImage)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;

    ASSERT_TRUE(connect());

    const char *uri = std::get<0>(GetParam());
    bool isIpc = 0 == strncmp(AERON_IPC_CHANNEL, uri, sizeof(AERON_IPC_CHANNEL));
    std::string pubUri = isIpc ? std::string(uri) : std::string(uri) + "|linger=0";

    ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, pubUri.c_str(), STREAM_ID), 0);
    aeron_publication_t *publication = awaitPublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();

    std::vector<std::pair<int64_t, int64_t>> unavailable_images;
    std::atomic<int64_t> unavailable_count(0);

    m_onUnavailableImage = [&](aeron_subscription_t *sub, aeron_image_t *img)
    {
        int64_t sub_id = subscription_registration_id(sub);

        aeron_image_constants_t img_constants;
        aeron_image_constants(img, &img_constants);

        int64_t img_sub_id = subscription_registration_id(img_constants.subscription);

        unavailable_images.emplace_back(sub_id, img_sub_id);
        unavailable_count.fetch_add(1, std::memory_order_release);
    };

    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, std::get<0>(GetParam()), STREAM_ID, nullptr, nullptr, onUnavailableImage, this), 0);
    aeron_subscription_t *subscription1 = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription1) << aeron_errmsg();

    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, std::get<0>(GetParam()), STREAM_ID, nullptr, nullptr, onUnavailableImage, this), 0);
    aeron_subscription_t *subscription2 = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription2) << aeron_errmsg();

    awaitConnected(subscription1);
    awaitConnected(subscription2);

    EXPECT_EQ(aeron_publication_close(publication, nullptr, nullptr), 0);

    int64_t start_time_ms = aeron_epoch_clock();
    while (unavailable_count.load(std::memory_order_acquire) < 2)
    {
        if (aeron_epoch_clock() - start_time_ms > 10000)
        {
            throw std::runtime_error(std::string("timeout, count=").append(std::to_string(unavailable_count)));
        }
        std::this_thread::yield();
    }

    int64_t id1 = subscription_registration_id(subscription1);
    int64_t id2 = subscription_registration_id(subscription2);
    EXPECT_THAT(unavailable_images, testing::UnorderedElementsAre(
        std::pair<int64_t, int64_t>(id1, id1),
        std::pair<int64_t, int64_t>(id2, id2)));
}

TEST_F(CSystemTest, shouldNotifyImageGoingUnavailableWhenSubscriptionIsClosed)
{
    aeron_async_add_publication_t *async_pub = nullptr;
    aeron_async_add_subscription_t *async_sub = nullptr;
    std::atomic<bool> on_available_image_called = { false };
    std::atomic<bool> on_unavailable_image_called = { false };
    const char *uri = "aeron:ipc?term-length=64k";
    size_t num_messages = 3;
    const char message[37] = "this is a test";
    int64_t final_position;

    m_onAvailableImage = [&](aeron_subscription_t *, aeron_image_t *)
    {
        on_available_image_called = true;
    };

    m_onUnavailableImage = [&](aeron_subscription_t *, aeron_image_t *image)
    {
        EXPECT_EQ(image->final_position, final_position);
        EXPECT_EQ(image->eos_position, INT64_MAX);
        EXPECT_FALSE(image->is_eos);
        EXPECT_TRUE(image->is_closed);
        on_unavailable_image_called = true;
    };

    ASSERT_TRUE(connect());
    ASSERT_EQ(aeron_async_add_publication(&async_pub, m_aeron, uri, STREAM_ID), 0);

    aeron_publication_t *publication = awaitPublicationOrError(async_pub);
    ASSERT_TRUE(publication) << aeron_errmsg();
    ASSERT_EQ(aeron_async_add_subscription(
        &async_sub, m_aeron, uri, STREAM_ID, onAvailableImage, this, onUnavailableImage, this), 0);

    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_TRUE(subscription) << aeron_errmsg();
    awaitConnected(subscription);

    while (!on_available_image_called)
    {
        std::this_thread::yield();
    }

    for (size_t i = 0; i < num_messages; i++)
    {
        while (aeron_publication_offer(
            publication, (const uint8_t *)message, sizeof(message), nullptr, nullptr) < 0)
        {
            std::this_thread::yield();
        }
    }

    int poll_result;
    bool called = false;
    poll_handler_t handler = [&](const uint8_t *buffer, size_t length, aeron_header_t *header)
    {
        EXPECT_EQ(length, sizeof(message));
        called = true;
    };

    while ((poll_result = poll(subscription, handler, 1)) == 0)
    {
        std::this_thread::yield();
    }
    EXPECT_EQ(poll_result, 1);
    EXPECT_TRUE(called);

    auto image = aeron_subscription_image_at_index(subscription, 0);
    final_position = aeron_image_position(image);
    aeron_subscription_image_release(subscription, image);

    std::atomic<bool> subscription_closed = { false };
    aeron_notification_t on_close = [](void *clientd)
    {
        auto flag = reinterpret_cast<std::atomic<bool> *>(clientd);
        *flag = true;
    };
    EXPECT_EQ(aeron_subscription_close(subscription, on_close, &subscription_closed), 0);

    while (!subscription_closed)
    {
        std::this_thread::yield();
    }
    EXPECT_TRUE(on_unavailable_image_called);
}

TEST_F(CSystemTest, shouldSetClientName)
{
    aeron_context_t *context;
    ASSERT_EQ(aeron_context_init(&context), 0);
    aeron_context_set_client_name(context, "this is a name");

    ASSERT_STREQ("this is a name", aeron_context_get_client_name(context));

    aeron_context_close(context);
}

TEST_F(CSystemTest, shouldSetNullClientName)
{
    aeron_context_t *context;
    ASSERT_EQ(aeron_context_init(&context), 0);
    ASSERT_EQ(-1, aeron_context_set_client_name(context, nullptr));

    aeron_context_close(context);
}

TEST_F(CSystemTest, shouldFailIfClientNameIsTooLong)
{
    const char *name =
        "this is a very long value that we are hoping with be reject when the value gets "
        "set on the the context without causing issues will labels";

    aeron_context_t *context;
    ASSERT_EQ(aeron_context_init(&context), 0);
    ASSERT_EQ(-1, aeron_context_set_client_name(context, name));
    ASSERT_EQ(EINVAL, aeron_errcode());

    aeron_context_close(context);
}

TEST_F(CSystemTest, shouldSetMaxClientName)
{
    auto max_name = std::string("").append(AERON_COUNTER_MAX_CLIENT_NAME_LENGTH - 1, 'x').append("a");
    ASSERT_EQ(AERON_COUNTER_MAX_CLIENT_NAME_LENGTH, max_name.length());

    aeron_context_t *context;
    ASSERT_EQ(aeron_context_init(&context), 0);

    ASSERT_EQ(0, aeron_context_set_client_name(context, max_name.c_str()));
    ASSERT_STREQ(max_name.c_str(), aeron_context_get_client_name(context));

    aeron_context_close(context);
}

TEST_F(CSystemTest, shouldBeNotifiedWhenClientIsClosed)
{
    ASSERT_TRUE(connect());
    const auto countersReader = aeron_counters_reader(m_aeron);

    aeron_context_t *context;
    aeron_t *aeron;

    ASSERT_EQ(aeron_context_init(&context), 0);
    ASSERT_EQ(aeron_init(&aeron, context), 0);

    ASSERT_EQ(aeron_start(aeron), 0);

    const std::int64_t key = 1234567890;
    const auto counterName = "test";
    aeron_async_add_counter_t *async_add_counter;
    ASSERT_EQ(0, aeron_async_add_counter(
        &async_add_counter,
        aeron,
        10001,
        (const uint8_t *)&key,
        sizeof(key),
        counterName,
        strlen(counterName))) << aeron_errmsg();

    aeron_counter_t *counter = nullptr;
    aeron_async_add_counter_poll(&counter, async_add_counter);
    while (nullptr == counter)
    {
        std::this_thread::yield();
        aeron_async_add_counter_poll(&counter, async_add_counter);
    }

    const auto clientId = aeron_client_id(aeron);
    int32_t heartbeatCounterId = AERON_NULL_COUNTER_ID;
    while (AERON_NULL_COUNTER_ID == heartbeatCounterId)
    {
        heartbeatCounterId = aeron_counters_reader_find_by_type_id_and_registration_id(
            countersReader, AERON_COUNTER_CLIENT_HEARTBEAT_TIMESTAMP_TYPE_ID, clientId);
        std::this_thread::yield();
    }

    aeron_close(aeron);
    aeron_context_close(context);

    int32_t state = AERON_COUNTER_RECORD_ALLOCATED;
    while (AERON_COUNTER_RECORD_ALLOCATED == state)
    {
        ASSERT_EQ(0, aeron_counters_reader_counter_state(countersReader, heartbeatCounterId, &state));
        std::this_thread::yield();
    }
    ASSERT_EQ(0, aeron_counter_get_acquire(aeron_counters_reader_addr(countersReader, AERON_SYSTEM_COUNTER_CLIENT_TIMEOUTS)));
}

TEST_F(CSystemTest, shouldAddAndDeleteDestinations)
{
    ASSERT_TRUE(connect());
    const auto counters = aeron_counters_reader(m_aeron);

    const auto *pub_uri = "aeron:udp?control=localhost:5555|control-mode=manual";
    const int32_t stream_id = 1001;

    aeron_async_add_publication_t *pub_async = nullptr;
    ASSERT_EQ(aeron_async_add_publication(&pub_async, m_aeron, pub_uri, stream_id), 0);
    int64_t pub_reg_id = aeron_async_add_publication_get_registration_id(pub_async);
    aeron_publication_t *publication = awaitPublicationOrError(pub_async);
    ASSERT_TRUE(publication) << aeron_errmsg();

    aeron_async_destination_t *dest_async1 = nullptr, *dest_async2 = nullptr;
    aeron_publication_async_add_destination(&dest_async1, m_aeron, publication, "aeron:udp?endpoint=localhost:7777");
    int64_t dest_reg_id1 = dest_async1->registration_id;
    EXPECT_GT(dest_reg_id1, pub_reg_id);
    aeron_publication_async_add_destination(&dest_async2, m_aeron, publication, "aeron:udp?endpoint=localhost:8888");
    int64_t dest_reg_id2 = dest_async2->registration_id;
    EXPECT_GT(dest_reg_id2, dest_async1->registration_id);
    EXPECT_TRUE(awaitDestinationOrError(dest_async1));
    EXPECT_TRUE(awaitDestinationOrError(dest_async2));

    int32_t mdc_counter_id = aeron_counters_reader_find_by_type_id_and_registration_id(
            counters, AERON_COUNTER_CHANNEL_NUM_DESTINATIONS_TYPE_ID, pub_reg_id);
    EXPECT_NE(AERON_NULL_COUNTER_ID, mdc_counter_id);
    int64_t *mdc_counter = aeron_counters_reader_addr(counters, mdc_counter_id);
    EXPECT_EQ(2, aeron_counter_get_acquire(mdc_counter));

    aeron_async_destination_t *del_by_id = nullptr;
    aeron_publication_async_remove_destination_by_id(&del_by_id, m_aeron, publication, dest_async2->registration_id);
    EXPECT_EQ(dest_reg_id2, del_by_id->destination_registration_id);
    EXPECT_TRUE(awaitDestinationOrError(del_by_id));

    // await destination removal by sender thread
    while (1 != aeron_counter_get_acquire(mdc_counter))
    {
        std::this_thread::yield();
    }

    aeron_async_destination_t *del_by_uri = nullptr;
    aeron_publication_async_remove_destination(&del_by_uri, m_aeron, publication, "aeron:udp?endpoint=localhost:7777");
    EXPECT_NE(dest_reg_id1, del_by_uri->destination_registration_id);
    EXPECT_TRUE(awaitDestinationOrError(del_by_uri));

    // await destination removal by sender thread
    while (0 != aeron_counter_get_acquire(mdc_counter))
    {
        std::this_thread::yield();
    }

    ASSERT_EQ(aeron_async_remove_publication(pub_reg_id, m_aeron, nullptr, nullptr), 0);
}

TEST_F(CSystemTest, shouldAddAndDeleteDestinationsUsingNonOriginalPublication)
{
    ASSERT_TRUE(connect());
    const auto counters = aeron_counters_reader(m_aeron);

    const auto *pub_uri = "aeron:udp?control=localhost:5555|control-mode=manual";
    const int32_t stream_id = 1001;

    aeron_async_add_publication_t *pub_async = nullptr;
    ASSERT_EQ(aeron_async_add_publication(&pub_async, m_aeron, pub_uri, stream_id), 0);
    int64_t pub_reg_id = aeron_async_add_publication_get_registration_id(pub_async);
    aeron_publication_t *original_publication = awaitPublicationOrError(pub_async);
    ASSERT_TRUE(original_publication) << aeron_errmsg();

    ASSERT_EQ(aeron_async_add_publication(&pub_async, m_aeron, pub_uri, stream_id), 0);
    int64_t pub2_reg_id = aeron_async_add_publication_get_registration_id(pub_async);
    aeron_publication_t *publication = awaitPublicationOrError(pub_async);
    ASSERT_TRUE(publication) << aeron_errmsg();

    aeron_publication_constants_t constants;
    ASSERT_EQ(0, aeron_publication_constants(publication, &constants));
    ASSERT_EQ(pub2_reg_id, constants.registration_id);
    ASSERT_EQ(pub_reg_id, constants.original_registration_id);

    aeron_async_destination_t *dest_async1 = nullptr, *dest_async2 = nullptr;
    ASSERT_EQ(0, aeron_publication_async_add_destination(
        &dest_async1, m_aeron, publication, "aeron:udp?endpoint=localhost:7777"));
    ASSERT_TRUE(awaitDestinationOrError(dest_async1)) << aeron_errmsg();
    ASSERT_EQ(0, aeron_publication_async_add_destination(
        &dest_async2, m_aeron, publication, "aeron:udp?endpoint=localhost:8888"));
    int64_t dest_reg_id2 = aeron_async_destination_get_registration_id(dest_async2);
    ASSERT_TRUE(awaitDestinationOrError(dest_async2)) << aeron_errmsg();

    int32_t mdc_counter_id = aeron_counters_reader_find_by_type_id_and_registration_id(
        counters, AERON_COUNTER_CHANNEL_NUM_DESTINATIONS_TYPE_ID, pub_reg_id);
    ASSERT_NE(AERON_NULL_COUNTER_ID, mdc_counter_id);
    int64_t *mdc_counter = aeron_counters_reader_addr(counters, mdc_counter_id);

    // await destinations being added by sender thread
    while (2 != aeron_counter_get_acquire(mdc_counter))
    {
        std::this_thread::yield();
    }

    aeron_async_destination_t *del_by_id = nullptr;
    ASSERT_EQ(0, aeron_publication_async_remove_destination_by_id(&del_by_id, m_aeron, publication, dest_reg_id2));
    ASSERT_TRUE(awaitDestinationOrError(del_by_id)) << aeron_errmsg();

    // await destination removal by sender thread
    while (1 != aeron_counter_get_acquire(mdc_counter))
    {
        std::this_thread::yield();
    }

    aeron_async_destination_t *del_by_uri = nullptr;
    ASSERT_EQ(0, aeron_publication_async_remove_destination(
        &del_by_uri, m_aeron, publication, "aeron:udp?endpoint=localhost:7777"));
    ASSERT_TRUE(awaitDestinationOrError(del_by_uri)) << aeron_errmsg();

    // await destination removal by sender thread
    while (0 != aeron_counter_get_acquire(mdc_counter))
    {
        std::this_thread::yield();
    }

    ASSERT_EQ(aeron_async_remove_publication(pub2_reg_id, m_aeron, nullptr, nullptr), 0);
    ASSERT_EQ(aeron_async_remove_publication(pub_reg_id, m_aeron, nullptr, nullptr), 0);
}

TEST_F(CSystemTest, shouldAddAndDeleteDestinationsExclusive)
{
    ASSERT_TRUE(connect());
    const auto counters = aeron_counters_reader(m_aeron);

    const auto *pub_uri = "aeron:udp?control=localhost:5555|control-mode=manual";
    const int32_t stream_id = 1001;

    aeron_async_add_exclusive_publication_t *pub_async = nullptr;
    ASSERT_EQ(aeron_async_add_exclusive_publication(&pub_async, m_aeron, pub_uri, stream_id), 0);
    int64_t pub_reg_id = aeron_async_add_exclusive_publication_get_registration_id(pub_async);
    aeron_exclusive_publication_t *publication = awaitExclusivePublicationOrError(pub_async);
    ASSERT_TRUE(publication) << aeron_errmsg();

    aeron_async_destination_t *dest_async1 = nullptr, *dest_async2 = nullptr;
    aeron_exclusive_publication_async_add_destination(&dest_async1, m_aeron, publication, "aeron:udp?endpoint=localhost:7777");
    int64_t dest_reg_id1 = dest_async1->registration_id;
    EXPECT_GT(dest_reg_id1, pub_reg_id);
    aeron_exclusive_publication_async_add_destination(&dest_async2, m_aeron, publication, "aeron:udp?endpoint=localhost:8888");
    int64_t dest_reg_id2 = dest_async2->registration_id;
    EXPECT_GT(dest_reg_id2, dest_async1->registration_id);
    EXPECT_TRUE(awaitDestinationOrError(dest_async1));
    EXPECT_TRUE(awaitDestinationOrError(dest_async2));

    int32_t mdc_counter_id = aeron_counters_reader_find_by_type_id_and_registration_id(
            counters, AERON_COUNTER_CHANNEL_NUM_DESTINATIONS_TYPE_ID, pub_reg_id);
    EXPECT_NE(AERON_NULL_COUNTER_ID, mdc_counter_id);
    int64_t *mdc_counter = aeron_counters_reader_addr(counters, mdc_counter_id);
    EXPECT_EQ(2, aeron_counter_get_acquire(mdc_counter));

    aeron_async_destination_t *del_by_id = nullptr;
    aeron_exclusive_publication_async_remove_destination_by_id(&del_by_id, m_aeron, publication, dest_async2->registration_id);
    EXPECT_EQ(dest_reg_id2, del_by_id->destination_registration_id);
    EXPECT_TRUE(awaitDestinationOrError(del_by_id));

    // await destination removal by sender thread
    while (1 != aeron_counter_get_acquire(mdc_counter))
    {
        std::this_thread::yield();
    }

    aeron_async_destination_t *del_by_uri = nullptr;
    aeron_exclusive_publication_async_remove_destination(&del_by_uri, m_aeron, publication, "aeron:udp?endpoint=localhost:7777");
    EXPECT_NE(dest_reg_id1, del_by_uri->destination_registration_id);
    EXPECT_TRUE(awaitDestinationOrError(del_by_uri));

    // await destination removal by sender thread
    while (0 != aeron_counter_get_acquire(mdc_counter))
    {
        std::this_thread::yield();
    }

    ASSERT_EQ(aeron_async_remove_publication(pub_reg_id, m_aeron, nullptr, nullptr), 0);
}

class CClientHeartbeatTest : public CSystemTestBase, public testing::Test
{
protected:
    CClientHeartbeatTest() : CSystemTestBase(
        std::vector<std::pair<std::string, std::string>>{},
        [](aeron_driver_context_t *context)
        {
            aeron_driver_context_set_counters_buffer_length(context, AERON_COUNTERS_VALUES_BUFFER_LENGTH_MIN);
        })
    {
    }
};

TEST_F(CClientHeartbeatTest, shouldFindClientHeartbeatCounterInLastCounterSlot)
{
    aeron_t *aeron = connect();
    aeron_counters_reader_t *counters_reader = aeron_counters_reader(aeron);
    const int32_t max_counter_id = aeron_counters_reader_max_counter_id(counters_reader);

    // allocate every counter id below the last one, so that the next client heartbeat counter gets the last id;
    // ids are allocated in sequence, and requests are sent in batches to keep the test fast
    int32_t counter_id = AERON_NULL_COUNTER_ID;
    while (counter_id < max_counter_id - 1)
    {
        aeron_async_add_counter_t *asyncs[128];
        const int32_t batch_size = std::min<int32_t>(128, max_counter_id - 1 - counter_id);

        for (int32_t i = 0; i < batch_size; i++)
        {
            ASSERT_EQ(0, aeron_async_add_counter(&asyncs[i], aeron, 1001, nullptr, 0, "filler", 6)) << aeron_errmsg();
        }

        for (int32_t i = 0; i < batch_size; i++)
        {
            aeron_counter_t *counter = awaitCounterOrError(asyncs[i]);
            ASSERT_NE(nullptr, counter) << aeron_errmsg();

            aeron_counter_constants_t constants;
            aeron_counter_constants(counter, &constants);
            counter_id = std::max(counter_id, constants.counter_id);
        }
    }
    ASSERT_EQ(max_counter_id - 1, counter_id);

    aeron_context_t *context = nullptr;
    aeron_t *client = nullptr;
    ASSERT_EQ(0, aeron_context_init(&context)) << aeron_errmsg();
    ASSERT_EQ(0, aeron_init(&client, context)) << aeron_errmsg();
    ASSERT_EQ(0, aeron_start(client)) << aeron_errmsg();

    // a subscription registers the client with the driver before any other counter is allocated
    aeron_async_add_subscription_t *async_sub = nullptr;
    ASSERT_EQ(0, aeron_async_add_subscription(
        &async_sub, client, AERON_IPC_CHANNEL, STREAM_ID, nullptr, nullptr, nullptr, nullptr)) << aeron_errmsg();
    ASSERT_NE(nullptr, awaitSubscriptionOrError(async_sub)) << aeron_errmsg();

    int32_t type_id;
    int64_t registration_id;
    ASSERT_EQ(0, aeron_counters_reader_counter_type_id(counters_reader, max_counter_id, &type_id));
    ASSERT_EQ(AERON_COUNTER_CLIENT_HEARTBEAT_TIMESTAMP_TYPE_ID, type_id);
    ASSERT_EQ(0, aeron_counters_reader_counter_registration_id(counters_reader, max_counter_id, &registration_id));
    ASSERT_EQ(aeron_client_id(client), registration_id);

    // once the client finds its heartbeat counter, it appends its name and version to the counter label
    char label[AERON_COUNTER_MAX_LABEL_LENGTH + 1] = {};
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (nullptr == strstr(label, " version=") && std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        const int length = aeron_counters_reader_counter_label(counters_reader, max_counter_id, label, sizeof(label) - 1);
        label[length < 0 ? 0 : length] = '\0';
    }

    EXPECT_NE(nullptr, strstr(label, " version=")) << label;

    aeron_close(client);
    aeron_context_close(context);
}

TEST_P(CSystemTest, shouldValidatePublicationVectorCapacityAgainst)
{
    aeron_driver_context_t *context = nullptr;
    aeron_driver_t *driver = nullptr;
    char aeron_dir[AERON_MAX_PATH] = { 0 };
    aeron_temp_filename(aeron_dir, sizeof(aeron_dir));

    ASSERT_EQ(aeron_driver_context_init(&context), 0);
    aeron_driver_context_set_dir(context, aeron_dir);
    aeron_driver_context_set_sender_io_vector_capacity(context, 2);
    aeron_driver_context_set_network_publication_max_messages_per_send(context, 5);

    EXPECT_EQ(-1, aeron_driver_init(&driver, context));
    EXPECT_EQ(nullptr, driver);
    EXPECT_EQ(EINVAL, aeron_errcode());
    EXPECT_THAT(aeron_errmsg(), HasSubstr("network_publication_max_messages_per_send may not exceed sender_io_vector_capacity (2): value=5"));

    aeron_driver_context_close(context);
}

class ClosedReceiverEndpoint : public CSystemTestBase, public testing::Test
{
protected:
    ClosedReceiverEndpoint() : CSystemTestBase(
        std::vector<std::pair<std::string, std::string>>{},
        [](aeron_driver_context_t *context)
        {
            aeron_driver_context_set_threading_mode(context, AERON_THREADING_MODE_DEDICATED);
            aeron_driver_context_set_timer_interval_ns(context, 3000000000);
        })
    {
    }
};

TEST_F(ClosedReceiverEndpoint, shouldNotReuseClosedTaggedEndpoint)
{
    const char *original_tagged_channel_uri = "aeron:udp?endpoint=localhost:4000|tags=1001";
    const char *tagged_channel_uri = "aeron:udp?tags=1001";

    ASSERT_TRUE(connect());

    aeron_async_add_subscription_t *async_sub = nullptr;
    ASSERT_EQ(0, aeron_async_add_subscription(
        &async_sub, m_aeron, original_tagged_channel_uri, STREAM_ID, nullptr, nullptr, nullptr, nullptr)) << aeron_errmsg();
    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_NE(nullptr, subscription) << aeron_errmsg();

    aeron_subscription_constants_t constants;
    aeron_subscription_constants(subscription, &constants);
    std::atomic<bool> removed(false);
    ASSERT_EQ(aeron_async_remove_subscription(constants.registration_id, m_aeron, setFlagOnClose, &removed), 0);
    while (!removed)
    {
        std::this_thread::yield();
    }

    aeron_async_add_subscription_t *async_tagged_sub = nullptr;
    ASSERT_EQ(0, aeron_async_add_subscription(
        &async_tagged_sub, m_aeron, tagged_channel_uri, STREAM_ID, nullptr, nullptr, nullptr, nullptr)) << aeron_errmsg();
    aeron_subscription_t *tagged_subscription = awaitSubscriptionOrError(async_tagged_sub);
    ASSERT_EQ(nullptr, tagged_subscription);
    ASSERT_EQ(-AERON_ERROR_CODE_RESOURCE_TEMPORARILY_UNAVAILABLE, aeron_errcode()) << aeron_errmsg();
}

static std::atomic<bool> aeron_c_system_test_async_logbuffer_delay_should_block;
static std::atomic<bool> aeron_c_system_test_async_logbuffer_delay_start_block;

class BlockLogbufferCreationTest : public CSystemTestBase, public testing::Test
{
protected:
    BlockLogbufferCreationTest() : CSystemTestBase(
        std::vector<std::pair<std::string, std::string>>{},
        [](aeron_driver_context_t *context)
        {
            aeron_driver_context_set_threading_mode(context, AERON_THREADING_MODE_DEDICATED);
            aeron_driver_context_set_timer_interval_ns(context, 1000);

            aeron_free(context->receiver_idle_strategy_state);
            aeron_free((void *)context->receiver_idle_strategy_name);
            context->receiver_idle_strategy_state = nullptr;
            context->receiver_idle_strategy_name = aeron_strndup("sleep", AERON_MAX_PATH);
            context->receiver_idle_strategy_func = idleStrategySleepingIdle;

            context->raw_log_map_func = blockRawLogMapping;
        })
    {
    }

    void SetUp()
    {
        aeron_c_system_test_async_logbuffer_delay_start_block.store(false);
        aeron_c_system_test_async_logbuffer_delay_should_block.store(true);
    }

    void TearDown()
    {
        aeron_c_system_test_async_logbuffer_delay_should_block.store(false);
    }

    static void idleStrategySleepingIdle(void *state, int work_count)
    {
        aeron_nano_sleep(1000000);
    }

    static int blockRawLogMapping(
        aeron_mapped_raw_log_t *log, const char *path, bool use_sparse_file, std::uint64_t term_length, std::uint64_t page_size)
    {
        aeron_c_system_test_async_logbuffer_delay_start_block.store(true);

        while (aeron_c_system_test_async_logbuffer_delay_should_block.load())
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        return aeron_raw_log_map(log, path, use_sparse_file, term_length, page_size);
    }

    static bool sendSetupFrame()
    {
        aeron_socket_t socket = aeron_socket(AF_INET, SOCK_DGRAM, 0);
        if (-1 == socket)
        {
            return false;
        }

        struct sockaddr_in receiver_endpoint = {};
        receiver_endpoint.sin_family = AF_INET;
        receiver_endpoint.sin_port = htons(24325);
        if (1 != inet_pton(AF_INET, "127.0.0.1", &receiver_endpoint.sin_addr.s_addr))
        {
            aeron_close_socket(socket);
            return false;
        }

        if (aeron_connect(socket, (sockaddr *)&receiver_endpoint, sizeof(receiver_endpoint)) < 0)
        {
            aeron_close_socket(socket);
            return false;
        }

        uint8_t setup_buffer[sizeof(aeron_setup_header_t)];
        auto *setup_header = (aeron_setup_header_t *)setup_buffer;
        setup_header->frame_header.frame_length = sizeof(aeron_setup_header_t);
        setup_header->frame_header.version = AERON_FRAME_HEADER_VERSION;
        setup_header->frame_header.flags = 0;
        setup_header->frame_header.type = AERON_HDR_TYPE_SETUP;
        setup_header->frame_header.flags = 0;
        setup_header->term_offset = 0;
        setup_header->session_id = 1;
        setup_header->stream_id = STREAM_ID;
        setup_header->initial_term_id = 0;
        setup_header->active_term_id = 0;;
        setup_header->term_length = 65536;
        setup_header->mtu = 1408;
        setup_header->ttl = 1;

        if (aeron_send(socket, (const void *)setup_buffer, sizeof(aeron_setup_header_t), 0) != (ssize_t)sizeof(setup_buffer))
        {
            aeron_close_socket(socket);
            return false;
        }

        aeron_close_socket(socket);
        return true;
    }

    static void findNumOfReceivingEndpoints(
        int64_t value,
        int32_t id,
        int32_t type_id,
        const uint8_t *key,
        size_t key_length,
        const char *label,
        size_t label_length,
        void *clientd)
    {
        if (AERON_COUNTER_RECEIVE_CHANNEL_STATUS_TYPE_ID == type_id)
        {
            (*(int32_t *)clientd)++;
        }
    }
};

TEST_F(BlockLogbufferCreationTest, shouldNotUseFreedReceiverEndpointIfReceiverEndpointClosingDuringNativeLogbufferCreation)
{
    ASSERT_TRUE(connect());

    aeron_async_add_subscription_t *async_sub = nullptr;
    ASSERT_EQ(0, aeron_async_add_subscription(
        &async_sub, m_aeron, PUB_URI, STREAM_ID, nullptr, nullptr, nullptr, nullptr)) << aeron_errmsg();
    aeron_subscription_t *subscription = awaitSubscriptionOrError(async_sub);
    ASSERT_NE(nullptr, subscription) << aeron_errmsg();

    int64_t deadline_ms = aeron_epoch_clock() + 1000;
    aeron_counters_reader_t *counters_reader = aeron_counters_reader(m_aeron);
    int32_t num_receiving_endpoints = 0;
    while (1 != num_receiving_endpoints)
    {
        num_receiving_endpoints = 0;
        aeron_counters_reader_foreach_counter(counters_reader, findNumOfReceivingEndpoints, &num_receiving_endpoints);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_LT(aeron_epoch_clock(), deadline_ms) << "Timed out waiting for receiving endpoint counter";
    }

    ASSERT_TRUE(sendSetupFrame());
    deadline_ms = aeron_epoch_clock() + 1000;
    while (!aeron_c_system_test_async_logbuffer_delay_start_block.load())
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_LT(aeron_epoch_clock(), deadline_ms) << "Timed out waiting to map new publication image";
    }

    deadline_ms = aeron_epoch_clock() + 1000;
    std::atomic<bool> removed(false);
    aeron_subscription_constants_t constants;
    aeron_subscription_constants(subscription, &constants);
    ASSERT_EQ(aeron_async_remove_subscription(constants.registration_id, m_aeron, setFlagOnClose, &removed), 0);
    while (!removed)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_LT(aeron_epoch_clock(), deadline_ms) << "Timed out waiting to remove receive endpoint";
    }

    aeron_c_system_test_async_logbuffer_delay_should_block.store(false);

    deadline_ms = aeron_epoch_clock() + 1000;
    num_receiving_endpoints = 1;
    while (0 != num_receiving_endpoints)
    {
        num_receiving_endpoints = 0;
        aeron_counters_reader_foreach_counter(counters_reader, findNumOfReceivingEndpoints, &num_receiving_endpoints);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_LT(aeron_epoch_clock(), deadline_ms) << "Timed out waiting to release endpoints";
    }

    deadline_ms = aeron_epoch_clock() + 1000;
    aeron_subscription_t *subscription_to_ensure_receiver_rb_is_drained = nullptr;
    while (nullptr == subscription_to_ensure_receiver_rb_is_drained)
    {
        aeron_async_add_subscription_t *async_sub_to_ensure_receive_rb_is_drained = nullptr;
        ASSERT_EQ(0, aeron_async_add_subscription(
            &async_sub_to_ensure_receive_rb_is_drained, m_aeron, PUB_URI, STREAM_ID, nullptr, nullptr, nullptr, nullptr)) << aeron_errmsg();
        subscription_to_ensure_receiver_rb_is_drained = awaitSubscriptionOrError(async_sub_to_ensure_receive_rb_is_drained);
        ASSERT_LT(aeron_epoch_clock(), deadline_ms) << "Timed out waiting to add new receive endpoint";
    }

    deadline_ms = aeron_epoch_clock() + 1000;
    num_receiving_endpoints = 0;
    while (1 != num_receiving_endpoints)
    {
        num_receiving_endpoints = 0;
        aeron_counters_reader_foreach_counter(counters_reader, findNumOfReceivingEndpoints, &num_receiving_endpoints);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_LT(aeron_epoch_clock(), deadline_ms) << "Timed out waiting for receiving endpoint counter";
    }

    deadline_ms = aeron_epoch_clock() + 1000;
    std::atomic<bool> removed_to_ensure_receiver_rb_is_drained(false);
    aeron_subscription_constants_t constants_to_ensure_receiver_rb_is_drained;
    aeron_subscription_constants(subscription_to_ensure_receiver_rb_is_drained, &constants_to_ensure_receiver_rb_is_drained);
    ASSERT_EQ(aeron_async_remove_subscription(constants_to_ensure_receiver_rb_is_drained.registration_id, m_aeron, setFlagOnClose, &removed_to_ensure_receiver_rb_is_drained), 0);
    while (!removed_to_ensure_receiver_rb_is_drained)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_LT(aeron_epoch_clock(), deadline_ms) << "Timed out waiting to remove receive endpoint";
    }

    deadline_ms = aeron_epoch_clock() + 1000;
    num_receiving_endpoints = 1;
    while (0 != num_receiving_endpoints)
    {
        num_receiving_endpoints = 0;
        aeron_counters_reader_foreach_counter(counters_reader, findNumOfReceivingEndpoints, &num_receiving_endpoints);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        ASSERT_LT(aeron_epoch_clock(), deadline_ms) << "Timed out waiting to release endpoints";
    }
}

struct close_from_conductor_attempt_t
{
    aeron_t *client = nullptr;
    std::atomic<bool> attempted{ false };
    int result = 0;
    int errcode = 0;
    std::string errmsg;
};

TEST_F(CSystemTest, shouldRejectCloseFromClientConductorThreadAndStayUsable)
{
    close_from_conductor_attempt_t attempt;
    aeron_async_add_publication_t *async = nullptr;

    ASSERT_EQ(0, aeron_context_init(&m_context));

    auto on_new_publication = [](void *clientd, const char *, int32_t, int32_t, int64_t)
    {
        auto closeAttempt = static_cast<close_from_conductor_attempt_t *>(clientd);
        closeAttempt->result = aeron_close(closeAttempt->client);
        closeAttempt->errcode = aeron_errcode();
        closeAttempt->errmsg = aeron_errmsg();
        closeAttempt->attempted.store(true);
    };
    ASSERT_EQ(0, aeron_context_set_on_new_publication(m_context, on_new_publication, &attempt));

    ASSERT_EQ(0, aeron_init(&m_aeron, m_context));
    attempt.client = m_aeron;
    ASSERT_EQ(0, aeron_start(m_aeron));

    ASSERT_EQ(0, aeron_async_add_publication(&async, m_aeron, "aeron:ipc", STREAM_ID));
    const auto callbackDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!attempt.attempted.load())
    {
        // The callback may be blocked closing its own client: abort so it cannot outlive the test's state.
        if (std::chrono::steady_clock::now() > callbackDeadline)
        {
            std::fprintf(stderr, "aeron_close from on_new_publication did not return within 5s\n");
            std::abort();
        }
        std::this_thread::yield();
    }

    EXPECT_EQ(-1, attempt.result);
    EXPECT_EQ(EDEADLK, attempt.errcode);
    EXPECT_THAT(attempt.errmsg, HasSubstr("cannot be stopped from its own thread"));
    EXPECT_FALSE(aeron_is_closed(m_aeron));

    aeron_publication_t *publication = awaitPublicationOrError(async);
    ASSERT_TRUE(publication) << aeron_errmsg();

    aeron_async_add_subscription_t *asyncSub = nullptr;
    ASSERT_EQ(0, aeron_async_add_subscription(
        &asyncSub, m_aeron, "aeron:ipc", STREAM_ID, nullptr, nullptr, nullptr, nullptr));
    aeron_subscription_t *subscription = nullptr;
    const auto subscriptionDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    int poll_result;
    while (0 == (poll_result = aeron_async_add_subscription_poll(&subscription, asyncSub)))
    {
        ASSERT_LT(std::chrono::steady_clock::now(), subscriptionDeadline)
            << "client conductor stopped after the rejected close";
        std::this_thread::yield();
    }
    ASSERT_EQ(1, poll_result) << aeron_errmsg();

    EXPECT_EQ(0, aeron_subscription_close(subscription, nullptr, nullptr));
    EXPECT_EQ(0, aeron_publication_close(publication, nullptr, nullptr));
}
