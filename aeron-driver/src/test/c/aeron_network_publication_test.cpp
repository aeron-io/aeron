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

#include <array>
#include <gtest/gtest.h>

extern "C"
{
#include "aeron_network_publication.h"
#include "media/aeron_send_channel_endpoint.h"
#include "aeron_test_udp_bindings.h"
#include "aeron_driver_sender.h"
#include "aeron_position.h"
#include "concurrent/aeron_mpsc_rb.h"

int aeron_driver_ensure_dir_is_recreated(aeron_driver_context_t *context);
}

#define CAPACITY (32 * 1024)

typedef std::array<std::uint8_t, CAPACITY> buffer_t;
typedef std::array<std::uint8_t, 4 * CAPACITY> buffer_4x_t;
typedef struct log_buffer_info_stct
{
    aeron_mapped_raw_log_t mapped_raw_log;
    char log_file_name[AERON_MAX_PATH];
}
log_buffer_info_t;

class NetworkPublicationTest : public testing::Test
{
protected:
    void SetUp() override
    {
        aeron_test_udp_bindings_load(&m_transport_bindings);
        aeron_default_name_resolver_supplier(&m_resolver, nullptr, nullptr);

        aeron_driver_context_init(&m_context);
        aeron_driver_context_set_dir_delete_on_start(m_context, true);
        aeron_driver_context_set_congestioncontrol_supplier(
            m_context, aeron_static_window_congestion_control_strategy_supplier);
        aeron_driver_context_set_udp_channel_transport_bindings(m_context, &m_transport_bindings);

        aeron_counters_manager_init(
            &m_counters_manager,
            m_counter_meta_buffer.data(), m_counter_meta_buffer.size(),
            m_counter_value_buffer.data(), m_counter_value_buffer.size(),
            &m_cached_clock,
            1000);

        aeron_system_counters_init(&m_system_counters, &m_counters_manager);

        aeron_distinct_error_log_init(
            &m_error_log, m_error_log_buffer.data(), m_error_log_buffer.size(), aeron_epoch_clock);

        aeron_driver_sender_init(&m_sender, m_context, &m_system_counters, nullptr);

        m_sender_proxy.sender = &m_sender;
        m_context->sender_proxy = &m_sender_proxy;
        m_context->error_log = &m_error_log;
        m_context->error_buffer = m_error_log_buffer.data();
        m_context->error_buffer_length = m_error_log_buffer.size();

        aeron_driver_ensure_dir_is_recreated(m_context);
    }

    void TearDown() override
    {
        for (auto publication : m_publications)
        {
            aeron_network_publication_close(&m_counters_manager, publication);
        }

        for (auto endpoint : m_endpoints)
        {
            aeron_send_channel_endpoint_delete(&m_counters_manager, endpoint);
        }

        for (auto log_buffer : m_log_buffers)
        {
            m_context->raw_log_free_func(&log_buffer->mapped_raw_log, log_buffer->log_file_name);
            aeron_free(log_buffer);
        }

        aeron_driver_sender_on_close(&m_sender);
        aeron_system_counters_close(&m_system_counters);
        aeron_counters_manager_close(&m_counters_manager);
        aeron_distinct_error_log_close(&m_error_log);
        aeron_driver_context_close(m_context);
    }

    aeron_send_channel_endpoint_t *createEndpoint(
            const char *uri, aeron_driver_uri_publication_params_t *params, bool is_exclusive)
    {
        aeron_udp_channel_t *channel = nullptr;
        if (0 != aeron_udp_channel_parse(strlen(uri), uri, &m_resolver, &channel, false))
        {
            return nullptr;
        }

        aeron_driver_conductor_t conductor = {};
        conductor.context = m_context;
        if (aeron_diver_uri_publication_params(&channel->uri, params, &conductor, is_exclusive) < 0)
        {
            return nullptr;
        }
        aeron_send_channel_endpoint_t *endpoint = nullptr;
        if (aeron_send_channel_endpoint_create(&endpoint, channel, params, m_context, &m_counters_manager, 1) < 0)
        {
            return nullptr;
        }
        m_endpoints.push_back(endpoint);

        return endpoint;
    }

    aeron_network_publication_t *createPublication(const char *uri)
    {
        bool is_exclusive = false;
        aeron_driver_uri_publication_params_t params = {};
        params.mtu_length = 1408;
        params.has_mtu_length = true;
        params.term_length = 65536;
        params.has_term_length = true;
        params.publication_window_length = (int32_t)(params.term_length >> 1);
        params.has_publication_window_length = true;

        aeron_send_channel_endpoint_t *endpoint = createEndpoint(uri, &params, is_exclusive);
        if (nullptr == endpoint)
        {
            return nullptr;
        }

        int64_t client_id = 8888888;
        int64_t registration_id = 1;
        int32_t stream_id = 10;
        int32_t session_id = 10;
        size_t uri_length = strlen(uri);

        aeron_position_t pub_pos_position;
        aeron_position_t pub_lmt_position;
        aeron_position_t snd_pos_position;
        aeron_position_t snd_lmt_position;
        aeron_atomic_counter_t snd_bpe_counter;
        aeron_atomic_counter_t snd_naks_received_counter;

        pub_pos_position.counter_id = aeron_counter_publisher_position_allocate(
            &m_counters_manager,
            client_id,
            registration_id,
            session_id,
            stream_id,
            uri_length,
            uri,
            is_exclusive);
        pub_lmt_position.counter_id = aeron_counter_publisher_limit_allocate(
            &m_counters_manager, client_id, registration_id, session_id, stream_id, uri_length, uri);
        snd_pos_position.counter_id = aeron_counter_sender_position_allocate(
            &m_counters_manager, client_id, registration_id, session_id, stream_id, uri_length, uri);
        snd_lmt_position.counter_id = aeron_counter_sender_limit_allocate(
            &m_counters_manager, client_id, registration_id, session_id, stream_id, uri_length, uri);
        snd_bpe_counter.counter_id = aeron_counter_sender_bpe_allocate(
            &m_counters_manager, client_id, registration_id, session_id, stream_id, uri_length, uri);
        snd_naks_received_counter.counter_id = aeron_counter_sender_naks_received_allocate(
            &m_counters_manager, client_id, registration_id, session_id, stream_id, uri_length, uri);

        if (pub_pos_position.counter_id < 0 || pub_lmt_position.counter_id < 0 ||
            snd_pos_position.counter_id < 0 || snd_lmt_position.counter_id < 0 ||
            snd_bpe_counter.counter_id < 0 || snd_naks_received_counter.counter_id < 0)
        {
            return nullptr;
        }

        aeron_counters_manager_counter_owner_id(
            &m_counters_manager, pub_lmt_position.counter_id, 1);

        pub_pos_position.value_addr = aeron_counters_manager_addr(
            &m_counters_manager, pub_pos_position.counter_id);
        pub_lmt_position.value_addr = aeron_counters_manager_addr(
            &m_counters_manager, pub_lmt_position.counter_id);
        snd_pos_position.value_addr = aeron_counters_manager_addr(
            &m_counters_manager, snd_pos_position.counter_id);
        snd_lmt_position.value_addr = aeron_counters_manager_addr(
            &m_counters_manager, snd_lmt_position.counter_id);
        snd_bpe_counter.value_addr = aeron_counters_manager_addr(
            &m_counters_manager, snd_bpe_counter.counter_id);
        snd_naks_received_counter.value_addr = aeron_counters_manager_addr(
            &m_counters_manager, snd_naks_received_counter.counter_id);

        if (params.has_position)
        {
            const int64_t initial_position = aeron_logbuffer_compute_position(
                    params.term_id,
                    (int32_t)params.term_offset,
                    (size_t)aeron_number_of_trailing_zeroes((int32_t)params.term_length),
                    params.initial_term_id);

            aeron_counter_set_release(pub_pos_position.value_addr, initial_position);
            aeron_counter_set_release(pub_lmt_position.value_addr, initial_position);
            aeron_counter_set_release(snd_pos_position.value_addr, initial_position);
            aeron_counter_set_release(snd_lmt_position.value_addr, initial_position);
        }

        aeron_flow_control_strategy_t *flow_control;
        aeron_unicast_flow_control_strategy_supplier(
            &flow_control, m_context, nullptr, endpoint->conductor_fields.udp_channel, 0, 0, 0, 0, 0);

        log_buffer_info_t *log_buffer_info;
        if (aeron_alloc((void **)&log_buffer_info, sizeof(log_buffer_info_t)) < 0)
        {
            flow_control->fini(flow_control);
            return nullptr;
        }

        int path_length = aeron_network_publication_location(
            log_buffer_info->log_file_name, sizeof(log_buffer_info->log_file_name), m_context->aeron_dir, registration_id);
        if (path_length < 0)
        {
            flow_control->fini(flow_control);
            return nullptr;
        }

        if (m_context->raw_log_map_func(
            &log_buffer_info->mapped_raw_log,
            log_buffer_info->log_file_name,
            params.is_sparse,
            params.term_length,
            m_context->file_page_size,
            m_context->file_permission_mode) < 0)
        {
            aeron_free(log_buffer_info);
            flow_control->fini(flow_control);
            return nullptr;
        }

        m_log_buffers.push_back(log_buffer_info);

        aeron_network_publication_t *publication = nullptr;
        if (aeron_network_publication_create(
            &publication,
            endpoint,
            m_context,
            registration_id,
            session_id,
            stream_id,
            0,
            &pub_pos_position,
            &pub_lmt_position,
            &snd_pos_position,
            &snd_lmt_position,
            &snd_bpe_counter,
            &snd_naks_received_counter,
            flow_control,
            &params,
            is_exclusive,
            &m_system_counters,
            &log_buffer_info->mapped_raw_log,
            static_cast<size_t>(path_length),
            log_buffer_info->log_file_name) < 0)
        {
            flow_control->fini(flow_control);
            return nullptr;
        }

        m_publications.push_back(publication);

        return publication;
    }

    aeron_driver_context_t *m_context = nullptr;
private:
    aeron_clock_cache_t m_cached_clock = {};
    aeron_udp_channel_transport_bindings_t m_transport_bindings = {};
    aeron_counters_manager_t m_counters_manager = {};
    aeron_system_counters_t m_system_counters = {};
    aeron_distinct_error_log_t m_error_log = {};
    AERON_DECL_ALIGNED(buffer_t m_counter_value_buffer, 16) = {};
    AERON_DECL_ALIGNED(buffer_4x_t m_counter_meta_buffer, 16) = {};
    AERON_DECL_ALIGNED(buffer_t m_error_log_buffer, 16) = {};
    std::vector<aeron_send_channel_endpoint_t *> m_endpoints;
    std::vector<aeron_network_publication_t *> m_publications;
    std::vector<log_buffer_info_t *> m_log_buffers;
    aeron_name_resolver_t m_resolver = {};
    aeron_driver_sender_t m_sender = {};
    aeron_driver_sender_proxy_t m_sender_proxy = {};
};

TEST_F(NetworkPublicationTest, shouldSendSetupMessageInitially)
{
    aeron_network_publication_t *publication = createPublication("aeron:udp?endpoint=localhost:23245");
    ASSERT_NE(nullptr, publication) << aeron_errmsg();

    auto *test_bindings_state =
        static_cast<aeron_test_udp_bindings_state_t *>(publication->endpoint->transport.bindings_clientd);

    aeron_network_publication_send(publication, 0);

    ASSERT_EQ(1, test_bindings_state->setup_count);
}

TEST_F(NetworkPublicationTest, shouldSendHeartbeatWhileSendingPeriodicSetups)
{
    int64_t time_ns = 0;

    aeron_driver_conductor_t conductor = {};
    aeron_driver_conductor_proxy_t proxy = {};
    proxy.conductor = &conductor;
    proxy.command_queue = &m_context->conductor_command_queue;

    aeron_network_publication_t *publication = createPublication("aeron:udp?endpoint=localhost:23245");
    ASSERT_NE(nullptr, publication) << aeron_errmsg();

    auto *test_bindings_state =
        static_cast<aeron_test_udp_bindings_state_t *>(publication->endpoint->transport.bindings_clientd);

    AERON_DECL_ALIGNED(buffer_t data_buffer, 16) = {};
    sockaddr_storage sockaddr = {};

    aeron_network_publication_on_status_message(
        publication, &proxy, data_buffer.data(), sizeof(aeron_status_message_header_t), &sockaddr);
    aeron_network_publication_send(publication, time_ns);

    ASSERT_TRUE(publication->has_receivers);
    ASSERT_EQ(1, test_bindings_state->heartbeat_count);

    time_ns += (AERON_NETWORK_PUBLICATION_SETUP_TIMEOUT_NS + 10);

    aeron_network_publication_send(publication, time_ns);
    ASSERT_EQ(2, test_bindings_state->heartbeat_count);

    time_ns += (AERON_NETWORK_PUBLICATION_SETUP_TIMEOUT_NS + 10);

    aeron_network_publication_trigger_send_setup_frame(
        publication, data_buffer.data(), sizeof(aeron_status_message_header_t), &sockaddr);
    aeron_network_publication_send(publication, time_ns);
    ASSERT_EQ(1, test_bindings_state->setup_count);
    ASSERT_EQ(3, test_bindings_state->heartbeat_count);
}

static int datagrams_to_accept = 0;

static int accept_some_datagrams(
    aeron_udp_channel_data_paths_t *data_paths,
    aeron_udp_channel_transport_t *transport,
    struct sockaddr_storage *address,
    struct iovec *iov,
    size_t iov_length,
    int64_t *bytes_sent)
{
    int sent = 0;
    for (size_t i = 0; i < iov_length && sent < datagrams_to_accept; i++)
    {
        *bytes_sent += (int64_t)iov[i].iov_len;
        sent++;
    }

    return sent;
}

TEST_F(NetworkPublicationTest, shouldMoveSenderPositionPastTheDatagramsOfABatchThatWereSent)
{
    aeron_network_publication_t *publication = createPublication("aeron:udp?endpoint=localhost:23245");
    ASSERT_NE(nullptr, publication) << aeron_errmsg();

    const int32_t frame_length = 1408; // one MTU, so every datagram of the batch carries one frame
    const int32_t frame_count = 4;
    uint8_t *term_buffer = publication->mapped_raw_log->term_buffers[0].addr;
    for (int32_t i = 0; i < frame_count; i++)
    {
        auto *header = (aeron_data_header_t *)(term_buffer + (i * frame_length));
        header->frame_header.type = AERON_HDR_TYPE_DATA;
        AERON_SET_RELEASE(header->frame_header.frame_length, frame_length);
    }
    aeron_counter_set_release(publication->snd_lmt_position.value_addr, frame_count * frame_length);
    publication->max_messages_per_send = (size_t)frame_count;
    publication->endpoint->data_paths->send_func = accept_some_datagrams;
    volatile int64_t *short_sends = publication->endpoint->transport.short_sends_counter;
    const int64_t short_sends_before = aeron_counter_get_plain(short_sends);

    datagrams_to_accept = 2;
    aeron_network_publication_send(publication, 1);

    ASSERT_EQ(2 * frame_length, aeron_counter_get_plain(publication->snd_pos_position.value_addr));
    ASSERT_EQ(short_sends_before + 1, aeron_counter_get_plain(short_sends));

    datagrams_to_accept = 0;
    aeron_network_publication_send(publication, 2);

    ASSERT_EQ(2 * frame_length, aeron_counter_get_plain(publication->snd_pos_position.value_addr));

    datagrams_to_accept = frame_count;
    aeron_network_publication_send(publication, 3);

    ASSERT_EQ(frame_count * frame_length, aeron_counter_get_plain(publication->snd_pos_position.value_addr));
    ASSERT_EQ(short_sends_before + 2, aeron_counter_get_plain(short_sends));
}

TEST_F(NetworkPublicationTest, shouldCleanDirtyTermBuffersOneTermBehindTheMinConsumerPosition)
{
    const int32_t term_length = 64 * 1024;
    const int32_t publication_window_length = term_length / 2;
    const int32_t initial_term_id = 5;
    const int32_t term_id = 112004;
    const int32_t term_offset = 384;
    const int64_t initial_position = (int64_t)term_length * (term_id - initial_term_id) + term_offset;
    const std::string uri = std::string("aeron:udp?endpoint=localhost:23245")
            .append("|term-length=").append(std::to_string(term_length))
            .append("|init-term-id=").append(std::to_string(initial_term_id))
            .append("|term-id=").append(std::to_string(term_id))
            .append("|term-offset=").append(std::to_string(term_offset));
    aeron_network_publication_t *publication = createPublication(uri.c_str());
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->pub_pos_position.value_addr));
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->snd_pos_position.value_addr));
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->snd_lmt_position.value_addr));
    ASSERT_EQ(initial_position, publication->conductor_fields.clean_position);

    aeron_driver_conductor_t conductor = {};
    aeron_driver_conductor_proxy_t proxy = {};
    proxy.conductor = &conductor;
    proxy.command_queue = &m_context->conductor_command_queue;
    AERON_DECL_ALIGNED(buffer_t data_buffer, 16) = {};
    sockaddr_storage sockaddr = {};
    aeron_network_publication_on_status_message(
            publication, &proxy, data_buffer.data(), sizeof(aeron_status_message_header_t), &sockaddr);

    ASSERT_TRUE(publication->has_receivers);

    EXPECT_EQ(1, aeron_network_publication_update_pub_pos_and_lmt(publication));

    // initial pub-lmt increase
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position, publication->conductor_fields.clean_position);

    // snd-pos increase less than a term
    aeron_counter_set_release(publication->snd_pos_position.value_addr, initial_position + 4128);
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + 4128 + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position, publication->conductor_fields.clean_position);

    // snd-pos increase exactly one term
    aeron_counter_set_release(publication->snd_pos_position.value_addr, initial_position + term_length);
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + term_length + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position, publication->conductor_fields.clean_position);

    // snd-pos increase beyond a term
    aeron_counter_set_release(publication->snd_pos_position.value_addr, initial_position + term_length + 192);
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + term_length + 192 + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position + 192, publication->conductor_fields.clean_position);

    // clean the rest of the first term
    aeron_counter_set_release(publication->snd_pos_position.value_addr, initial_position + 2 * term_length + 32);
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + 2 * term_length + 32 + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position - term_offset + term_length, publication->conductor_fields.clean_position);

    // snd-pos didn't change => no op
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + 2 * term_length + 32 + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position - term_offset + term_length, publication->conductor_fields.clean_position);

    // clean the next buffer
    aeron_counter_set_release(publication->snd_pos_position.value_addr, initial_position + 2 * term_length + 8192);
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + 2 * term_length + 8192 + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position + term_length + 8192, publication->conductor_fields.clean_position);
}

TEST_F(NetworkPublicationTest, publicationLimitShouldNotCrossIntoPreviousTermIfTheEntireTermIsDirty)
{
    const int32_t term_length = 64 * 1024;
    const int32_t publication_window_length = term_length / 2;
    const int32_t initial_term_id = 5;
    const int32_t term_id = 7;
    const int32_t term_offset = 65280;
    const int64_t initial_position = (int64_t)term_length * (term_id - initial_term_id) + term_offset;
    const std::string uri = std::string("aeron:udp?endpoint=localhost:23245")
            .append("|term-length=").append(std::to_string(term_length))
            .append("|init-term-id=").append(std::to_string(initial_term_id))
            .append("|term-id=").append(std::to_string(term_id))
            .append("|term-offset=").append(std::to_string(term_offset));
    aeron_network_publication_t *publication = createPublication(uri.c_str());
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->pub_pos_position.value_addr));
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->snd_pos_position.value_addr));
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->snd_lmt_position.value_addr));
    ASSERT_EQ(initial_position, publication->conductor_fields.clean_position);

    aeron_driver_conductor_t conductor = {};
    aeron_driver_conductor_proxy_t proxy = {};
    proxy.conductor = &conductor;
    proxy.command_queue = &m_context->conductor_command_queue;
    AERON_DECL_ALIGNED(buffer_t data_buffer, 16) = {};
    sockaddr_storage sockaddr = {};
    aeron_network_publication_on_status_message(
            publication, &proxy, data_buffer.data(), sizeof(aeron_status_message_header_t), &sockaddr);

    ASSERT_TRUE(publication->has_receivers);

    EXPECT_EQ(1, aeron_network_publication_update_pub_pos_and_lmt(publication));

    // pub-lmt can be in the previous term if clean position offset is not zero
    aeron_counter_set_release(publication->snd_pos_position.value_addr, initial_position + term_length);
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + term_length + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position, publication->conductor_fields.clean_position);

    // pub-lmt cannot be in the previous term if clean position points to the start of the dirty buffer
    aeron_counter_set_release(publication->snd_pos_position.value_addr, initial_position + 2 * term_length + 64);
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + term_length + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position - term_offset + term_length, publication->conductor_fields.clean_position);

    // after cleanup the pub-lmt can move again
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + 2 * term_length + 64 + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position + term_length + 64, publication->conductor_fields.clean_position);
}

TEST_F(NetworkPublicationTest, publicationLimitShouldNotCrossIntoTheDirtyTerm)
{
    const int32_t term_length = 64 * 1024;
    const int32_t publication_window_length = term_length / 2;
    const int64_t initial_position = 0;
    const std::string uri = std::string("aeron:udp?endpoint=localhost:23245")
            .append("|term-length=").append(std::to_string(term_length));
    aeron_network_publication_t *publication = createPublication(uri.c_str());
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->pub_pos_position.value_addr));
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->snd_pos_position.value_addr));
    ASSERT_EQ(initial_position, aeron_counter_get_plain(publication->snd_lmt_position.value_addr));
    ASSERT_EQ(initial_position, publication->conductor_fields.clean_position);

    aeron_driver_conductor_t conductor = {};
    aeron_driver_conductor_proxy_t proxy = {};
    proxy.conductor = &conductor;
    proxy.command_queue = &m_context->conductor_command_queue;
    AERON_DECL_ALIGNED(buffer_t data_buffer, 16) = {};
    sockaddr_storage sockaddr = {};
    aeron_network_publication_on_status_message(
            publication, &proxy, data_buffer.data(), sizeof(aeron_status_message_header_t), &sockaddr);

    ASSERT_TRUE(publication->has_receivers);

    EXPECT_EQ(1, aeron_network_publication_update_pub_pos_and_lmt(publication));

    // initial pub-lmt
    aeron_counter_set_release(publication->snd_pos_position.value_addr, initial_position + 256);
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + 256 + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position, publication->conductor_fields.clean_position);

    // new pub-lmt intersects with the clean position
    aeron_counter_set_release(publication->snd_pos_position.value_addr, initial_position + 2 * term_length + 192 + publication_window_length);
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + 256 + publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position + term_length, publication->conductor_fields.clean_position);

    // after cleanup the pub-lmt can move again
    aeron_network_publication_update_pub_pos_and_lmt(publication);
    EXPECT_EQ(initial_position + 2 * term_length + 192 + 2 * publication_window_length, aeron_counter_get_plain(publication->pub_lmt_position.value_addr));
    EXPECT_EQ(initial_position + term_length + 192 + publication_window_length, publication->conductor_fields.clean_position);
}

typedef std::array<std::uint8_t, 4096 + AERON_RB_TRAILER_LENGTH> cmd_queue_buffer_t;

class CheckForReResolutionTest : public NetworkPublicationTest
{
protected:
    void SetUp() override
    {
        NetworkPublicationTest::SetUp();
        ASSERT_EQ(0, aeron_mpsc_rb_init(&m_cmd_queue, m_cmd_queue_buffer.data(), m_cmd_queue_buffer.size()));
        m_conductor_proxy.command_queue = &m_cmd_queue;
        m_conductor_proxy.fail_counter = &m_fail_counter;
    }

    void TearDown() override
    {
        EXPECT_EQ(0, m_fail_counter) << "command queue should never have been full";
        NetworkPublicationTest::TearDown();
    }

    aeron_send_channel_endpoint_t *createEndpointForUri(const char *uri)
    {
        aeron_driver_uri_publication_params_t params = {};
        params.mtu_length = 1408;
        params.has_mtu_length = true;
        params.term_length = 65536;
        params.has_term_length = true;
        params.publication_window_length = (int32_t)(params.term_length >> 1);
        params.has_publication_window_length = true;
        return createEndpoint(uri, &params, false);
    }

    static void countMessage(int32_t /*type_id*/, const void * /*buffer*/, size_t /*length*/, void *clientd)
    {
        (*static_cast<int *>(clientd))++;
    }

    int drainAndCount()
    {
        int count = 0;
        aeron_mpsc_rb_read(&m_cmd_queue, countMessage, &count, 100);
        return count;
    }

    AERON_DECL_ALIGNED(cmd_queue_buffer_t m_cmd_queue_buffer, 16) = {};
    aeron_mpsc_rb_t m_cmd_queue = {};
    aeron_driver_conductor_proxy_t m_conductor_proxy = {};
    int64_t m_fail_counter = 0;
};

TEST_F(CheckForReResolutionTest, shouldSkipReResolveForResponseControlMode)
{
    auto *endpoint = createEndpointForUri(
        "aeron:udp?control-mode=response|control=127.0.0.1:10001|endpoint=127.0.0.1:10002");
    ASSERT_NE(nullptr, endpoint) << aeron_errmsg();

    const int64_t now_ns = AERON_SEND_CHANNEL_ENDPOINT_DESTINATION_TIMEOUT_NS * 2;

    ASSERT_EQ(0, aeron_send_channel_endpoint_check_for_re_resolution(endpoint, now_ns, &m_conductor_proxy));

    EXPECT_EQ(0, drainAndCount()) << "no re-resolve command should be posted for response control mode";
}

TEST_F(CheckForReResolutionTest, shouldReResolveExplicitEndpointAfterTimeout)
{
    auto *endpoint = createEndpointForUri("aeron:udp?endpoint=127.0.0.1:10002");
    ASSERT_NE(nullptr, endpoint) << aeron_errmsg();

    const int64_t now_ns = AERON_SEND_CHANNEL_ENDPOINT_DESTINATION_TIMEOUT_NS * 2;

    ASSERT_EQ(0, aeron_send_channel_endpoint_check_for_re_resolution(endpoint, now_ns, &m_conductor_proxy));

    EXPECT_EQ(1, drainAndCount());
}
