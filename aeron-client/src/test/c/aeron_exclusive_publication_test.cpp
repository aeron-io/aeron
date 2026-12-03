/*
 * Copyright 2014-2026 Real Logic Limited.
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
#include <exception>
#include <string>

#include <gtest/gtest.h>

#include "aeron_client_test_utils.h"

extern "C"
{
#include "aeron_log_buffer.h"
#include "aeron_exclusive_publication.h"
#include "aeron_counters.h"
}

#define PAGE_SIZE (4 * 1024)
#define MTU_LENGTH (4 * 1024)
#define TERM_LENGTH (1024 * 1024)
#define MAX_MESSAGE_SIZE (TERM_LENGTH >> 3)
#define MAX_PAYLOAD_SIZE (MTU_LENGTH - AERON_DATA_HEADER_LENGTH)

#define PUB_URI "aeron:udp?endpoint=localhost:12345|alias=test"
#define STREAM_ID (101)
#define SESSION_ID (110)
#define REGISTRATION_ID (27)
#define CHANNEL_STATUS_INDICATOR_ID (45)
#define SUBSCRIBER_POSITION_ID (49)

using namespace aeron::test;

class ExclusivePublicationTest : public testing::Test
{
public:
    aeron_log_buffer_t *createLogBuffer()
    {
        m_filename = tempFileName();
        aeron_log_buffer_t *log_buffer = nullptr;
        createLogFile(m_filename, TERM_LENGTH, INITIAL_TERM_ID);

        if (aeron_log_buffer_create(&log_buffer, m_filename.c_str(), 1, false) < 0)
        {
            throw std::runtime_error("could not create log_buffer: " + std::string(aeron_errmsg()));
        }

        log_buffer->mapped_raw_log.term_length = TERM_LENGTH;
        auto *log_meta_data = (aeron_logbuffer_metadata_t *)log_buffer->mapped_raw_log.log_meta_data.addr;
        log_meta_data->term_length = TERM_LENGTH;
        log_meta_data->mtu_length = MTU_LENGTH;
        log_meta_data->initial_term_id = INITIAL_TERM_ID;
        log_meta_data->page_size = PAGE_SIZE;
        log_meta_data->is_connected = true;
        for (int i = 0; i < 3; i++)
        {
            memset(log_buffer->mapped_raw_log.term_buffers[i].addr, UINT8_C(0xFF), TERM_LENGTH);
        }
        aeron_logbuffer_fill_default_header(
            log_buffer->mapped_raw_log.log_meta_data.addr, SESSION_ID, STREAM_ID, INITIAL_TERM_ID);

        return log_buffer;
    }

    static aeron_exclusive_publication_t *createPublication(
        aeron_client_conductor_t *conductor,
        aeron_log_buffer_t *log_buffer,
        int32_t position_limit_counter_id,
        int64_t *position_limit_addr,
        int32_t channel_status_indicator_id,
        int64_t *channel_status_addr)
    {
        aeron_exclusive_publication_t *publication = nullptr;

        if (aeron_exclusive_publication_create(
            &publication,
            conductor,
            ::strdup(PUB_URI),
            STREAM_ID,
            SESSION_ID,
            position_limit_counter_id,
            position_limit_addr,
            channel_status_indicator_id,
            channel_status_addr,
            log_buffer,
            REGISTRATION_ID,
            REGISTRATION_ID) < 0)
        {
            throw std::runtime_error("could not create publication: " + std::string(aeron_errmsg()));
        }

        return publication;
    }

    static int64_t packTail(int32_t term_id, int32_t term_offset)
    {
        return ((int64_t)term_id << 32) | term_offset;
    }

    static int64_t reserved_value_supplier(void *clientd, uint8_t *buffer, size_t frame_length)
    {
        return (int64_t)frame_length * 19;
    }

    static int64_t frame_term_offset_reserved_value_supplier(void *clientd, uint8_t *buffer, size_t frame_length)
    {
        return reinterpret_cast<aeron_data_header_t *>(buffer)->term_offset;
    }

    aeron_data_header_t *verifyHeader(
        const aeron_mapped_buffer_t *term_buffer,
        const int32_t term_offset,
        const int32_t expected_frame_length,
        const int32_t expected_term_id,
        const uint8_t expected_flags,
        const int16_t expected_type = AERON_HDR_TYPE_DATA)
    {
        auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
        EXPECT_EQ(expected_frame_length, header->frame_header.frame_length);
        EXPECT_EQ(expected_type, header->frame_header.type);
        EXPECT_EQ(AERON_FRAME_HEADER_VERSION, header->frame_header.version);
        EXPECT_EQ(expected_flags, header->frame_header.flags);
        EXPECT_EQ(term_offset, header->term_offset);
        EXPECT_EQ(expected_term_id, header->term_id);
        EXPECT_EQ(m_publication->session_id, header->session_id);
        EXPECT_EQ(m_publication->stream_id, header->stream_id);
        return header;
    }

protected:
    aeron_client_conductor_t *m_conductor = nullptr;
    aeron_log_buffer_t *m_log_buffer = nullptr;
    aeron_logbuffer_metadata_t *m_log_meta_data = nullptr;
    aeron_exclusive_publication_t *m_publication = nullptr;
    std::string m_filename;

    int64_t *m_position_limit_addr = nullptr;
    int64_t *m_channel_status_addr = nullptr;

    static const size_t NUM_COUNTERS = 4;
    std::array<std::uint8_t, NUM_COUNTERS * AERON_COUNTERS_MANAGER_METADATA_LENGTH> m_counters_metadata = {};
    std::array<std::uint8_t, NUM_COUNTERS * AERON_COUNTERS_MANAGER_VALUE_LENGTH> m_counters_values = {};
    aeron_counters_manager_t m_counters_manager = {};
    aeron_clock_cache_t m_cached_clock = {};

    void SetUp() override
    {
        m_counters_metadata.fill(0);
        m_counters_values.fill(0);
        aeron_counters_manager_init(
            &m_counters_manager,
            m_counters_metadata.data(),
            m_counters_metadata.size(),
            m_counters_values.data(),
            m_counters_values.size(),
            &m_cached_clock,
            0);

        m_conductor = {};
        m_log_buffer = createLogBuffer();
        m_log_meta_data = reinterpret_cast<aeron_logbuffer_metadata_t *>(m_log_buffer->mapped_raw_log.log_meta_data.addr);
    }

    void createPublication(int32_t term_count, int32_t term_offset, int32_t term_id = -1)
    {
        if (-1 == term_id)
        {
            term_id = aeron_add_wrap_i32(m_log_meta_data->initial_term_id, term_count);
        }

        const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);

        m_log_meta_data->active_term_count = term_count;
        m_log_meta_data->term_tail_counters[partition_index] = packTail(term_id, term_offset);

        const int32_t position_limit_counter_id = aeron_counters_manager_allocate(
            &m_counters_manager,
            AERON_COUNTER_PUBLISHER_LIMIT_TYPE_ID,
            nullptr,
            0,
            AERON_COUNTER_PUBLISHER_LIMIT_NAME,
            sizeof(AERON_COUNTER_PUBLISHER_LIMIT_NAME));

        if (position_limit_counter_id < 0)
        {
            throw std::runtime_error("could not create counter: " + std::string(aeron_errmsg()));
        }
        m_position_limit_addr = aeron_counters_manager_addr(&m_counters_manager, position_limit_counter_id);
        aeron_counter_set_release(m_position_limit_addr, INT64_MAX);

        const int32_t channel_status_indicator_id = aeron_counters_manager_allocate(
            &m_counters_manager,
            AERON_COUNTER_SEND_CHANNEL_STATUS_TYPE_ID,
            nullptr,
            0,
            AERON_COUNTER_SEND_CHANNEL_STATUS_NAME,
            sizeof(AERON_COUNTER_SEND_CHANNEL_STATUS_NAME));
        if (channel_status_indicator_id < 0)
        {
            throw std::runtime_error("could not create counter: " + std::string(aeron_errmsg()));
        }
        m_channel_status_addr = aeron_counters_manager_addr(&m_counters_manager, channel_status_indicator_id);

        m_publication = createPublication(
            m_conductor,
            m_log_buffer,
            position_limit_counter_id,
            m_position_limit_addr,
            channel_status_indicator_id,
            m_channel_status_addr);
    }

    void TearDown() override
    {
        if (nullptr != m_publication)
        {
            aeron_exclusive_publication_delete(m_publication);
        }
        if (!m_filename.empty())
        {
            if (nullptr != m_log_buffer)
            {
                aeron_log_buffer_delete(m_log_buffer);
            }

            ::unlink(m_filename.c_str());
        }
        aeron_counters_manager_close(&m_counters_manager);
    }
};

TEST_F(ExclusivePublicationTest, offerUnfragmentedMessage)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = 16;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 4096;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    EXPECT_EQ(16781376, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    const int32_t frame_length = static_cast<int32_t>(length) + static_cast<int32_t>(AERON_DATA_HEADER_LENGTH);
    const auto header = verifyHeader(
        term_buffer,
        term_offset,
        frame_length,
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ((int64_t)frame_length * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, payload, length));
    auto next_header =
        reinterpret_cast< aeron_data_header_t *>(term_buffer->addr + term_offset + AERON_ALIGN(frame_length, AERON_FRAME_ALIGNMENT));
    EXPECT_EQ(0, next_header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, next_header->frame_header.version);
}

TEST_F(ExclusivePublicationTest, offerUnfragmentedMessageShouldSetDefaultReservedValue)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = 16;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 4096;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        nullptr,
        nullptr);

    EXPECT_EQ(16781376, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    const int32_t frame_length = static_cast<int32_t>(length) + static_cast<int32_t>(AERON_DATA_HEADER_LENGTH);
    const auto header = verifyHeader(
        term_buffer,
        term_offset,
        frame_length,
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ(AERON_DATA_HEADER_DEFAULT_RESERVED_VALUE, header->reserved_value);
    EXPECT_EQ(0, memcmp(term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, payload, length));
    auto next_header =
        reinterpret_cast< aeron_data_header_t *>(term_buffer->addr + term_offset + AERON_ALIGN(frame_length, AERON_FRAME_ALIGNMENT));
    EXPECT_EQ(0, next_header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, next_header->frame_header.version);
}

TEST_F(ExclusivePublicationTest, offerUnfragmentedMessageAtTheOfTheTerm)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t frame_length = static_cast<int32_t>(length + AERON_DATA_HEADER_LENGTH);
    const int32_t aligned_frame_length = static_cast<int32_t>(AERON_ALIGN(frame_length, AERON_FRAME_ALIGNMENT));
    const int32_t term_count = 3;
    const size_t active_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - aligned_frame_length;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    EXPECT_EQ(4194304, position);
    const aeron_mapped_buffer_t *active_term = &m_publication->log_buffer->mapped_raw_log.term_buffers[active_index];
    const aeron_mapped_buffer_t *next_term = &m_publication->log_buffer->mapped_raw_log.term_buffers[next_index];
    const auto header = verifyHeader(
        active_term,
        term_offset,
        frame_length,
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ((int64_t)frame_length * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(active_term->addr + term_offset + AERON_DATA_HEADER_LENGTH, payload, length));
    auto next_header = reinterpret_cast< aeron_data_header_t *>(next_term->addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, next_header->frame_header.version);
}

TEST_F(ExclusivePublicationTest, offerUnfragmentedMessageShouldPreZeroNextTermHeaderIfAdminAction)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = 111;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - 32;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        nullptr,
        nullptr);

    EXPECT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    auto header =
        reinterpret_cast< aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index].addr + term_offset);
    EXPECT_EQ(32, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
    const aeron_mapped_buffer_t *next_term = &m_publication->log_buffer->mapped_raw_log.term_buffers[next_index];
    auto next_header = reinterpret_cast< aeron_data_header_t *>(next_term->addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, next_header->frame_header.version);
}

TEST_F(ExclusivePublicationTest, offerFragmentedMessage)
{
    uint8_t msgBuffer[MAX_MESSAGE_SIZE];
    memset(msgBuffer, 'x', sizeof(msgBuffer));
    memset(msgBuffer + MAX_MESSAGE_SIZE / 2, 'a', MAX_MESSAGE_SIZE / 2);
    const size_t length = MAX_MESSAGE_SIZE;
    const size_t fragmented_length =
        aeron_logbuffer_compute_fragmented_length(length, MTU_LENGTH - AERON_DATA_HEADER_LENGTH);
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 512;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        msgBuffer,
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(5375520, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    // first frame
    auto header = verifyHeader(
        term_buffer,
        term_offset,
        static_cast<int32_t>(MTU_LENGTH),
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG);
    EXPECT_EQ((int64_t)MTU_LENGTH * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, msgBuffer, MTU_LENGTH - AERON_DATA_HEADER_LENGTH));

    // last frame
    const int32_t last_frame_offset =
        term_offset + static_cast<int32_t>((MAX_MESSAGE_SIZE / MAX_PAYLOAD_SIZE) * MTU_LENGTH);
    const size_t last_frame_length = AERON_ALIGN((MAX_MESSAGE_SIZE % MAX_PAYLOAD_SIZE) + AERON_DATA_HEADER_LENGTH,
        AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const size_t last_data_chunk_length = last_frame_length - AERON_DATA_HEADER_LENGTH;
    header = verifyHeader(
        term_buffer,
        last_frame_offset,
        static_cast<int32_t>(last_frame_length),
        term_id,
        AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ((int64_t)last_frame_length * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + last_frame_offset + AERON_DATA_HEADER_LENGTH,
        msgBuffer + (MAX_MESSAGE_SIZE - last_data_chunk_length), last_data_chunk_length));
    auto next_header = reinterpret_cast< aeron_data_header_t *>(term_buffer->addr + term_offset + fragmented_length);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, offerFragmentedMessageShouldPreZeroFirstFrameInNextTerm)
{
    uint8_t msgBuffer[MAX_MESSAGE_SIZE];
    memset(msgBuffer, 'x', sizeof(msgBuffer));
    memset(msgBuffer + MAX_MESSAGE_SIZE / 2, 'a', MAX_MESSAGE_SIZE / 2);
    const size_t length = MAX_MESSAGE_SIZE;
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset =
        TERM_LENGTH - aeron_logbuffer_compute_fragmented_length(length, MTU_LENGTH - AERON_DATA_HEADER_LENGTH);
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        msgBuffer,
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(6291456, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    // first frame
    auto header = verifyHeader(
        term_buffer,
        term_offset,
        static_cast<int32_t>(MTU_LENGTH),
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG);
    EXPECT_EQ((int64_t)MTU_LENGTH * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, msgBuffer, MTU_LENGTH - AERON_DATA_HEADER_LENGTH));

    // last frame
    const int32_t last_frame_offset =
        term_offset + static_cast<int32_t>((MAX_MESSAGE_SIZE / MAX_PAYLOAD_SIZE) * MTU_LENGTH);
    const size_t last_frame_length = AERON_ALIGN((MAX_MESSAGE_SIZE % MAX_PAYLOAD_SIZE) + AERON_DATA_HEADER_LENGTH,
        AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const size_t last_data_chunk_length = last_frame_length - AERON_DATA_HEADER_LENGTH;
    header = verifyHeader(
        term_buffer,
        last_frame_offset,
        static_cast<int32_t>(last_frame_length),
        term_id,
        AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ((int64_t)last_frame_length * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + last_frame_offset + AERON_DATA_HEADER_LENGTH,
        msgBuffer + (MAX_MESSAGE_SIZE - last_data_chunk_length), last_data_chunk_length));
    auto next_header =
        reinterpret_cast< aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, offerFragmentedMessageShouldPreZeroFirstFrameInNextTermUponAdminAction)
{
    uint8_t msgBuffer[MAX_MESSAGE_SIZE];
    memset(msgBuffer, 'x', sizeof(msgBuffer));
    memset(msgBuffer + MAX_MESSAGE_SIZE / 2, 'a', MAX_MESSAGE_SIZE / 2);
    const size_t length = MAX_MESSAGE_SIZE;
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - 32;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        msgBuffer,
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    auto header =
        reinterpret_cast< aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index].addr + term_offset);
    EXPECT_EQ(32, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
    auto next_header =
        reinterpret_cast< aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, offerFragmentedMessageShouldPassEachFrameToReservedValueSupplier)
{
    const int32_t frame_count = 4;
    uint8_t msgBuffer[(MAX_PAYLOAD_SIZE * (frame_count - 1)) + 100];
    memset(msgBuffer, 'x', sizeof(msgBuffer));
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 512;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        msgBuffer,
        sizeof(msgBuffer),
        frame_term_offset_reserved_value_supplier,
        nullptr);

    ASSERT_EQ(5255840, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    for (int32_t i = 0; i < frame_count; i++)
    {
        const int32_t frame_offset = term_offset + (i * MTU_LENGTH);
        const auto *header = reinterpret_cast<const aeron_data_header_t *>(term_buffer->addr + frame_offset);
        EXPECT_EQ(frame_offset, header->term_offset) << "frame " << i;
        EXPECT_EQ(frame_offset, header->reserved_value) << "frame " << i;
    }
}

TEST_F(ExclusivePublicationTest, offerFragmentedMessageShouldSetDefaultReservedValueWhenSupplierIsNull)
{
    const int32_t frame_count = 4;
    uint8_t msgBuffer[(MAX_PAYLOAD_SIZE * (frame_count - 1)) + 100];
    memset(msgBuffer, 'x', sizeof(msgBuffer));
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 512;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        msgBuffer,
        sizeof(msgBuffer),
        nullptr,
        nullptr);

    ASSERT_EQ(5255840, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    for (int32_t i = 0; i < frame_count; i++)
    {
        const int32_t frame_offset = term_offset + (i * MTU_LENGTH);
        const auto *header = reinterpret_cast<const aeron_data_header_t *>(term_buffer->addr + frame_offset);
        EXPECT_EQ(frame_offset, header->term_offset) << "frame " << i;
        EXPECT_EQ(AERON_DATA_HEADER_DEFAULT_RESERVED_VALUE, header->reserved_value) << "frame " << i;
    }
}

TEST_F(ExclusivePublicationTest, vectorOfferUnfragmentedMessage)
{
    const char *payload = "Aeron is awesome squared!";
    const size_t length = strlen(payload);
    aeron_iovec_t iov[2];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = 5;
    iov[1].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload)) + 5;
    iov[1].iov_len = length - 5;

    const int32_t term_count = 113;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 3072;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        2,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(118492224, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    const int32_t frame_length = static_cast<int32_t>(length) + static_cast<int32_t>(AERON_DATA_HEADER_LENGTH);
    const auto header = verifyHeader(
        term_buffer,
        term_offset,
        frame_length,
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ((int64_t)frame_length * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, payload, length));
    auto next_header =
        reinterpret_cast<aeron_data_header_t *>(term_buffer->addr + term_offset + AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT));
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferUnfragmentedMessageShouldPreZeroNextTermFrame)
{
    const char *payload = "Aeron is awesome squared!";
    const size_t length = strlen(payload);
    aeron_iovec_t iov[2];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = 5;
    iov[1].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload)) + 5;
    iov[1].iov_len = length - 5;
    const int32_t frame_length = static_cast<int32_t>(length) + static_cast<int32_t>(AERON_DATA_HEADER_LENGTH);
    const int32_t aligned_length = AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT);

    const int32_t term_count = 113;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - aligned_length;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        2,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(119537664, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    const auto header = verifyHeader(
        term_buffer,
        term_offset,
        frame_length,
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ((int64_t)frame_length * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, payload, length));
    auto next_header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferUnfragmentedMessageShouldPreZeroNextTermFrameUponAdminAction)
{
    const char *payload = "Aeron is awesome squared!";
    const size_t length = strlen(payload);
    aeron_iovec_t iov[2];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = 5;
    iov[1].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload)) + 5;
    iov[1].iov_len = length - 5;

    const int32_t term_count = 113;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - 32;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        2,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    auto padding_header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index].addr + term_offset);
    EXPECT_EQ(TERM_LENGTH - term_offset, padding_header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, padding_header->frame_header.type);
    auto next_header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferUnfragmentedMessageShouldSetDefaultReservedValue)
{
    const char *payload = "Aeron is awesome squared!";
    const size_t length = strlen(payload);
    aeron_iovec_t iov[2];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = 5;
    iov[1].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload)) + 5;
    iov[1].iov_len = length - 5;

    const int32_t term_count = 113;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 3072;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        2,
        nullptr,
        nullptr);

    ASSERT_EQ(118492224, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    const int32_t frame_length = static_cast<int32_t>(length) + static_cast<int32_t>(AERON_DATA_HEADER_LENGTH);
    const auto header = verifyHeader(
        term_buffer,
        term_offset,
        frame_length,
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ(AERON_DATA_HEADER_DEFAULT_RESERVED_VALUE, header->reserved_value);
    EXPECT_EQ(0, memcmp(term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, payload, length));
}

TEST_F(ExclusivePublicationTest, vectorOfferFragmentedMessage)
{
    uint8_t msgBuffer1[111];
    uint8_t msgBuffer2[222];
    uint8_t msgBuffer3[MAX_MESSAGE_SIZE - sizeof(msgBuffer1) - sizeof(msgBuffer2)];
    memset(msgBuffer1, '1', sizeof(msgBuffer1));
    memset(msgBuffer2, '2', sizeof(msgBuffer2));
    memset(msgBuffer3, 'x', sizeof(msgBuffer3));
    aeron_iovec_t iov[3];
    iov[0].iov_base = msgBuffer1;
    iov[0].iov_len = sizeof(msgBuffer1);
    iov[1].iov_base = msgBuffer2;
    iov[1].iov_len = sizeof(msgBuffer2);
    iov[2].iov_base = msgBuffer3;
    iov[2].iov_len = sizeof(msgBuffer3);
    size_t fragmented_length = aeron_logbuffer_compute_fragmented_length(
        iov[0].iov_len + iov[1].iov_len + iov[2].iov_len, MTU_LENGTH - AERON_DATA_HEADER_LENGTH);

    const int32_t term_count = 591;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 8192;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        3,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(619848736, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    // first frame
    auto header = verifyHeader(
        term_buffer,
        term_offset,
        static_cast<int32_t>(MTU_LENGTH),
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG);
    EXPECT_EQ((int64_t)MTU_LENGTH * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, msgBuffer1, sizeof(msgBuffer1)));
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH + sizeof(msgBuffer1),
        msgBuffer2,
        sizeof(msgBuffer2)));
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH + sizeof(msgBuffer1) + sizeof(msgBuffer2),
        msgBuffer3,
        MAX_PAYLOAD_SIZE - (sizeof(msgBuffer1) + sizeof(msgBuffer2))));

    // last frame
    const int32_t last_frame_offset = term_offset + (MAX_MESSAGE_SIZE / MAX_PAYLOAD_SIZE) * MTU_LENGTH;
    const size_t last_frame_length = AERON_ALIGN((MAX_MESSAGE_SIZE % MAX_PAYLOAD_SIZE) + AERON_DATA_HEADER_LENGTH,
        AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const size_t last_data_chunk_length = last_frame_length - AERON_DATA_HEADER_LENGTH;
    header = verifyHeader(
        term_buffer,
        last_frame_offset,
        static_cast<int32_t>(last_frame_length),
        term_id,
        AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ((int64_t)last_frame_length * 19, header->reserved_value);
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + last_frame_offset + AERON_DATA_HEADER_LENGTH,
        msgBuffer3 + (sizeof(msgBuffer3) - last_data_chunk_length), last_data_chunk_length));
    auto next_header =
        reinterpret_cast<aeron_data_header_t *>(term_buffer->addr + term_offset + fragmented_length);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferFragmentedMessageShouldPreZeroNextTermFrameIfEndOfTermReached)
{
    uint8_t msgBuffer1[111];
    uint8_t msgBuffer2[222];
    uint8_t msgBuffer3[MAX_MESSAGE_SIZE - sizeof(msgBuffer1) - sizeof(msgBuffer2)];
    memset(msgBuffer1, '1', sizeof(msgBuffer1));
    memset(msgBuffer2, '2', sizeof(msgBuffer2));
    memset(msgBuffer3, 'x', sizeof(msgBuffer3));
    aeron_iovec_t iov[3];
    iov[0].iov_base = msgBuffer1;
    iov[0].iov_len = sizeof(msgBuffer1);
    iov[1].iov_base = msgBuffer2;
    iov[1].iov_len = sizeof(msgBuffer2);
    iov[2].iov_base = msgBuffer3;
    iov[2].iov_len = sizeof(msgBuffer3);
    size_t fragmented_length = aeron_logbuffer_compute_fragmented_length(
        iov[0].iov_len + iov[1].iov_len + iov[2].iov_len, MTU_LENGTH - AERON_DATA_HEADER_LENGTH);

    const int32_t term_count = 591;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - fragmented_length;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        3,
        nullptr,
        nullptr);

    ASSERT_EQ(620756992, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    // first frame
    auto header = verifyHeader(
        term_buffer,
        term_offset,
        static_cast<int32_t>(MTU_LENGTH),
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG);
    EXPECT_EQ(AERON_DATA_HEADER_DEFAULT_RESERVED_VALUE, header->reserved_value);
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, msgBuffer1, sizeof(msgBuffer1)));
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH + sizeof(msgBuffer1),
        msgBuffer2,
        sizeof(msgBuffer2)));
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH + sizeof(msgBuffer1) + sizeof(msgBuffer2),
        msgBuffer3,
        MAX_PAYLOAD_SIZE - (sizeof(msgBuffer1) + sizeof(msgBuffer2))));

    // last frame
    const int32_t last_frame_offset =
        term_offset + static_cast<int32_t>((MAX_MESSAGE_SIZE / MAX_PAYLOAD_SIZE) * MTU_LENGTH);
    const size_t last_frame_length = AERON_ALIGN((MAX_MESSAGE_SIZE % MAX_PAYLOAD_SIZE) + AERON_DATA_HEADER_LENGTH,
        AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const size_t last_data_chunk_length = last_frame_length - AERON_DATA_HEADER_LENGTH;
    header = verifyHeader(
        term_buffer,
        last_frame_offset,
        static_cast<int32_t>(last_frame_length),
        term_id,
        AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ(AERON_DATA_HEADER_DEFAULT_RESERVED_VALUE, header->reserved_value);
    EXPECT_EQ(0, memcmp(
        term_buffer->addr + last_frame_offset + AERON_DATA_HEADER_LENGTH,
        msgBuffer3 + (sizeof(msgBuffer3) - last_data_chunk_length), last_data_chunk_length));
    auto next_header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferFragmentedMessageShouldPreZeroNextTermFrameIfAdminAction)
{
    uint8_t msgBuffer1[111];
    uint8_t msgBuffer2[222];
    uint8_t msgBuffer3[MAX_MESSAGE_SIZE - sizeof(msgBuffer1) - sizeof(msgBuffer2)];
    memset(msgBuffer1, '1', sizeof(msgBuffer1));
    memset(msgBuffer2, '2', sizeof(msgBuffer2));
    memset(msgBuffer3, 'x', sizeof(msgBuffer3));
    aeron_iovec_t iov[3];
    iov[0].iov_base = msgBuffer1;
    iov[0].iov_len = sizeof(msgBuffer1);
    iov[1].iov_base = msgBuffer2;
    iov[1].iov_len = sizeof(msgBuffer2);
    iov[2].iov_base = msgBuffer3;
    iov[2].iov_len = sizeof(msgBuffer3);

    const int32_t term_count = 16;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - 64;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        3,
        nullptr,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    auto header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index].addr + term_offset);
    EXPECT_EQ(64, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
    auto next_header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferFragmentedMessageShouldPassEachFrameToReservedValueSupplier)
{
    const int32_t frame_count = 4;
    uint8_t msgBuffer[(MAX_PAYLOAD_SIZE * (frame_count - 1)) + 100];
    memset(msgBuffer, 'x', sizeof(msgBuffer));
    aeron_iovec_t iov[2];
    iov[0].iov_base = msgBuffer;
    iov[0].iov_len = 333;
    iov[1].iov_base = msgBuffer + 333;
    iov[1].iov_len = sizeof(msgBuffer) - 333;
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 512;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        2,
        frame_term_offset_reserved_value_supplier,
        nullptr);

    ASSERT_EQ(5255840, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    for (int32_t i = 0; i < frame_count; i++)
    {
        const int32_t frame_offset = term_offset + (i * MTU_LENGTH);
        const auto *header = reinterpret_cast<const aeron_data_header_t *>(term_buffer->addr + frame_offset);
        EXPECT_EQ(frame_offset, header->term_offset) << "frame " << i;
        EXPECT_EQ(frame_offset, header->reserved_value) << "frame " << i;
    }
}

TEST_F(ExclusivePublicationTest, vectorOfferFragmentedMessageShouldSetDefaultReservedValue)
{
    const int32_t frame_count = 4;
    uint8_t msgBuffer[(MAX_PAYLOAD_SIZE * (frame_count - 1)) + 100];
    memset(msgBuffer, 'x', sizeof(msgBuffer));
    aeron_iovec_t iov[2];
    iov[0].iov_base = msgBuffer;
    iov[0].iov_len = 333;
    iov[1].iov_base = msgBuffer + 333;
    iov[1].iov_len = sizeof(msgBuffer) - 333;
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 512;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        2,
        nullptr,
        nullptr);

    ASSERT_EQ(5255840, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    for (int32_t i = 0; i < frame_count; i++)
    {
        const int32_t frame_offset = term_offset + (i * MTU_LENGTH);
        const auto *header = reinterpret_cast<const aeron_data_header_t *>(term_buffer->addr + frame_offset);
        EXPECT_EQ(frame_offset, header->term_offset) << "frame " << i;
        EXPECT_EQ(AERON_DATA_HEADER_DEFAULT_RESERVED_VALUE, header->reserved_value) << "frame " << i;
    }
}

TEST_F(ExclusivePublicationTest, tryClaimMaxPayloadSize)
{
    aeron_buffer_claim_t buffer_claim = {};
    const int32_t term_count = 3;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 96;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        MAX_PAYLOAD_SIZE,
        &buffer_claim);

    ASSERT_EQ(3149920, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    const auto header = verifyHeader(
        term_buffer,
        term_offset,
        -static_cast<int32_t>(MTU_LENGTH),
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ(AERON_DATA_HEADER_DEFAULT_RESERVED_VALUE, header->reserved_value);
    EXPECT_NE(nullptr, buffer_claim.frame_header);
    EXPECT_EQ(buffer_claim.frame_header + AERON_DATA_HEADER_LENGTH, buffer_claim.data);
    EXPECT_EQ(MAX_PAYLOAD_SIZE, buffer_claim.length);
    auto next_header =
        reinterpret_cast<aeron_data_header_t *>(term_buffer->addr + term_offset + MTU_LENGTH);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, tryClaimShouldPreZeroNextTermFrameWhenEndOfBufferReached)
{
    aeron_buffer_claim_t buffer_claim = {};
    const int32_t term_count = 77;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - MTU_LENGTH;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        MAX_PAYLOAD_SIZE,
        &buffer_claim);

    ASSERT_EQ(81788928, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    const auto header = verifyHeader(
        term_buffer,
        term_offset,
        -static_cast<int32_t>(MTU_LENGTH),
        term_id,
        AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG);
    EXPECT_EQ(AERON_DATA_HEADER_DEFAULT_RESERVED_VALUE, header->reserved_value);
    EXPECT_NE(nullptr, buffer_claim.frame_header);
    EXPECT_EQ(buffer_claim.frame_header + AERON_DATA_HEADER_LENGTH, buffer_claim.data);
    EXPECT_EQ(MAX_PAYLOAD_SIZE, buffer_claim.length);
    auto next_header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, tryClaimShouldPreZeroNextTermFrameUponAdminAction)
{
    aeron_buffer_claim_t buffer_claim = {};
    const int32_t term_count = 19;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - 96;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        MAX_PAYLOAD_SIZE,
        &buffer_claim);

    ASSERT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    auto header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index].addr + term_offset);
    EXPECT_EQ(96, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
    auto next_header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, offerErrorIfPublicationIsNull)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);

    createPublication(0, 0);

    const int64_t position = aeron_exclusive_publication_offer(
        nullptr,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[0];
    auto *header = (aeron_data_header_t *)(term_buffer->addr);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, offerErrorIfBufferIsNull)
{
    createPublication(0, 0);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        nullptr,
        10,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[0];
    auto *header = (aeron_data_header_t *)(term_buffer->addr);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, offerClosed)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = 16;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 4096;
    createPublication(term_count, term_offset);

    m_publication->is_closed = true;

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_CLOSED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, offerAdminActionIfMessageDoesNotFitIntoCurrentTerm)
{
    char payload[64];
    memset(payload, 'x', sizeof(payload));
    const size_t length = sizeof(payload);
    const int32_t term_offset = TERM_LENGTH - 32;
    const int32_t term_count = 16;
    createPublication(term_count, term_offset);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[0];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, offerBackPressureIfPublicationLimitReached)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = 16;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 4096;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t limit_position = aeron_logbuffer_compute_position(
        term_id, term_offset, m_publication->position_bits_to_shift, m_publication->initial_term_id);
    aeron_counter_set_release(m_position_limit_addr, limit_position);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_BACK_PRESSURED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, offerNotConnectedIfPublicationLimitReached)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = 3;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 1024;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);
    m_publication->log_meta_data->is_connected = false;
    const int64_t limit_position = aeron_logbuffer_compute_position(
        term_id, term_offset - 32, m_publication->position_bits_to_shift, m_publication->initial_term_id);
    aeron_counter_set_release(m_position_limit_addr, limit_position);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_NOT_CONNECTED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, offerMaxPositionExceededIfPublicationLimitReached)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = INT32_MAX;
    const auto term_offset = (int32_t)(TERM_LENGTH - length - 1);
    const int32_t term_id = INT32_MIN + (INITIAL_TERM_ID - 1);
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_MAX_POSITION_EXCEEDED, position);
}

TEST_F(ExclusivePublicationTest, offerMaxPositionExceededIfAlignedFrameReachesMaxPosition)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = INT32_MAX;
    const auto term_offset = (int32_t)(TERM_LENGTH - AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const int32_t term_id = INT32_MIN + (INITIAL_TERM_ID - 1);
    createPublication(term_count, term_offset, term_id);
    const int64_t limit_position = aeron_logbuffer_compute_position(
        term_id, term_offset, m_publication->position_bits_to_shift, m_publication->initial_term_id);
    aeron_counter_set_release(m_position_limit_addr, limit_position);
    ASSERT_LT(limit_position + (int64_t)length, m_publication->max_possible_position);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_MAX_POSITION_EXCEEDED, position);
}

TEST_F(ExclusivePublicationTest, offerPublicationErrorIfMessageIsLargerThanMaxMessageSize)
{
    const char *payload = "Aeron is awesome!";
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = (int32_t)TERM_LENGTH;
    const int32_t term_id = term_count + INITIAL_TERM_ID;
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        MAX_MESSAGE_SIZE + 1,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(0, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, offerAdminActionAfterRolloingOverToTheNextTerm)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t frame_length = AERON_ALIGN(length + AERON_DATA_HEADER_LENGTH, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const int32_t term_count = 51;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_partition_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = (int32_t)(TERM_LENGTH - AERON_DATA_HEADER_LENGTH - 8);
    const int32_t term_id = term_count + INITIAL_TERM_ID;
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    EXPECT_EQ(
        packTail(term_id, term_offset + frame_length),
        m_publication->log_meta_data->term_tail_counters[partition_index]);
    EXPECT_EQ(
        packTail(term_id + 1, 0),
        m_publication->log_meta_data->term_tail_counters[next_partition_index]);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_DATA_HEADER_LENGTH + 8, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, offerMaxPositionExceededAfterSuccessfulSpaceClaim)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t frame_length = AERON_ALIGN(length + AERON_DATA_HEADER_LENGTH, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const int32_t term_count = INT32_MAX;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_next_partition_index(partition_index);
    const int32_t term_offset = (int32_t)(TERM_LENGTH - AERON_DATA_HEADER_LENGTH - 8);
    const int32_t term_id = INT32_MIN + (INITIAL_TERM_ID - 1);
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    EXPECT_EQ(AERON_PUBLICATION_MAX_POSITION_EXCEEDED, position);
    EXPECT_EQ(
        packTail(term_id, term_offset + frame_length),
        m_publication->log_meta_data->term_tail_counters[partition_index]);
    auto *next_header = (aeron_data_header_t *)(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, offerMaxPossiblePosition)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t frame_length = length + AERON_DATA_HEADER_LENGTH;
    const int32_t aligned_frame_length = AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const int32_t term_count = INT32_MAX;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_next_partition_index(partition_index);
    const int32_t term_offset = TERM_LENGTH - aligned_frame_length;
    const int32_t term_id = INT32_MIN + (INITIAL_TERM_ID - 1);
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_offer(
        m_publication,
        reinterpret_cast<const uint8_t *>(payload),
        length,
        reserved_value_supplier,
        nullptr);

    EXPECT_EQ(m_publication->max_possible_position, position);
    EXPECT_EQ(
        packTail(term_id, term_offset + aligned_frame_length),
        m_publication->log_meta_data->term_tail_counters[partition_index]);
    verifyHeader(
        &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index],
        term_offset,
        frame_length,
        term_id,
        AERON_DATA_HEADER_UNFRAGMENTED,
        AERON_HDR_TYPE_DATA);
    auto *next_header = (aeron_data_header_t *)(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferErrorIfPublicationIsNull)
{
    createPublication(0, 0);

    aeron_iovec_t iov[1];

    const int64_t position = aeron_exclusive_publication_offerv(
        nullptr,
        iov,
        1,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[0];
    auto *header = (aeron_data_header_t *)(term_buffer->addr);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferErrorIfBufferIsNull)
{
    createPublication(0, 0);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        nullptr,
        10,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[0];
    auto *header = (aeron_data_header_t *)(term_buffer->addr);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferClosed)
{
    const char *payload = "Aeron is awesome squared!";
    aeron_iovec_t iov[1];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = strlen(payload);
    const int32_t term_count = 16;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 4096;
    createPublication(term_count, term_offset);

    m_publication->is_closed = true;

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        1,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_CLOSED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferBackPressureIfPublicationLimitReached)
{
    const char *payload = "Aeron is awesome squared!";
    aeron_iovec_t iov[1];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = strlen(payload);
    const int32_t term_count = 16;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 4096;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);

    const int64_t limit_position = aeron_logbuffer_compute_position(
        term_id, term_offset, m_publication->position_bits_to_shift, m_publication->initial_term_id);
    aeron_counter_set_release(m_position_limit_addr, limit_position);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        1,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_BACK_PRESSURED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferNotConnectedIfPublicationLimitReached)
{
    const char *payload = "Aeron is awesome squared!";
    aeron_iovec_t iov[1];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = strlen(payload);
    const int32_t term_count = 3;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 1024;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);
    m_publication->log_meta_data->is_connected = false;
    const int64_t limit_position = aeron_logbuffer_compute_position(
        term_id, term_offset - 32, m_publication->position_bits_to_shift, m_publication->initial_term_id);
    aeron_counter_set_release(m_position_limit_addr, limit_position);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        1,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_NOT_CONNECTED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferMaxPositionExceededIfPublicationLimitReached)
{
    const char *payload = "Test, test, test.";
    aeron_iovec_t iov[1];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = strlen(payload);
    const int32_t term_count = INT32_MAX;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = (int32_t)(TERM_LENGTH - 8);
    const int32_t term_id = INT32_MIN + (INITIAL_TERM_ID - 1);
    createPublication(term_count, term_offset, term_id);
    aeron_counter_set_release(m_position_limit_addr, 64);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        1,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_MAX_POSITION_EXCEEDED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, vectorOfferPublicationErrorIfMessageIsLargerThanMaxMessageSize)
{
    const char *payload = "Aeron is awesome vector!";
    aeron_iovec_t iov[1];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = MAX_MESSAGE_SIZE + 1;
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = (int32_t)TERM_LENGTH;
    const int32_t term_id = term_count + INITIAL_TERM_ID;
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        1,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(0, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, vectorOfferAdminActionAfterRolloingOverToTheNextTerm)
{
    const char *payload = "This does not fit into the end of the buffer...";
    const size_t length = strlen(payload);
    aeron_iovec_t iov[1];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = length;
    const int32_t frame_length = AERON_ALIGN(length + AERON_DATA_HEADER_LENGTH, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const int32_t term_count = 51;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_partition_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = (int32_t)(TERM_LENGTH - AERON_DATA_HEADER_LENGTH - 8);
    const int32_t term_id = term_count + INITIAL_TERM_ID;
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        1,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    EXPECT_EQ(
        packTail(term_id, term_offset + frame_length),
        m_publication->log_meta_data->term_tail_counters[partition_index]);
    EXPECT_EQ(
        packTail(term_id + 1, 0),
        m_publication->log_meta_data->term_tail_counters[next_partition_index]);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_DATA_HEADER_LENGTH + 8, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, vectorOfferMaxPositionExceededAfterSuccessfulSpaceClaim)
{
    const char *payload = "Aeron is awesome squared!";
    const size_t length = strlen(payload);
    aeron_iovec_t iov[1];
    iov[0].iov_base = const_cast<uint8_t *>(reinterpret_cast<const uint8_t *>(payload));
    iov[0].iov_len = length;
    const int32_t frame_length = AERON_ALIGN(length + AERON_DATA_HEADER_LENGTH, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const int32_t term_count = INT32_MAX;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = (int32_t)(TERM_LENGTH - AERON_DATA_HEADER_LENGTH - 8);
    const int32_t term_id = INT32_MIN + (INITIAL_TERM_ID - 1);
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_offerv(
        m_publication,
        iov,
        1,
        reserved_value_supplier,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_MAX_POSITION_EXCEEDED, position);
    EXPECT_EQ(
        packTail(term_id, term_offset + frame_length),
        m_publication->log_meta_data->term_tail_counters[partition_index]);
}

TEST_F(ExclusivePublicationTest, tryClaimErrorIfPublicationIsNull)
{
    createPublication(0, 0);

    aeron_buffer_claim_t buffer_claim = {};

    const int64_t position = aeron_exclusive_publication_try_claim(
        nullptr,
        1,
        &buffer_claim);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[0];
    auto *header = (aeron_data_header_t *)(term_buffer->addr);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, tryClaimErrorIfBufferIsNull)
{
    createPublication(0, 0);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        1,
        nullptr);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[0];
    auto *header = (aeron_data_header_t *)(term_buffer->addr);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, tryClaimClosed)
{
    aeron_buffer_claim_t buffer_claim = {};
    const size_t length = 5;
    const int32_t term_count = 16;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 4096;
    createPublication(term_count, term_offset);
    m_publication->is_closed = true;

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        length,
        &buffer_claim);

    ASSERT_EQ(AERON_PUBLICATION_CLOSED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, tryClaimBackPressureIfPublicationLimitReached)
{
    aeron_buffer_claim_t buffer_claim = {};
    const size_t length = 5;
    const int32_t term_count = 16;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 4096;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);
    const int64_t limit_position = aeron_logbuffer_compute_position(
        term_id, term_offset, m_publication->position_bits_to_shift, m_publication->initial_term_id);
    aeron_counter_set_release(m_position_limit_addr, limit_position);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        length,
        &buffer_claim);

    ASSERT_EQ(AERON_PUBLICATION_BACK_PRESSURED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, tryClaimNotConnectedIfPublicationLimitReached)
{
    aeron_buffer_claim_t buffer_claim = {};
    const size_t length = 5;
    const int32_t term_count = 3;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 1024;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, term_offset);
    m_publication->log_meta_data->is_connected = false;
    const int64_t limit_position = aeron_logbuffer_compute_position(
        term_id, term_offset - 32, m_publication->position_bits_to_shift, m_publication->initial_term_id);
    aeron_counter_set_release(m_position_limit_addr, limit_position);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        length,
        &buffer_claim);

    ASSERT_EQ(AERON_PUBLICATION_NOT_CONNECTED, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, tryClaimMaxPositionExceededIfPublicationLimitReached)
{
    aeron_buffer_claim_t buffer_claim = {};
    const size_t length = 5;
    const int32_t term_count = INT32_MAX;
    const int32_t term_offset = (int32_t)(TERM_LENGTH - 8);
    const int32_t term_id = INT32_MIN + (INITIAL_TERM_ID - 1);
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        length,
        &buffer_claim);

    ASSERT_EQ(AERON_PUBLICATION_MAX_POSITION_EXCEEDED, position);
}

TEST_F(ExclusivePublicationTest, tryClaimPublicationErrorIfMessageIsLargerThanMaxPayloadSize)
{
    aeron_buffer_claim_t buffer_claim = {};
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = (int32_t)TERM_LENGTH;
    const int32_t term_id = term_count + (int32_t)INITIAL_TERM_ID;
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        MAX_PAYLOAD_SIZE + 1,
        &buffer_claim);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(0, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, tryClaimAdminActionAfterRolloingOverToTheNextTerm)
{
    aeron_buffer_claim_t buffer_claim = {};
    const size_t length = 55;
    const int32_t frame_length = AERON_ALIGN(length + AERON_DATA_HEADER_LENGTH, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const int32_t term_count = 51;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_partition_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = (int32_t)(TERM_LENGTH - AERON_DATA_HEADER_LENGTH - 8);
    const int32_t term_id = term_count + (int32_t)INITIAL_TERM_ID;
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        length,
        &buffer_claim);

    ASSERT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    EXPECT_EQ(
        packTail(term_id, term_offset + frame_length),
        m_publication->log_meta_data->term_tail_counters[partition_index]);
    EXPECT_EQ(
        packTail(term_id + 1, 0),
        m_publication->log_meta_data->term_tail_counters[next_partition_index]);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)(term_buffer->addr + term_offset);
    EXPECT_EQ(AERON_DATA_HEADER_LENGTH + 8, header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_PAD, header->frame_header.type);
}

TEST_F(ExclusivePublicationTest, tryClaimMaxPositionExceededAfterSuccessfulSpaceClaim)
{
    aeron_buffer_claim_t buffer_claim = {};
    const size_t length = 19;
    const int32_t frame_length = AERON_ALIGN(length + AERON_DATA_HEADER_LENGTH, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const int32_t term_count = INT32_MAX;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = (int32_t)(TERM_LENGTH - AERON_DATA_HEADER_LENGTH - 8);
    const int32_t term_id = INT32_MIN + (INITIAL_TERM_ID - 1);
    createPublication(term_count, term_offset, term_id);

    const int64_t position = aeron_exclusive_publication_try_claim(
        m_publication,
        length,
        &buffer_claim);

    ASSERT_EQ(AERON_PUBLICATION_MAX_POSITION_EXCEEDED, position);
    EXPECT_EQ(
        packTail(term_id, term_offset + frame_length),
        m_publication->log_meta_data->term_tail_counters[partition_index]);
}

// Tests for aeron_exclusive_publication_offer_block
// These tests verify the bug fix in PR #1943 where offer_block was writing
// to offset 0 regardless of the term_offset parameter in the pre-formatted block

TEST_F(ExclusivePublicationTest, offerBlockUnfragmentedMessage)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = 27;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    const int32_t frame_length = static_cast<int32_t>(AERON_DATA_HEADER_LENGTH + length);
    const int32_t aligned_frame_length = AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    const int32_t term_offset = TERM_LENGTH - aligned_frame_length;
    createPublication(term_count, term_offset);

    // Pre-format the block as caller would do
    std::vector<uint8_t> block(aligned_frame_length);
    aeron_data_header_t *header = (aeron_data_header_t *)block.data();
    header->frame_header.frame_length = frame_length;
    header->frame_header.type = AERON_HDR_TYPE_DATA;
    header->frame_header.version = AERON_FRAME_HEADER_VERSION;
    header->frame_header.flags = AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG;
    header->term_offset = term_offset;
    header->term_id = term_id;
    header->session_id = m_publication->session_id;
    header->stream_id = m_publication->stream_id;
    header->reserved_value = 42;
    memcpy(block.data() + AERON_DATA_HEADER_LENGTH, payload, length);

    const int64_t position = aeron_exclusive_publication_offer_block(m_publication, block.data(), aligned_frame_length);
    EXPECT_EQ(29360128, position);

    EXPECT_EQ(aeron_logbuffer_compute_position(
        term_id, term_offset + aligned_frame_length, m_publication->position_bits_to_shift, m_publication->initial_term_id),
        position);

    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *written_header = reinterpret_cast<aeron_data_header_t *>(term_buffer->addr + term_offset);
    EXPECT_EQ(frame_length, written_header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_DATA, written_header->frame_header.type);
    EXPECT_EQ(term_offset, written_header->term_offset);
    EXPECT_EQ(term_id, written_header->term_id);
    EXPECT_EQ(0, memcmp(term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, payload, length));
    auto *next_header =
        reinterpret_cast<aeron_data_header_t *>(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, offerBlockMultipleBlocksInSameTerm)
{
    // This test specifically verifies the PR #1943 bug fix:
    // When offering multiple blocks in the same term with increasing offsets,
    // they should NOT overwrite each other.

    const char *payload1 = "Aeron is awesome!";
    const char *payload2 = "Aeron is indeed awesome!";
    const size_t length1 = strlen(payload1);
    const size_t length2 = strlen(payload2);

    const int32_t term_count = 7;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    const int32_t initial_offset = 512;
    createPublication(term_count, initial_offset);

    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];

    // === Offer first block ===
    const int32_t aligned_block_length1 = AERON_ALIGN(AERON_DATA_HEADER_LENGTH + length1, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    std::vector<uint8_t> block1(aligned_block_length1);
    aeron_data_header_t *header1 = (aeron_data_header_t *)block1.data();
    header1->frame_header.frame_length = AERON_DATA_HEADER_LENGTH + length1;
    header1->frame_header.type = AERON_HDR_TYPE_DATA;
    header1->frame_header.version = AERON_FRAME_HEADER_VERSION;
    header1->frame_header.flags = AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG;
    header1->term_offset = initial_offset;
    header1->term_id = term_id;
    header1->session_id = m_publication->session_id;
    header1->stream_id = m_publication->stream_id;
    header1->reserved_value = 111;
    memcpy(block1.data() + AERON_DATA_HEADER_LENGTH, payload1, length1);

    const int64_t position1 = aeron_exclusive_publication_offer_block(
        m_publication,
        block1.data(),
        aligned_block_length1);

    ASSERT_GT(position1, 0);

    // Verify first block is written at correct offset
    auto *written_header1 = (aeron_data_header_t *)(term_buffer->addr + initial_offset);
    EXPECT_EQ(AERON_DATA_HEADER_LENGTH + length1, written_header1->frame_header.frame_length);
    EXPECT_EQ(0, memcmp(term_buffer->addr + initial_offset + AERON_DATA_HEADER_LENGTH, payload1, length1));

    // === Offer second block ===
    int32_t second_offset = initial_offset + aligned_block_length1;

    // Update publication's term_offset to match second_offset for next write
    m_publication->term_offset = second_offset;

    const int32_t aligned_block_length2 = AERON_ALIGN(AERON_DATA_HEADER_LENGTH + length2, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    std::vector<uint8_t> block2(aligned_block_length2);
    aeron_data_header_t *header2 = (aeron_data_header_t *)block2.data();
    header2->frame_header.frame_length = AERON_DATA_HEADER_LENGTH + length2;
    header2->frame_header.type = AERON_HDR_TYPE_DATA;
    header2->frame_header.version = AERON_FRAME_HEADER_VERSION;
    header2->frame_header.flags = AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG;
    header2->term_offset = second_offset;  // Different offset!
    header2->term_id = term_id;
    header2->session_id = m_publication->session_id;
    header2->stream_id = m_publication->stream_id;
    header2->reserved_value = 222;
    memcpy(block2.data() + AERON_DATA_HEADER_LENGTH, payload2, length2);

    const int64_t position2 = aeron_exclusive_publication_offer_block(
        m_publication,
        block2.data(),
        aligned_block_length2);

    ASSERT_GT(position2, position1);

    // === Verify both blocks are intact (NOT overwritten) ===
    // Without PR #1943 fix, block2 would be written to offset 0,
    // overwriting block1, and block1 would be lost.

    // Check first block is STILL at correct offset and NOT overwritten
    auto *still_header1 = (aeron_data_header_t *)(term_buffer->addr + initial_offset);
    EXPECT_EQ(AERON_DATA_HEADER_LENGTH + length1, still_header1->frame_header.frame_length);
    EXPECT_EQ(111, still_header1->reserved_value);
    EXPECT_EQ(0, memcmp(term_buffer->addr + initial_offset + AERON_DATA_HEADER_LENGTH, payload1, length1));

    // Check second block is at correct offset (NOT at offset 0)
    auto *written_header2 = (aeron_data_header_t *)(term_buffer->addr + second_offset);
    EXPECT_EQ(AERON_DATA_HEADER_LENGTH + length2, written_header2->frame_header.frame_length);
    EXPECT_EQ(222, written_header2->reserved_value);
    EXPECT_EQ(0, memcmp(term_buffer->addr + second_offset + AERON_DATA_HEADER_LENGTH, payload2, length2));

    // Verify offset 0 still has original content (not overwritten by block2)
    EXPECT_EQ(0, memcmp(term_buffer->addr + initial_offset + AERON_DATA_HEADER_LENGTH, payload1, length1));
}

TEST_F(ExclusivePublicationTest, offerBlockShouldPreZeroNextTermFrameWhenEndOfBufferReached)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = 5;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 1024;
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    const int32_t frame_length = static_cast<int32_t>(AERON_DATA_HEADER_LENGTH + length);
    const int32_t aligned_frame_length = AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    createPublication(term_count, term_offset);

    // Pre-format the block as caller would do
    std::vector<uint8_t> block(aligned_frame_length);
    aeron_data_header_t *header = (aeron_data_header_t *)block.data();
    header->frame_header.frame_length = frame_length;
    header->frame_header.type = AERON_HDR_TYPE_DATA;
    header->frame_header.version = AERON_FRAME_HEADER_VERSION;
    header->frame_header.flags = AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG;
    header->term_offset = term_offset;
    header->term_id = term_id;
    header->session_id = m_publication->session_id;
    header->stream_id = m_publication->stream_id;
    header->reserved_value = 42;
    memcpy(block.data() + AERON_DATA_HEADER_LENGTH, payload, length);

    const int64_t position = aeron_exclusive_publication_offer_block(m_publication, block.data(), aligned_frame_length);
    EXPECT_EQ(5243968, position);
    EXPECT_EQ(aeron_logbuffer_compute_position(
            term_id, term_offset + aligned_frame_length, m_publication->position_bits_to_shift, m_publication->initial_term_id),
        position);

    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *written_header = reinterpret_cast<aeron_data_header_t *>(term_buffer->addr + term_offset);
    EXPECT_EQ(frame_length, written_header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_DATA, written_header->frame_header.type);
    EXPECT_EQ(term_offset, written_header->term_offset);
    EXPECT_EQ(term_id, written_header->term_id);
    EXPECT_EQ(0, memcmp(term_buffer->addr + term_offset + AERON_DATA_HEADER_LENGTH, payload, length));
    auto *next_header =
        reinterpret_cast<aeron_data_header_t *>(term_buffer->addr + term_offset + aligned_frame_length);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, offerBlockShouldReturnMaxPositionReachedWithoutRotatingTheBuffer)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = INT32_MAX;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = TERM_LENGTH;
    const int32_t term_id = aeron_add_wrap_i32(m_log_meta_data->initial_term_id, term_count);
    const int32_t frame_length = static_cast<int32_t>(AERON_DATA_HEADER_LENGTH + length);
    const int32_t aligned_frame_length = AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    createPublication(term_count, term_offset);

    std::vector<uint8_t> block(aligned_frame_length);
    aeron_data_header_t *header = (aeron_data_header_t *)block.data();
    header->frame_header.frame_length = frame_length;
    header->frame_header.type = AERON_HDR_TYPE_DATA;
    header->frame_header.version = AERON_FRAME_HEADER_VERSION;
    header->frame_header.flags = AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG;
    header->term_offset = term_offset;
    header->term_id = term_id;
    header->session_id = m_publication->session_id;
    header->stream_id = m_publication->stream_id;
    header->reserved_value = 42;
    memcpy(block.data() + AERON_DATA_HEADER_LENGTH, payload, length);
    EXPECT_EQ(packTail(term_id, term_offset), m_publication->log_meta_data->term_tail_counters[partition_index]);

    const int64_t position = aeron_exclusive_publication_offer_block(m_publication, block.data(), aligned_frame_length);
    EXPECT_EQ(AERON_PUBLICATION_MAX_POSITION_EXCEEDED, position) << aeron_errmsg();
    EXPECT_EQ(term_count, m_log_meta_data->active_term_count);
    EXPECT_EQ(INITIAL_TERM_ID, m_log_meta_data->initial_term_id);
    EXPECT_EQ(term_offset, m_publication->term_offset);
    EXPECT_EQ(term_id, m_publication->term_id);
    EXPECT_EQ(packTail(term_id, term_offset), m_publication->log_meta_data->term_tail_counters[partition_index]);
}

TEST_F(ExclusivePublicationTest, offerBlockShouldRotateTermBeforeInsert)
{
    const char *payload = "Aeron is awesome!";
    const size_t length = strlen(payload);
    const int32_t term_count = 11;
    const int32_t term_offset = TERM_LENGTH;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_id = aeron_add_wrap_i32(m_log_meta_data->initial_term_id, term_count);
    const int32_t frame_length = static_cast<int32_t>(AERON_DATA_HEADER_LENGTH + length);
    const int32_t aligned_frame_length = AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    createPublication(term_count, term_offset);

    std::vector<uint8_t> block(aligned_frame_length);
    aeron_data_header_t *header = (aeron_data_header_t *)block.data();
    header->frame_header.frame_length = frame_length;
    header->frame_header.type = AERON_HDR_TYPE_DATA;
    header->frame_header.version = AERON_FRAME_HEADER_VERSION;
    header->frame_header.flags = AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG;
    header->term_offset = 0;
    header->term_id = term_id + 1;
    header->session_id = m_publication->session_id;
    header->stream_id = m_publication->stream_id;
    header->reserved_value = 42;
    memcpy(block.data() + AERON_DATA_HEADER_LENGTH, payload, length);
    EXPECT_EQ(packTail(term_id, term_offset), m_publication->log_meta_data->term_tail_counters[partition_index]);

    const int64_t position = aeron_exclusive_publication_offer_block(m_publication, block.data(), aligned_frame_length);
    EXPECT_EQ(12582976, position);
    EXPECT_EQ(aeron_logbuffer_compute_position(
            term_id, term_offset + aligned_frame_length, m_publication->position_bits_to_shift, m_publication->initial_term_id),
        position);

    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[next_index];
    EXPECT_EQ(term_count + 1, m_log_meta_data->active_term_count);
    EXPECT_EQ(INITIAL_TERM_ID, m_log_meta_data->initial_term_id);
    EXPECT_EQ(aligned_frame_length, m_publication->term_offset);
    EXPECT_EQ(term_id + 1, m_publication->term_id);
    EXPECT_EQ(packTail(term_id + 1, aligned_frame_length), m_publication->log_meta_data->term_tail_counters[next_index]);
    auto *written_header = reinterpret_cast<aeron_data_header_t *>(term_buffer->addr);
    EXPECT_EQ(frame_length, written_header->frame_header.frame_length);
    EXPECT_EQ(AERON_HDR_TYPE_DATA, written_header->frame_header.type);
    EXPECT_EQ(0, written_header->term_offset);
    EXPECT_EQ(term_id + 1, written_header->term_id);
    EXPECT_EQ(0, memcmp(term_buffer->addr + AERON_DATA_HEADER_LENGTH, payload, length));
    auto *next_header = reinterpret_cast<aeron_data_header_t *>(term_buffer->addr + aligned_frame_length);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, offerBlockErrorIfBufferIsNull)
{
    createPublication(0, 0);

    const int64_t position = aeron_exclusive_publication_offer_block(
        m_publication,
        nullptr,
        256);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
}

TEST_F(ExclusivePublicationTest, offerBlockErrorIfPublicationIsNull)
{
    std::vector<uint8_t> block(256);
    memset(block.data(), 0, block.size());

    const int64_t position = aeron_exclusive_publication_offer_block(
        nullptr,
        block.data(),
        256);

    ASSERT_EQ(AERON_PUBLICATION_ERROR, position);
}

TEST_F(ExclusivePublicationTest, offerBlockClosed)
{
    std::vector<uint8_t> block(256);
    aeron_data_header_t *header = (aeron_data_header_t *)block.data();
    header->frame_header.frame_length = 256;
    header->frame_header.type = AERON_HDR_TYPE_DATA;
    header->frame_header.version = AERON_FRAME_HEADER_VERSION;
    header->frame_header.flags = AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG;
    header->term_offset = 0;
    header->term_id = INITIAL_TERM_ID;
    header->session_id = SESSION_ID;
    header->stream_id = STREAM_ID;
    header->reserved_value = 0;
    memset(block.data() + AERON_DATA_HEADER_LENGTH, 'X', 256 - AERON_DATA_HEADER_LENGTH);

    const int32_t term_count = 2;
    createPublication(term_count, 0);

    m_publication->is_closed = true;

    const int64_t position = aeron_exclusive_publication_offer_block(
        m_publication,
        block.data(),
        256);

    ASSERT_EQ(AERON_PUBLICATION_CLOSED, position);
}

TEST_F(ExclusivePublicationTest, offerBlockWithVariousOffsets)
{
    // Test that offer_block correctly handles blocks at different offsets
    const int32_t term_count = 3;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_id = m_log_meta_data->initial_term_id + term_count;
    createPublication(term_count, 0);

    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];

    // Test offsets: 0, 256, 512, 768
    int32_t test_offsets[] = {
        0,
        AERON_DATA_HEADER_LENGTH + 64,
        2 * (AERON_DATA_HEADER_LENGTH + 64),
        3 * (AERON_DATA_HEADER_LENGTH + 64)
    };
    uint8_t test_data[] = {'A', 'B', 'C', 'D'};

    for (int i = 0; i < 4; i++)
    {
        int32_t offset = test_offsets[i];
        uint8_t data_value = test_data[i];

        std::vector<uint8_t> block(AERON_DATA_HEADER_LENGTH + 64);
        aeron_data_header_t *header = (aeron_data_header_t *)block.data();
        header->frame_header.frame_length = AERON_DATA_HEADER_LENGTH + 64;
        header->frame_header.type = AERON_HDR_TYPE_DATA;
        header->frame_header.version = AERON_FRAME_HEADER_VERSION;
        header->frame_header.flags = AERON_DATA_HEADER_BEGIN_FLAG | AERON_DATA_HEADER_END_FLAG;
        header->term_offset = offset;
        header->term_id = term_id;
        header->session_id = m_publication->session_id;
        header->stream_id = m_publication->stream_id;
        header->reserved_value = (int64_t)data_value;
        memset(block.data() + AERON_DATA_HEADER_LENGTH, data_value, 64);

        const int64_t position = aeron_exclusive_publication_offer_block(
            m_publication,
            block.data(),
            AERON_DATA_HEADER_LENGTH + 64);

        ASSERT_GT(position, 0) << "Failed to offer block at offset " << offset;

        // Verify the block was written at the correct offset
        auto *written_header = (aeron_data_header_t *)(term_buffer->addr + offset);
        EXPECT_EQ(AERON_DATA_HEADER_LENGTH + 64, written_header->frame_header.frame_length)
            << "Block at offset " << offset << " has wrong frame length";
        EXPECT_EQ((int64_t)data_value, written_header->reserved_value)
            << "Block at offset " << offset << " has wrong reserved value";

        // Verify the payload is all the expected value
        for (int j = 0; j < 64; j++)
        {
            EXPECT_EQ(data_value, *(term_buffer->addr + offset + AERON_DATA_HEADER_LENGTH + j))
                << "Block at offset " << offset << " payload byte " << j << " is incorrect";
        }
    }
}

TEST_F(ExclusivePublicationTest, appendPaddingShouldPreZeroNextFrameInTheSameTerm)
{
    const size_t length =
        aeron_logbuffer_compute_fragmented_length(TERM_LENGTH >> 3, MAX_PAYLOAD_SIZE) - AERON_DATA_HEADER_LENGTH;
    const int32_t term_count = 19;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 128;
    const int32_t term_id = aeron_add_wrap_i32(m_log_meta_data->initial_term_id, term_count);
    const int32_t frame_length = AERON_DATA_HEADER_LENGTH + length;
    const int32_t aligned_frame_length = AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    createPublication(term_count, term_offset);
    EXPECT_EQ(packTail(term_id, term_offset), m_publication->log_meta_data->term_tail_counters[partition_index]);

    const int64_t position = aeron_exclusive_publication_append_padding(m_publication, length);
    EXPECT_EQ(20055200, position);
    EXPECT_EQ(term_count, m_log_meta_data->active_term_count);
    EXPECT_EQ(INITIAL_TERM_ID, m_log_meta_data->initial_term_id);
    EXPECT_EQ(term_offset + aligned_frame_length, m_publication->term_offset);
    EXPECT_EQ(term_id, m_publication->term_id);
    EXPECT_EQ(packTail(term_id, term_offset + aligned_frame_length), m_publication->log_meta_data->term_tail_counters[partition_index]);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    verifyHeader(term_buffer, term_offset, frame_length, term_id, AERON_DATA_HEADER_UNFRAGMENTED, AERON_HDR_TYPE_PAD);
    auto *next_header = (aeron_data_header_t *)(term_buffer->addr + term_offset + aligned_frame_length);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, appendPaddingShouldPreZeroNextTermFrameWhenPaddingEndOfTheBuffer)
{
    const size_t length = 100;
    const int32_t term_count = 19;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - 160;
    const int32_t term_id = aeron_add_wrap_i32(m_log_meta_data->initial_term_id, term_count);
    const int32_t frame_length = AERON_DATA_HEADER_LENGTH + length;
    const int32_t aligned_frame_length = AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    createPublication(term_count, term_offset);
    EXPECT_EQ(packTail(term_id, term_offset), m_publication->log_meta_data->term_tail_counters[partition_index]);

    const int64_t position = aeron_exclusive_publication_append_padding(m_publication, length);
    EXPECT_EQ(20971520, position);
    EXPECT_EQ(term_count, m_log_meta_data->active_term_count);
    EXPECT_EQ(INITIAL_TERM_ID, m_log_meta_data->initial_term_id);
    EXPECT_EQ(term_offset + aligned_frame_length, m_publication->term_offset);
    EXPECT_EQ(term_id, m_publication->term_id);
    EXPECT_EQ(packTail(term_id, term_offset + aligned_frame_length), m_publication->log_meta_data->term_tail_counters[partition_index]);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    verifyHeader(term_buffer, term_offset, frame_length, term_id, AERON_DATA_HEADER_UNFRAGMENTED, AERON_HDR_TYPE_PAD);
    auto *next_header = (aeron_data_header_t *)(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, appendPaddingShouldPreZeroNextTermFrameUponAdminAction)
{
    const size_t length = 300;
    const int32_t term_count = 19;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const size_t next_index = aeron_logbuffer_index_by_term_count(term_count + 1);
    const int32_t term_offset = TERM_LENGTH - 160;
    const int32_t term_id = aeron_add_wrap_i32(m_log_meta_data->initial_term_id, term_count);
    const int32_t frame_length = AERON_DATA_HEADER_LENGTH + length;
    const int32_t aligned_frame_length = AERON_ALIGN(frame_length, AERON_LOGBUFFER_FRAME_ALIGNMENT);
    createPublication(term_count, term_offset);
    EXPECT_EQ(packTail(term_id, term_offset), m_publication->log_meta_data->term_tail_counters[partition_index]);

    const int64_t position = aeron_exclusive_publication_append_padding(m_publication, length);
    EXPECT_EQ(AERON_PUBLICATION_ADMIN_ACTION, position);
    EXPECT_EQ(term_count + 1, m_log_meta_data->active_term_count);
    EXPECT_EQ(INITIAL_TERM_ID, m_log_meta_data->initial_term_id);
    EXPECT_EQ(0, m_publication->term_offset);
    EXPECT_EQ(term_id + 1, m_publication->term_id);
    EXPECT_EQ(packTail(term_id, term_offset + aligned_frame_length), m_publication->log_meta_data->term_tail_counters[partition_index]);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    verifyHeader(term_buffer, term_offset, 160, term_id, AERON_DATA_HEADER_UNFRAGMENTED, AERON_HDR_TYPE_PAD);
    auto *next_header = (aeron_data_header_t *)(m_publication->log_buffer->mapped_raw_log.term_buffers[next_index].addr);
    EXPECT_EQ(0, next_header->frame_header.frame_length);
}

TEST_F(ExclusivePublicationTest, appendPaddingShouldRejectInvalidLength)
{
    const size_t length =
        aeron_logbuffer_compute_fragmented_length(TERM_LENGTH >> 3, MAX_PAYLOAD_SIZE);
    const int32_t term_count = 1;
    const size_t partition_index = aeron_logbuffer_index_by_term_count(term_count);
    const int32_t term_offset = 128;
    const int32_t term_id = aeron_add_wrap_i32(m_log_meta_data->initial_term_id, term_count);
    createPublication(term_count, term_offset);
    EXPECT_EQ(packTail(term_id, term_offset), m_publication->log_meta_data->term_tail_counters[partition_index]);

    const int64_t position = aeron_exclusive_publication_append_padding(m_publication, length);
    EXPECT_EQ(AERON_PUBLICATION_ERROR, position);
    EXPECT_EQ(term_count, m_log_meta_data->active_term_count);
    EXPECT_EQ(INITIAL_TERM_ID, m_log_meta_data->initial_term_id);
    EXPECT_EQ(term_offset, m_publication->term_offset);
    EXPECT_EQ(term_id, m_publication->term_id);
    EXPECT_EQ(packTail(term_id, term_offset), m_publication->log_meta_data->term_tail_counters[partition_index]);
    const aeron_mapped_buffer_t *term_buffer = &m_publication->log_buffer->mapped_raw_log.term_buffers[partition_index];
    auto *header = (aeron_data_header_t *)term_buffer->addr;
    EXPECT_EQ(AERON_NULL_VALUE, header->frame_header.frame_length);
}
