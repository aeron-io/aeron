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

#include <stdio.h>
#include "reports/aeron_loss_reporter.h"
#include "util/aeron_fileutil.h"

_Static_assert(
    offsetof(aeron_loss_reporter_entry_t, total_bytes_lost) == 8,
    "offsetof(aeron_loss_reporter_entry_t, total_bytes_lost) is wrong");
_Static_assert(
    offsetof(aeron_loss_reporter_entry_t, first_observation_timestamp) == 16,
    "offsetof(aeron_loss_reporter_entry_t, first_observation_timestamp) is wrong");
_Static_assert(
    offsetof(aeron_loss_reporter_entry_t, last_observation_timestamp) == 24,
    "offsetof(aeron_loss_reporter_entry_t, last_observation_timestamp) is wrong");
_Static_assert(
    offsetof(aeron_loss_reporter_entry_t, session_id) == 32,
    "offsetof(aeron_loss_reporter_entry_t, session_id) is wrong");
_Static_assert(sizeof(aeron_loss_reporter_entry_t) == 40, "sizeof(aeron_loss_reporter_entry_t) is wrong");

int aeron_loss_reporter_init(aeron_loss_reporter_t *reporter, uint8_t *buffer, size_t length)
{
    reporter->buffer = buffer;
    reporter->next_record_offset = 0;
    reporter->capacity = length;

    return 0;
}

aeron_loss_reporter_entry_offset_t aeron_loss_reporter_create_entry(
    aeron_loss_reporter_t *reporter,
    int64_t initial_bytes_lost,
    int64_t timestamp_ms,
    int32_t session_id,
    int32_t stream_id,
    const char *channel,
    size_t channel_length,
    const char *source,
    size_t source_length)
{
    aeron_loss_reporter_entry_offset_t entry_offset = -1;
    const size_t required_capacity =
        AERON_LOSS_REPORTER_ENTRY_FIXED_DATA_LENGTH +
        AERON_ALIGN((sizeof(int32_t) + channel_length), sizeof(int32_t)) +
        (sizeof(int32_t) + source_length);

    if (required_capacity <= (reporter->capacity - reporter->next_record_offset))
    {
        uint8_t *ptr = reporter->buffer + reporter->next_record_offset;
        aeron_loss_reporter_entry_t *entry = (aeron_loss_reporter_entry_t *)ptr;

        entry->total_bytes_lost = initial_bytes_lost;
        entry->first_observation_timestamp = timestamp_ms;
        entry->last_observation_timestamp = timestamp_ms;
        entry->session_id = session_id;
        entry->stream_id = stream_id;

        ptr += AERON_LOSS_REPORTER_ENTRY_FIXED_DATA_LENGTH;
        *(int32_t *)ptr = (int32_t)channel_length;
        ptr += sizeof(int32_t);
        memcpy(ptr, channel, channel_length);

        ptr += AERON_ALIGN(channel_length, sizeof(int32_t));
        *(int32_t *)ptr = (int32_t)source_length;
        ptr += sizeof(int32_t);
        memcpy(ptr, source, source_length);

        AERON_SET_RELEASE(entry->observation_count, 1);

        entry_offset = (aeron_loss_reporter_entry_offset_t)reporter->next_record_offset;
        reporter->next_record_offset += AERON_ALIGN(required_capacity, AERON_LOSS_REPORTER_ENTRY_ALIGNMENT);
    }
    else
    {
        AERON_SET_ERR(ENOMEM, "could not create loss report entry: %s", strerror(ENOMEM));
    }

    return entry_offset;
}

void aeron_loss_reporter_record_observation(
    aeron_loss_reporter_t *reporter,
    aeron_loss_reporter_entry_offset_t offset,
    int64_t bytes_lost,
    int64_t timestamp_ms)
{
    if (offset >= 0)
    {
        uint8_t *ptr = reporter->buffer + offset;
        aeron_loss_reporter_entry_t *entry = (aeron_loss_reporter_entry_t *)ptr;

        AERON_SET_RELEASE(entry->last_observation_timestamp, timestamp_ms);

        // this is aligned as far as usage goes. And should perform fine.
#if defined(__clang__) && defined(AERON_CPU_ARM)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Watomic-alignment"
#endif
        int64_t dest;
        AERON_GET_AND_ADD_INT64(dest, entry->total_bytes_lost, bytes_lost);
        AERON_GET_AND_ADD_INT64(dest, entry->observation_count, INT64_C(1));
        (void)dest; // silence variable 'dest' set but not used
#if defined(__clang__) && defined(AERON_CPU_ARM)
#pragma clang diagnostic pop
#endif
    }
}

int aeron_loss_reporter_resolve_filename(const char *directory, char *filename_buffer, size_t filename_buffer_length)
{
    return aeron_file_resolve(directory, AERON_LOSS_REPORT_FILE, filename_buffer, filename_buffer_length);
}

size_t aeron_loss_reporter_read(
    const uint8_t *buffer, size_t capacity, aeron_loss_reporter_read_entry_func_t entry_func, void *clientd)
{
    size_t records_read = 0;
    size_t offset = 0;

    if (capacity < AERON_LOSS_REPORTER_ENTRY_FIXED_DATA_LENGTH)
    {
        return records_read;
    }

    while (offset <= (capacity - AERON_LOSS_REPORTER_ENTRY_FIXED_DATA_LENGTH))
    {
        aeron_loss_reporter_entry_t *entry = (aeron_loss_reporter_entry_t *)(buffer + offset);

        int64_t observation_count;
        AERON_GET_ACQUIRE(observation_count, entry->observation_count);
        if (observation_count <= 0)
        {
            break;
        }

        size_t channel_offset = offset + AERON_LOSS_REPORTER_ENTRY_FIXED_DATA_LENGTH;
        if (channel_offset + sizeof(int32_t) > capacity)
        {
            break;
        }

        int32_t channel_length = *(int32_t *)(buffer + channel_offset);
        size_t remaining_capacity_at_channel = capacity - (channel_offset + sizeof(int32_t));
        if (channel_length < 0 || (size_t)channel_length > remaining_capacity_at_channel)
        {
            break;
        }
        const char *channel = (const char *)(buffer + channel_offset + sizeof(int32_t));

        size_t source_offset = channel_offset + AERON_ALIGN(sizeof(int32_t) + channel_length, sizeof(int32_t));
        if (source_offset + sizeof(int32_t) > capacity)
        {
            break;
        }

        int32_t source_length = *(int32_t *)(buffer + source_offset);
        size_t remaining_capacity_at_source = capacity - (source_offset + sizeof(int32_t));
        if (source_length < 0 || (size_t)source_length > remaining_capacity_at_source)
        {
            break;
        }
        const char *source = (const char *)(buffer + source_offset + sizeof(int32_t));

        int64_t total_bytes_lost;
        AERON_GET_ACQUIRE(total_bytes_lost, entry->total_bytes_lost);

        int64_t last_observation_timestamp;
        AERON_GET_ACQUIRE(last_observation_timestamp, entry->last_observation_timestamp);

        ++records_read;

        entry_func(
            clientd,
            observation_count,
            total_bytes_lost,
            entry->first_observation_timestamp,
            last_observation_timestamp,
            entry->session_id,
            entry->stream_id,
            channel,
            channel_length,
            source,
            source_length);

        const size_t record_length =
            AERON_LOSS_REPORTER_ENTRY_FIXED_DATA_LENGTH +
            AERON_ALIGN((sizeof(int32_t) + channel_length), sizeof(int32_t)) +
            (sizeof(int32_t) + source_length);
        offset += AERON_ALIGN(record_length, AERON_LOSS_REPORTER_ENTRY_ALIGNMENT);
    }

    return records_read;
}
