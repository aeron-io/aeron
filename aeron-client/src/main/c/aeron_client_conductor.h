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

#ifndef AERON_C_CLIENT_CONDUCTOR_H
#define AERON_C_CLIENT_CONDUCTOR_H

#include "concurrent/aeron_mpsc_concurrent_array_queue.h"
#include "concurrent/aeron_broadcast_receiver.h"
#include "concurrent/aeron_mpsc_rb.h"
#include "command/aeron_control_protocol.h"
#include "aeronc.h"
#include "concurrent/aeron_counters_manager.h"
#include "collections/aeron_array_to_ptr_hash_map.h"
#include "collections/aeron_int64_to_ptr_hash_map.h"

#define AERON_CLIENT_COMMAND_QUEUE_FAIL_THRESHOLD (10)
#define AERON_CLIENT_COMMAND_RB_FAIL_THRESHOLD (10)

typedef enum aeron_client_registration_status_en
{
    AERON_CLIENT_REGISTRATION_STATUS_AWAITING,
    AERON_CLIENT_REGISTRATION_STATUS_REGISTERED,      // driven by driver
    AERON_CLIENT_REGISTRATION_STATUS_ERRORED,         // driven by driver
    AERON_CLIENT_REGISTRATION_STATUS_TIMED_OUT,       // driven by driver
    AERON_CLIENT_REGISTRATION_STATUS_POLL_COMPLETED,  // driven by client
}
aeron_client_registration_status_t;

typedef enum aeron_client_managed_resource_type_en
{
    AERON_CLIENT_MANAGED_RESOURCE_TYPE_PUBLICATION,
    AERON_CLIENT_MANAGED_RESOURCE_TYPE_EXCLUSIVE_PUBLICATION,
    AERON_CLIENT_MANAGED_RESOURCE_TYPE_SUBSCRIPTION,
    AERON_CLIENT_MANAGED_RESOURCE_TYPE_IMAGE,
    AERON_CLIENT_MANAGED_RESOURCE_TYPE_LOG_BUFFER,
    AERON_CLIENT_MANAGED_RESOURCE_TYPE_COUNTER,
    AERON_CLIENT_MANAGED_RESOURCE_TYPE_STATIC_COUNTER,
    AERON_CLIENT_MANAGED_RESOURCE_TYPE_DESTINATION,
    AERON_CLIENT_MANAGED_RESOURCE_TYPE_NEXT_AVAILABLE_SESSION_ID
}
aeron_client_managed_resource_type_t;

typedef struct aeron_client_command_base_stct
{
    int (*func)(void *clientd, void *command);
    void *item;
    aeron_client_managed_resource_type_t type;
}
aeron_client_command_base_t;

typedef struct aeron_client_remove_resource_cmd_stct
{
    aeron_client_command_base_t command_base;
    int64_t registration_id;
    aeron_notification_t on_complete;
    void *on_complete_clientd;
}
aeron_client_remove_resource_cmd_t;

typedef struct aeron_client_registering_resource_stct
{
    aeron_client_command_base_t command_base;
    union aeron_client_registering_resource_un
    {
        aeron_publication_t *publication;
        aeron_exclusive_publication_t *exclusive_publication;
        aeron_subscription_t *subscription;
        aeron_counter_t *counter;
        aeron_client_command_base_t *base_resource;
        int32_t next_session_id;
    }
    resource;

    aeron_on_available_image_t on_available_image;
    void *on_available_image_clientd;
    aeron_on_unavailable_image_t on_unavailable_image;
    void *on_unavailable_image_clientd;

    char *error_message;
    char *uri;
    int64_t destination_registration_id;
    int64_t registration_id;
    int64_t registration_deadline_ns;
    int32_t error_code;
    int32_t error_message_length;
    int32_t uri_length;
    int32_t stream_id;
    struct aeron_client_registering_counter_stct
    {
        const uint8_t *key_buffer;
        const char *label_buffer;
        uint64_t key_buffer_length;
        uint64_t label_buffer_length;
        int64_t registration_id;
        int32_t type_id;
    }
    counter;
    volatile aeron_client_registration_status_t registration_status;
    aeron_client_managed_resource_type_t type;
}
aeron_client_registering_resource_t;

typedef struct aeron_client_registering_resource_entry_stct
{
    aeron_client_registering_resource_t *resource;
}
aeron_client_registering_resource_entry_t;

typedef struct aeron_client_managed_resource_stct
{
    union aeron_client_managed_resource_un
    {
        aeron_publication_t *publication;
        aeron_exclusive_publication_t *exclusive_publication;
        aeron_subscription_t *subscription;
        aeron_image_t *image;
        aeron_counter_t *counter;
        aeron_log_buffer_t *log_buffer;
    }
    resource;
    aeron_client_managed_resource_type_t type;
    int64_t time_of_last_state_change_ns;
    int64_t registration_id;
}
aeron_client_managed_resource_t;

#define AERON_CLIENT_HANDLER_STATUS_AWAITING (0)
#define AERON_CLIENT_HANDLER_STATUS_CLIENT_TIMEOUT (1)        // race between client & conductor driven by client
#define AERON_CLIENT_HANDLER_STATUS_CONDUCTOR_PROCESSING (2)  // race between client & conductor driven by conductor
#define AERON_CLIENT_HANDLER_STATUS_CONDUCTOR_PROCESSED (3)   // driven by conductor
#define AERON_CLIENT_HANDLER_STATUS_POLL_COMPLETED (4)        // driven by client

typedef enum aeron_client_handler_cmd_type_en
{
    AERON_CLIENT_HANDLER_ADD_AVAILABLE_COUNTER,
    AERON_CLIENT_HANDLER_REMOVE_AVAILABLE_COUNTER,
    AERON_CLIENT_HANDLER_ADD_UNAVAILABLE_COUNTER,
    AERON_CLIENT_HANDLER_REMOVE_UNAVAILABLE_COUNTER,
    AERON_CLIENT_HANDLER_ADD_CLOSE_HANDLER,
    AERON_CLIENT_HANDLER_REMOVE_CLOSE_HANDLER
}
aeron_client_handler_cmd_type_t;

typedef union aeron_client_handler_un
{
    aeron_on_available_counter_t on_available_counter;
    aeron_on_unavailable_counter_t on_unavailable_counter;
    aeron_on_close_client_t on_close_handler;
}
aeron_client_handler_t;

typedef struct aeron_client_handler_cmd_stct
{
    aeron_client_command_base_t command_base;
    aeron_client_handler_t handler;
    void *clientd;
    aeron_client_handler_cmd_type_t type;
    volatile int32_t status;
}
aeron_client_handler_cmd_t;

typedef struct aeron_client_handler_cmd_entry_stct
{
    aeron_client_handler_cmd_t *handler;
}
aeron_client_handler_cmd_entry_t;

typedef struct aeron_client_conductor_stct
{
    aeron_broadcast_receiver_t to_client_buffer;
    aeron_mpsc_rb_t to_driver_buffer;
    aeron_counters_reader_t counters_reader;

    aeron_int64_to_ptr_hash_map_t log_buffer_by_id_map;
    aeron_int64_to_ptr_hash_map_t resource_by_id_map;
    aeron_array_to_ptr_hash_map_t image_by_key_map;

    struct available_counter_handlers_stct
    {
        size_t length;
        size_t capacity;
        aeron_on_available_counter_pair_t *array;
    }
    available_counter_handlers;

    struct unavailable_counter_handlers_stct
    {
        size_t length;
        size_t capacity;
        aeron_on_unavailable_counter_pair_t *array;
    }
    unavailable_counter_handlers;

    struct close_handlers_stct
    {
        size_t length;
        size_t capacity;
        aeron_on_close_client_pair_t *array;
    }
    close_handlers;

    struct lingering_resources_stct
    {
        size_t length;
        size_t capacity;
        aeron_client_managed_resource_t *array;
    }
    lingering_resources;

    struct registering_resources_stct
    {
        size_t length;
        size_t capacity;
        aeron_client_registering_resource_entry_t *array;
    }
    registering_resources;

    struct registering_handlers_stct
    {
        size_t length;
        size_t capacity;
        aeron_client_handler_cmd_entry_t *array;
    }
    registering_handlers;

    struct heartbeat_timestamp_stct
    {
        int64_t *addr;
        int32_t counter_id;
    }
    heartbeat_timestamp;

    aeron_mpsc_rb_t *command_rb;

    uint64_t driver_timeout_ms;
    uint64_t driver_timeout_ns;
    uint64_t inter_service_timeout_ns;
    uint64_t keepalive_interval_ns;
    uint64_t resource_linger_duration_ns;
    uint64_t idle_sleep_duration_ns;

    int64_t time_of_last_service_ns;
    int64_t time_of_last_keepalive_ns;

    int32_t control_protocol_version;

    int64_t client_id;
    const char* client_name;

    aeron_error_handler_t error_handler;
    void *error_handler_clientd;

    aeron_publication_error_frame_handler_t error_frame_handler;
    void *error_frame_handler_clientd;

    aeron_on_new_publication_t on_new_publication;
    void *on_new_publication_clientd;

    aeron_on_new_publication_t on_new_exclusive_publication;
    void *on_new_exclusive_publication_clientd;

    aeron_on_new_subscription_t on_new_subscription;
    void *on_new_subscription_clientd;

    aeron_clock_func_t nano_clock;
    aeron_clock_func_t epoch_clock;
    bool invoker_mode;
    bool pre_touch;
    int fatal_error_code;
    volatile bool is_closed;
}
aeron_client_conductor_t;

int aeron_client_conductor_init(aeron_client_conductor_t *conductor, aeron_context_t *context);
int aeron_client_conductor_do_work(aeron_client_conductor_t *conductor);
void aeron_client_conductor_on_close(aeron_client_conductor_t *conductor);

int aeron_client_conductor_async_add_publication(
    aeron_async_add_publication_t **async, aeron_client_conductor_t *conductor, const char *uri, int32_t stream_id);

int aeron_client_conductor_async_close_publication(
    aeron_client_conductor_t *conductor,
    aeron_publication_t *publication,
    aeron_notification_t on_close_complete,
    void *on_close_complete_clientd);

int aeron_client_conductor_async_add_exclusive_publication(
    aeron_async_add_exclusive_publication_t **async,
    aeron_client_conductor_t *conductor,
    const char *uri,
    int32_t stream_id);

int aeron_client_conductor_async_close_exclusive_publication(
    aeron_client_conductor_t *conductor,
    aeron_exclusive_publication_t *publication,
    aeron_notification_t on_close_complete,
    void *on_close_complete_clientd);

int aeron_client_conductor_async_add_subscription(
    aeron_async_add_subscription_t **async,
    aeron_client_conductor_t *conductor,
    const char *uri,
    int32_t stream_id,
    aeron_on_available_image_t on_available_image_handler,
    void *on_available_image_clientd,
    aeron_on_unavailable_image_t on_unavailable_image_handler,
    void *on_unavailable_image_clientd);

int aeron_client_conductor_async_close_subscription(
    aeron_client_conductor_t *conductor,
    aeron_subscription_t *subscription,
    aeron_notification_t on_close_complete,
    void *on_close_complete_clientd);

int aeron_client_conductor_async_remove_resource(
    int64_t registration_id,
    aeron_client_managed_resource_type_t type,
    aeron_client_conductor_t *conductor,
    aeron_notification_t on_complete,
    void *on_complete_clientd);

int aeron_client_conductor_async_add_counter(
    aeron_async_add_counter_t **async,
    aeron_client_conductor_t *conductor,
    int32_t type_id,
    const uint8_t *key_buffer,
    size_t key_buffer_length,
    const char *label_buffer,
    size_t label_buffer_length);

int aeron_client_conductor_async_close_counter(
    aeron_client_conductor_t *conductor,
    aeron_counter_t *counter,
    aeron_notification_t on_close_complete,
    void *on_close_complete_clientd);

int aeron_client_conductor_async_add_static_counter(
    aeron_async_add_counter_t **async,
    aeron_client_conductor_t *conductor,
    int32_t type_id,
    const uint8_t *key_buffer,
    size_t key_buffer_length,
    const char *label_buffer,
    size_t label_buffer_length,
    int64_t registration_id);

int aeron_client_conductor_async_add_publication_destination(
    aeron_async_destination_t **async,
    aeron_client_conductor_t *conductor,
    aeron_publication_t *publication,
    const char *uri);

int aeron_client_conductor_async_remove_publication_destination(
    aeron_async_destination_t **async,
    aeron_client_conductor_t *conductor,
    aeron_publication_t *publication,
    const char *uri);

int aeron_client_conductor_async_remove_publication_destination_by_id(
    aeron_async_destination_t **async,
    aeron_client_conductor_t *conductor,
    aeron_publication_t *publication,
    int64_t destination_registration_id);

int aeron_client_conductor_async_add_exclusive_publication_destination(
    aeron_async_destination_t **async,
    aeron_client_conductor_t *conductor,
    aeron_exclusive_publication_t *publication,
    const char *uri);

int aeron_client_conductor_async_remove_exclusive_publication_destination(
    aeron_async_destination_t **async,
    aeron_client_conductor_t *conductor,
    aeron_exclusive_publication_t *publication,
    const char *uri);

int aeron_client_conductor_async_remove_exclusive_publication_destination_by_id(
    aeron_async_destination_t **async,
    aeron_client_conductor_t *conductor,
    aeron_exclusive_publication_t *publication,
    int64_t destination_registration_id);

int aeron_client_conductor_async_add_subscription_destination(
    aeron_async_destination_t **async,
    aeron_client_conductor_t *conductor,
    aeron_subscription_t *subscription,
    const char *uri);

int aeron_client_conductor_async_remove_subscription_destination(
    aeron_async_destination_t **async,
    aeron_client_conductor_t *conductor,
    aeron_subscription_t *subscription,
    const char *uri);

int aeron_client_conductor_async_get_next_available_session_id(
    aeron_async_get_next_available_session_id_t **async,
    aeron_client_conductor_t *conductor,
    int32_t stream_id);

int aeron_client_conductor_async_handler(
    aeron_client_conductor_t *conductor,
    aeron_client_handler_cmd_type_t type,
    aeron_client_handler_t *handler,
    void *clientd);

int aeron_client_conductor_on_client_timeout(aeron_client_conductor_t *conductor, aeron_client_timeout_t *response);

int aeron_client_conductor_reject_image(
    aeron_client_conductor_t *conductor,
    int64_t image_correlation_id,
    int64_t position,
    const char *reason);

inline bool aeron_client_conductor_is_closed(aeron_client_conductor_t *conductor)
{
    bool is_closed;
    AERON_GET_ACQUIRE(is_closed, conductor->is_closed);
    return is_closed;
}

int aeron_client_conductor_async_resource_poll(
    void **resource,
    aeron_client_managed_resource_type_t resource_type,
    aeron_client_registering_resource_t *async);

#endif //AERON_C_CLIENT_CONDUCTOR_H
