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

#if defined(__linux__)
#define _BSD_SOURCE
#define _GNU_SOURCE
#endif

#include "aeron_driver_native_resource_agent.h"
#include "aeron_alloc.h"
#include "command/aeron_control_protocol.h"
#include "util/aeron_error.h"

typedef struct aeron_time_tracking_name_resolver_stct
{
    aeron_name_resolver_t delegate_resolver;
    aeron_driver_context_t *context;
}
aeron_time_tracking_name_resolver_t;

static int aeron_time_tracking_name_resolver_resolve(
    aeron_name_resolver_t *resolver,
    const char *name,
    const char *uri_param_name,
    bool is_re_resolution,
    struct sockaddr_storage *address)
{
    aeron_time_tracking_name_resolver_t *time_tracking_resolver = (aeron_time_tracking_name_resolver_t *)resolver->state;
    aeron_driver_context_t *context = time_tracking_resolver->context;
    int64_t begin_ns = context->nano_clock();
    aeron_duty_cycle_tracker_t *tracker = context->name_resolver_time_tracker;
    tracker->update(tracker->state, begin_ns);

    int result = time_tracking_resolver->delegate_resolver.resolve_func(
        &time_tracking_resolver->delegate_resolver,
        name,
        uri_param_name,
        is_re_resolution,
        address);

    int64_t end_ns = context->nano_clock();
    tracker->measure_and_update(tracker->state, end_ns);

    if (NULL != context->log.on_name_resolve)
    {
        struct sockaddr_storage *resolved_address = 0 <= result ? address : NULL;
        context->log.on_name_resolve(
            &time_tracking_resolver->delegate_resolver, end_ns - begin_ns, name, is_re_resolution, resolved_address);
    }

    return result;
}

static int aeron_time_tracking_name_resolver_lookup(
    aeron_name_resolver_t *resolver,
    const char *name,
    const char *uri_param_name,
    bool is_re_lookup,
    const char **resolved_name)
{
    aeron_time_tracking_name_resolver_t *time_tracking_resolver = (aeron_time_tracking_name_resolver_t *)resolver->state;
    aeron_driver_context_t *context = time_tracking_resolver->context;
    int64_t begin_ns = context->nano_clock();
    aeron_duty_cycle_tracker_t *tracker = context->name_resolver_time_tracker;
    tracker->update(tracker->state, begin_ns);

    int result = time_tracking_resolver->delegate_resolver.lookup_func(
        &time_tracking_resolver->delegate_resolver,
        name,
        uri_param_name,
        is_re_lookup,
        resolved_name);

    int64_t end_ns = context->nano_clock();
    tracker->measure_and_update(tracker->state, end_ns);

    if (NULL != context->log.on_name_lookup)
    {
        const char *result_name = 0 <= result ? *resolved_name : NULL;
        context->log.on_name_lookup(
            &time_tracking_resolver->delegate_resolver, end_ns - begin_ns, name, is_re_lookup, result_name);
    }

    return result;
}

static int aeron_time_tracking_name_resolver_start(aeron_name_resolver_t *resolver)
{
    aeron_time_tracking_name_resolver_t *time_tracking_resolver = (aeron_time_tracking_name_resolver_t *)resolver->state;
    int result = time_tracking_resolver->delegate_resolver.start_func(&time_tracking_resolver->delegate_resolver);
    if (result < 0)
    {
        AERON_APPEND_ERR("%s", "");
    }
    return result;
}

static int aeron_time_tracking_name_resolver_do_work(aeron_name_resolver_t *resolver, int64_t now_ms)
{
    aeron_time_tracking_name_resolver_t *time_tracking_resolver = (aeron_time_tracking_name_resolver_t *)resolver->state;
    return time_tracking_resolver->delegate_resolver.do_work_func(&time_tracking_resolver->delegate_resolver, now_ms);
}

static int aeron_time_tracking_name_resolver_close(aeron_name_resolver_t *resolver)
{
    aeron_time_tracking_name_resolver_t *time_tracking_resolver = (aeron_time_tracking_name_resolver_t *)resolver->state;
    time_tracking_resolver->delegate_resolver.close_func(&time_tracking_resolver->delegate_resolver);
    aeron_free(time_tracking_resolver);
    return 0;
}

static void aeron_driver_native_resource_agent_signal_error(
    aeron_driver_native_resource_agent_t *native_resource_agent,
    aeron_driver_native_resource_agent_command_result_t *result)
{
    int errcode = aeron_errcode();
    const char* errmsg = aeron_errmsg();
    size_t errmsg_len = strlen(errmsg);

    if (aeron_alloc((void **)&result->payload.error.message, errmsg_len + 1) < 0)
    {
        AERON_APPEND_ERR("%s", "failed to allocate error message");
        aeron_distinct_error_log_record(
            native_resource_agent->context->error_log, errcode, "command failed, error message unknown");
    }
    else
    {
        memcpy(result->payload.error.message, errmsg, errmsg_len);
        result->payload.error.message[errmsg_len] = '\0';
    }
    result->payload.error.code = errcode;

    aeron_err_clear();

    AERON_SET_RELEASE(result->state, AERON_DRIVER_NATIVE_RESOURCE_AGENT_COMMAND_STATE_FAILED);
}

typedef struct aeron_driver_native_resource_agent_log_buffer_stct
{
    aeron_mapped_raw_log_t *mapped_raw_log;
    const char *log_file_name;
}
aeron_driver_native_resource_agent_log_buffer_t;

static void aeron_driver_native_resource_agent_on_command(
    int32_t msg_type_id, const void *message, size_t size, void *clientd)
{
    aeron_driver_native_resource_agent_t *native_resource_agent = (aeron_driver_native_resource_agent_t *)clientd;
    switch (msg_type_id)
    {
        case AERON_DRIVER_NATIVE_RESOURCE_AGENT_COMMAND_TYPE_RESOLVE_ADDRESS:
            aeron_driver_native_resource_agent_on_resolve_address(
                native_resource_agent, (aeron_driver_native_resource_agent_proxy_cmd_resolve_address_t *)message);
            break;
        case AERON_DRIVER_NATIVE_RESOURCE_AGENT_COMMAND_TYPE_PARSE_CHANNEL:
            aeron_driver_native_resource_agent_on_parse_udp_channel(
                native_resource_agent, (aeron_driver_native_resource_agent_proxy_cmd_parse_channel_t *)message);
            break;
        case AERON_DRIVER_NATIVE_RESOURCE_AGENT_COMMAND_TYPE_FREE_LOG_BUFFER:
            aeron_driver_native_resource_agent_on_free_log_buffer(
                native_resource_agent, (aeron_driver_native_resource_agent_proxy_cmd_free_log_buffer_t *)message);
            break;
        case AERON_DRIVER_NATIVE_RESOURCE_AGENT_COMMAND_TYPE_MAP_LOG_BUFFER:
            aeron_driver_native_resource_agent_on_map_log_buffer(
                native_resource_agent, (aeron_driver_native_resource_agent_proxy_cmd_map_log_buffer_t *)message);
            break;
        default:
            aeron_distinct_error_log_record(
               native_resource_agent->context->error_log, EINVAL, "unknown command");
            break;
    }
}

static void aeron_driver_native_resource_agent_on_log_buffer_free(
    aeron_driver_native_resource_agent_t *native_resource_agent,
    aeron_mapped_raw_log_t *mapped_raw_log,
    const char *log_file_name,
    const size_t mapped_file_length)
{
    int64_t *counter = aeron_system_counter_addr(
        native_resource_agent->context->system_counters, AERON_SYSTEM_COUNTER_BYTES_CURRENTLY_MAPPED);
    aeron_counter_get_and_add_release(counter, -(int64_t) mapped_file_length);
    aeron_free(mapped_raw_log);
    aeron_free((char *)log_file_name);
}

static int aeron_driver_native_resource_agent_free_log_buffers(
    aeron_driver_native_resource_agent_t *native_resource_agent)
{
    const uint32_t limit = native_resource_agent->context->resource_free_limit;
    aeron_driver_native_resource_agent_log_buffer_t log_buffer;
    uint32_t count = 0;

    for (; count < limit; count++)
    {
        if (0 == aeron_deque_remove_first(&native_resource_agent->log_buffers_queue, (void *)&log_buffer))
        {
            break;
        }

        size_t mapped_file_length = log_buffer.mapped_raw_log->mapped_file.length;
        if (native_resource_agent->context->raw_log_free_func(log_buffer.mapped_raw_log, log_buffer.log_file_name))
        {
            aeron_driver_native_resource_agent_on_log_buffer_free(
                native_resource_agent, log_buffer.mapped_raw_log, log_buffer.log_file_name, mapped_file_length);
        }
        else
        {
            int64_t *counter = aeron_system_counter_addr(
                native_resource_agent->context->system_counters, AERON_SYSTEM_COUNTER_FREE_FAILS);
            aeron_counter_increment_release(counter);
            aeron_deque_add_last(&native_resource_agent->log_buffers_queue, (void *)&log_buffer);
        }
    }

    return (int)count;
}

void aeron_driver_native_resource_agent_on_start(void *state, const char *role_name)
{
    aeron_driver_native_resource_agent_t *native_resource_agent = (aeron_driver_native_resource_agent_t *)state;

    if (NULL != native_resource_agent->context->agent_on_start_func)
    {
        native_resource_agent->context->agent_on_start_func(native_resource_agent->context->agent_on_start_state, role_name);
    }

    if (NULL != native_resource_agent->name_resolver.start_func &&
        native_resource_agent->name_resolver.start_func(&native_resource_agent->name_resolver) < 0)
    {
        if (0 != aeron_errcode())
        {
            AERON_APPEND_ERR("%s", "failed to start name resolver");
            aeron_distinct_error_log_record(
                native_resource_agent->context->error_log, aeron_errcode(), aeron_errmsg());
            aeron_err_clear();
        }
        else
        {
            aeron_distinct_error_log_record(
                native_resource_agent->context->error_log,
                -AERON_ERROR_CODE_GENERIC_ERROR,
                "failed to start name resolver");
        }
    }
}

int aeron_driver_native_resource_agent_do_work(void *clientd)
{
    int work_count = 0;

    aeron_driver_native_resource_agent_t *native_resource_agent = clientd;

    const int64_t now = native_resource_agent->context->epoch_clock();
    work_count += native_resource_agent->name_resolver.do_work_func(&native_resource_agent->name_resolver, now);

    work_count += (int)aeron_spsc_rb_read(
        native_resource_agent->native_resource_agent_proxy.command_queue,
        aeron_driver_native_resource_agent_on_command,
        native_resource_agent,
    AERON_COMMAND_DRAIN_LIMIT);

    work_count += aeron_driver_native_resource_agent_free_log_buffers(native_resource_agent);

    return work_count;
}

int aeron_driver_native_resource_agent_init(
    aeron_driver_native_resource_agent_t *native_resource_agent, aeron_driver_context_t *context)
{
    if (aeron_deque_init(&native_resource_agent->log_buffers_queue, 1024, sizeof(aeron_end_of_life_resource_t)))
    {
        AERON_APPEND_ERR("%s", "");
        return -1;
    }

    aeron_time_tracking_name_resolver_t *time_tracking_name_resolver = NULL;
    if (aeron_alloc((void **)&time_tracking_name_resolver, sizeof(aeron_time_tracking_name_resolver_t)) < 0)
    {
        AERON_APPEND_ERR("%s", "Failed to allocate aeron_time_tracking_name_resolver_t");
        return -1;
    }
    time_tracking_name_resolver->context = context;

    if (aeron_name_resolver_init(
        &time_tracking_name_resolver->delegate_resolver,
        context->name_resolver_init_args,
        context) < 0)
    {
        AERON_APPEND_ERR("%s", "failed to init name resolver");
        aeron_free(time_tracking_name_resolver);
        return -1;
    }

    native_resource_agent->name_resolver.name = "time_tracking_name_resolver";
    native_resource_agent->name_resolver.resolve_func = aeron_time_tracking_name_resolver_resolve;
    native_resource_agent->name_resolver.lookup_func = aeron_time_tracking_name_resolver_lookup;
    native_resource_agent->name_resolver.start_func = aeron_time_tracking_name_resolver_start;
    native_resource_agent->name_resolver.do_work_func = aeron_time_tracking_name_resolver_do_work;
    native_resource_agent->name_resolver.close_func = aeron_time_tracking_name_resolver_close;
    native_resource_agent->name_resolver.state = time_tracking_name_resolver;

    native_resource_agent->context = context;

    native_resource_agent->native_resource_agent_proxy.native_resource_agent = native_resource_agent;
    native_resource_agent->native_resource_agent_proxy.command_queue = &context->native_resource_agent_command_queue;
    native_resource_agent->native_resource_agent_proxy.fail_counter =
        aeron_system_counter_addr(context->system_counters, AERON_SYSTEM_COUNTER_NATIVE_RESOURCE_AGENT_PROXY_FAILS);

    return 0;
}

static void aeron_driver_native_resource_agent_free_log_buffer(
    aeron_driver_native_resource_agent_t *native_resource_agent,
    aeron_mapped_raw_log_t *mapped_raw_log,
    const char *log_file_name)
{
    native_resource_agent->context->raw_log_free_func(mapped_raw_log, log_file_name);
    aeron_free(mapped_raw_log);
    aeron_free((char *)log_file_name);
}

static void aeron_driver_native_resource_agent_drain_pending_free_buffer_commands(
    int32_t msg_type_id, const void *message, size_t size, void *clientd)
{
    if (AERON_DRIVER_NATIVE_RESOURCE_AGENT_COMMAND_TYPE_FREE_LOG_BUFFER == msg_type_id)
    {
        aeron_driver_native_resource_agent_t *native_resource_agent = (aeron_driver_native_resource_agent_t *)clientd;
        aeron_driver_native_resource_agent_proxy_cmd_free_log_buffer_t *cmd =
            (aeron_driver_native_resource_agent_proxy_cmd_free_log_buffer_t *)message;
        aeron_driver_native_resource_agent_free_log_buffer(
            native_resource_agent, cmd->mapped_raw_log, cmd->log_file_name);
    }
}

void aeron_driver_native_resource_agent_on_close(void *clientd)
{
    aeron_driver_native_resource_agent_t *native_resource_agent = (aeron_driver_native_resource_agent_t *)clientd;
    native_resource_agent->name_resolver.close_func(&native_resource_agent->name_resolver);

    aeron_driver_native_resource_agent_log_buffer_t log_buffer;
    while (0 != aeron_deque_remove_first(&native_resource_agent->log_buffers_queue, &log_buffer))
    {
        aeron_driver_native_resource_agent_free_log_buffer(
            native_resource_agent, log_buffer.mapped_raw_log, log_buffer.log_file_name);
    }
    aeron_deque_close(&native_resource_agent->log_buffers_queue);

    aeron_spsc_rb_read(
        native_resource_agent->native_resource_agent_proxy.command_queue,
        aeron_driver_native_resource_agent_drain_pending_free_buffer_commands,
        native_resource_agent,
    SIZE_MAX);
}

void aeron_driver_native_resource_agent_on_resolve_address(
    aeron_driver_native_resource_agent_t *native_resource_agent,
    aeron_driver_native_resource_agent_proxy_cmd_resolve_address_t *cmd)
{
    if (aeron_name_resolver_resolve_host_and_port(
        &native_resource_agent->name_resolver,
        cmd->address_resolution_params->endpoint_name,
        cmd->address_resolution_params->uri_param_name,
        cmd->address_resolution_params->is_re_resolution,
        &cmd->address_resolution_params->resolved_address) < 0)
    {
        AERON_APPEND_ERR("%s", "address re-resolution failed");
        aeron_driver_native_resource_agent_signal_error(native_resource_agent, cmd->result);
    }
    else
    {
        AERON_SET_RELEASE(cmd->result->state, AERON_DRIVER_NATIVE_RESOURCE_AGENT_COMMAND_STATE_SUCCEEDED);
    }
}

void aeron_driver_native_resource_agent_on_parse_udp_channel(
    aeron_driver_native_resource_agent_t *native_resource_agent,
    aeron_driver_native_resource_agent_proxy_cmd_parse_channel_t *cmd)
{
    if (aeron_udp_channel_finish_parse(&native_resource_agent->name_resolver, cmd->async_parse) < 0)
    {
        AERON_APPEND_ERR("%s", "failed to parse channel");
        aeron_driver_native_resource_agent_signal_error(native_resource_agent, cmd->result);
    }
    else
    {
        AERON_SET_RELEASE(cmd->result->state, AERON_DRIVER_NATIVE_RESOURCE_AGENT_COMMAND_STATE_SUCCEEDED);
    }
}

void aeron_driver_native_resource_agent_on_free_log_buffer(
    aeron_driver_native_resource_agent_t *native_resource_agent,
    aeron_driver_native_resource_agent_proxy_cmd_free_log_buffer_t *cmd)
{
    size_t mapped_file_length = cmd->mapped_raw_log->mapped_file.length;
    if (native_resource_agent->context->raw_log_free_func(cmd->mapped_raw_log, cmd->log_file_name))
    {
        aeron_driver_native_resource_agent_on_log_buffer_free(
            native_resource_agent, cmd->mapped_raw_log, cmd->log_file_name, mapped_file_length);
        return;
    }

    int64_t *counter = aeron_system_counter_addr(
        native_resource_agent->context->system_counters, AERON_SYSTEM_COUNTER_FREE_FAILS);
    aeron_counter_increment_release(counter);

    aeron_driver_native_resource_agent_log_buffer_t log_buffer;
    log_buffer.mapped_raw_log = cmd->mapped_raw_log;
    log_buffer.log_file_name = cmd->log_file_name;

    if (aeron_deque_add_last(&native_resource_agent->log_buffers_queue, &log_buffer) < 0)
    {
        AERON_APPEND_ERR("%s", "failed to append EOL resource");
        aeron_distinct_error_log_record(
            native_resource_agent->context->error_log,
            aeron_errcode(),
            aeron_errmsg());
        aeron_free(cmd->mapped_raw_log);
        aeron_free((void *)cmd->log_file_name);
    }
}

void aeron_driver_native_resource_agent_on_map_log_buffer(
    aeron_driver_native_resource_agent_t *native_resource_agent,
    aeron_driver_native_resource_agent_proxy_cmd_map_log_buffer_t *cmd)
{
    const uint64_t log_length =
        aeron_logbuffer_compute_log_length(cmd->term_length, native_resource_agent->context->file_page_size);
    if (aeron_driver_context_run_storage_checks(native_resource_agent->context, log_length) < 0)
    {
        AERON_APPEND_ERR("%s", "");
        aeron_driver_native_resource_agent_signal_error(native_resource_agent, cmd->result);
        return;
    }

    aeron_mapped_raw_log_t *mapped_raw_log = NULL;
    if (aeron_alloc((void **)&mapped_raw_log, sizeof(aeron_mapped_raw_log_t)) < 0)
    {
        AERON_APPEND_ERR("%s", "failed to allocate aeron_mapped_raw_log_t");
        aeron_driver_native_resource_agent_signal_error(native_resource_agent, cmd->result);
        return;
    }

    if (native_resource_agent->context->raw_log_map_func(
        mapped_raw_log,
        cmd->log_file_name,
        cmd->is_sparse,
        cmd->term_length,
        native_resource_agent->context->file_page_size,
        native_resource_agent->context->file_permission_mode) < 0)
    {
        AERON_APPEND_ERR("error mapping log buffer file: %s", cmd->log_file_name);
        aeron_free(mapped_raw_log);
        aeron_driver_native_resource_agent_signal_error(native_resource_agent, cmd->result);
        return;
    }

    int64_t *mapped_bytes_counter = aeron_system_counter_addr(
        native_resource_agent->context->system_counters, AERON_SYSTEM_COUNTER_BYTES_CURRENTLY_MAPPED);
    aeron_counter_get_and_add_release(mapped_bytes_counter, (int64_t)log_length);

    cmd->result->payload.success = mapped_raw_log;
    AERON_SET_RELEASE(cmd->result->state, AERON_DRIVER_NATIVE_RESOURCE_AGENT_COMMAND_STATE_SUCCEEDED);
}
