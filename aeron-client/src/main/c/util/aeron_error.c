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
#define _POSIX_C_SOURCE 200112L
#endif

#include <stdlib.h>
#include <stdio.h>
#include <stdarg.h>
#include <memory.h>
#include <errno.h>

#include "aeronc.h"
#include "aeron_alloc.h"
#include "aeron_client_error.h"
#include "aeron_archive_client_error.h"
#include "concurrent/aeron_thread.h"
#include "util/aeron_error.h"

#define AERON_ERR_TRAILER "...\n"
#define AERON_ERR_DESCRIPTION_UNAVAILABLE "<Unable to get error description>";

#if defined(AERON_COMPILER_GCC)

const char *aeron_strerror_r(int errcode, char *buffer, size_t length)
{
    int result = strerror_r(errcode, buffer, length);
    if (result != 0)
    {
        return AERON_ERR_DESCRIPTION_UNAVAILABLE;
    }

    return buffer;
}

#elif defined(AERON_COMPILER_MSVC)

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif

#include <windows.h>

const char *aeron_strerror_r(int errcode, char *buffer, size_t length)
{
    errno_t result = strerror_s(buffer, length, errcode);

    if (0 != result)
    {
        return AERON_ERR_DESCRIPTION_UNAVAILABLE;
    }
    else
    {
        for (int i = (int)result; i > -1; i--)
        {
            if ('\0' == buffer[i] || isspace(buffer[i]))
            {
                buffer[i] = '\0';
            }
            else
            {
                break;
            }
        }
    }

    return buffer;
}

#else
#error Unsupported platform!
#endif

static AERON_INIT_ONCE error_is_initialized = AERON_INIT_ONCE_VALUE;

#if defined(AERON_COMPILER_MSVC)
static pthread_key_t error_key = TLS_OUT_OF_INDEXES;
#else
static pthread_key_t error_key;
#endif

static void initialize_per_thread_error(void)
{
    if (aeron_thread_key_create(&error_key, free))
    {
        AERON_FPRINTF(stderr, "could not create per thread error key, exiting.\n");
        exit(EXIT_FAILURE);
    }
}

static void initialize_error(void)
{
#if defined(AERON_COMPILER_MSVC)
    if (error_key != TLS_OUT_OF_INDEXES)
    {
        return;
    }
#endif

    aeron_thread_once(&error_is_initialized, initialize_per_thread_error);
}

int aeron_errcode(void)
{
    initialize_error();

    aeron_per_thread_error_t *error_state = aeron_thread_get_specific(error_key);
    int result = 0;

    if (NULL != error_state)
    {
        result = error_state->errcode;
    }

    return result;
}

const char *aeron_errmsg(void)
{
    initialize_error();
    aeron_per_thread_error_t *error_state = aeron_thread_get_specific(error_key);

    if (NULL != error_state)
    {
        return error_state->errmsg;
    }
    else
    {
        return "no error";
    }
}

static aeron_per_thread_error_t *get_required_error_state(void)
{
    initialize_error();

    aeron_per_thread_error_t *error_state = aeron_thread_get_specific(error_key);

    if (NULL == error_state)
    {
        error_state = malloc(sizeof(aeron_per_thread_error_t));
        if (NULL == error_state)
        {
            AERON_FPRINTF(stderr, "could not create per thread error state, exiting.\n");
            exit(EXIT_FAILURE);
        }

        if (aeron_thread_set_specific(error_key, error_state))
        {
            AERON_FPRINTF(stderr, "could not associate per thread error key, exiting.\n");
            exit(EXIT_FAILURE);
        }
    }

    return error_state;
}

void aeron_set_errno(int errcode)
{
    errno = errcode;
#if defined(AERON_COMPILER_MSVC)
    switch (errcode)
    {
        case 0:
            SetLastError(ERROR_SUCCESS);
            break;

        case EINVAL:
            SetLastError(ERROR_BAD_ARGUMENTS);
            break;

        case ENOMEM:
            SetLastError(ERROR_OUTOFMEMORY);
            break;

        default:
            break;
    }
#endif
}

const char *aeron_error_code_str(int errcode)
{
    switch (errcode)
    {
        case AERON_ERROR_CODE_UNUSED:
        case AERON_ERROR_CODE_GENERIC_ERROR:
            return "generic error, see message";

        case AERON_ERROR_CODE_INVALID_CHANNEL:
            return "invalid channel";

        case AERON_ERROR_CODE_UNKNOWN_SUBSCRIPTION:
            return "unknown subscription";

        case AERON_ERROR_CODE_UNKNOWN_PUBLICATION:
            return "unknown publication";

        case AERON_ERROR_CODE_CHANNEL_ENDPOINT_ERROR:
            return "channel endpoint error";

        case AERON_ERROR_CODE_UNKNOWN_COUNTER:
            return "unknown counter";

        case AERON_ERROR_CODE_UNKNOWN_COMMAND_TYPE_ID:
            return "unknown command type id";

        case AERON_ERROR_CODE_MALFORMED_COMMAND:
            return "malformed command";

        case AERON_ERROR_CODE_NOT_SUPPORTED:
            return "not supported";

        case AERON_ERROR_CODE_UNKNOWN_HOST:
            return "unknown host";

        case AERON_ERROR_CODE_RESOURCE_TEMPORARILY_UNAVAILABLE:
            return "resource temporarily unavailable";

        case AERON_ERROR_CODE_STORAGE_SPACE:
            return "insufficient storage space";

        case AERON_ERROR_CODE_IMAGE_REJECTED:
            return "image rejected";

        case AERON_ERROR_CODE_PUBLICATION_REVOKED:
            return "publication revoked";

        case AERON_CLIENT_ERROR_DRIVER_TIMEOUT:
            return "driver timeout";

        case AERON_CLIENT_ERROR_CLIENT_TIMEOUT:
            return "client timeout";

        case AERON_CLIENT_ERROR_CONDUCTOR_SERVICE_TIMEOUT:
            return "client service timeout";

        case AERON_CLIENT_ERROR_BUFFER_FULL:
            return "client command buffer full";

        case AERON_CLIENT_ERROR_DRIVER_BUFFER_FULL:
            return "driver command buffer full";

        case AERON_CLIENT_ERROR_CLIENT_ILLEGAL_STATE:
            return "client illegal state";

        case AERON_CLIENT_ERROR_BROADCAST_RECEIVER_ILLEGAL_STATE:
            return "aeron_broadcast_receiver_t illegal state";

        case AERON_ARCHIVE_CLIENT_ERROR_REENTRANT_CALL:
            return "aeron_archive_t reentrant call";

        case AERON_ARCHIVE_CLIENT_ERROR_NOT_CONNECTED:
            return "aeron_archive_t not connected";

        case AERON_ARCHIVE_CLIENT_ERROR_ILLEGAL_STATE:
            return "aeron_archive_t illegal state";

        case AERON_ARCHIVE_ERROR_CODE_GENERIC:
            return "generic error, see message";

        case AERON_ARCHIVE_ERROR_CODE_ACTIVE_LISTING:
            return "an active listing is already running";

        case AERON_ARCHIVE_ERROR_CODE_ACTIVE_RECORDING:
            return "an active recording is already running";

        case AERON_ARCHIVE_ERROR_CODE_ACTIVE_SUBSCRIPTION:
            return "an active subscription is already running";

        case AERON_ARCHIVE_ERROR_CODE_UNKNOWN_SUBSCRIPTION:
            return "unknown subscription";

        case AERON_ARCHIVE_ERROR_CODE_UNKNOWN_RECORDING:
            return "unknown recording";

        case AERON_ARCHIVE_ERROR_CODE_UNKNOWN_REPLAY:
            return "unknown replay";

        case AERON_ARCHIVE_ERROR_CODE_MAX_REPLAYS:
            return "max replays exceeded";

        case AERON_ARCHIVE_ERROR_CODE_MAX_RECORDINGS:
            return "max recordings exceeded";

        case AERON_ARCHIVE_ERROR_CODE_INVALID_EXTENSION:
            return "invalid recording extension";

        case AERON_ARCHIVE_ERROR_CODE_AUTHENTICATION_REJECTED:
            return "authentication rejected";

        case AERON_ARCHIVE_ERROR_CODE_STORAGE_SPACE:
            return "insufficient storage space";

        case AERON_ARCHIVE_ERROR_CODE_UNKNOWN_REPLICATION:
            return "unknown replication";

        case AERON_ARCHIVE_ERROR_CODE_UNAUTHORISED_ACTION:
            return "unauthorised action";

        case AERON_ARCHIVE_ERROR_CODE_REPLICATION_CONNECTION_FAILURE:
            return "failed to connect for replication";

        case AERON_ARCHIVE_ERROR_CODE_EMPTY_RECORDING:
            return "recording is empty";

        case AERON_ARCHIVE_ERROR_CODE_INVALID_POSITION:
            return "invalid position";

        default:
            return "unknown error code";
    }
}

static void aeron_err_vprintf(
    aeron_per_thread_error_t *error_state,
    const char *format,
    va_list args)
{
    if (error_state->offset >= sizeof(error_state->errmsg))
    {
        return;
    }

    int result = vsnprintf(
        &error_state->errmsg[(int)error_state->offset], sizeof(error_state->errmsg) - error_state->offset, format, args);

    if (result < 0)
    {
        AERON_FPRINTF(stderr, "Failed to update err_msg: %d\n", result);
    }

    error_state->offset += result;
}

static void aeron_err_printf(aeron_per_thread_error_t *error_state, const char *format, ...)
{
    va_list args;
    va_start(args, format);
    aeron_err_vprintf(error_state, format, args);
    va_end(args);
}

static void aeron_err_update_entry(
    aeron_per_thread_error_t *error_state,
    const char *function,
    const char *filename,
    int line_number,
    const char *format,
    va_list args)
{
    aeron_err_printf(error_state, "[%s, %s:%d] ", function, filename, line_number);
    aeron_err_vprintf(error_state, format, args);
    aeron_err_printf(error_state, "%s", "\n");
    strcpy(error_state->errmsg + (sizeof(error_state->errmsg) - (strlen(AERON_ERR_TRAILER) + 2)), AERON_ERR_TRAILER);
}

void aeron_err_set(int errcode, const char *function, const char *filename, int line_number, const char *format, ...)
{
    aeron_per_thread_error_t *error_state = get_required_error_state();

    error_state->errcode = errcode;
    aeron_set_errno(errcode);
    error_state->offset = 0;

    char err_buf[1024];
    const char *system_err_message;
    const int error_code = aeron_errcode();
    if (error_code <= 0)
    {
        system_err_message = aeron_error_code_str(-error_code);
    }
    else
    {
        system_err_message = aeron_strerror_r(error_code, &err_buf[0], sizeof(err_buf));
    }

    const char *err_str = system_err_message;
    aeron_err_printf(error_state, "(%d) %s\n", error_code, err_str);
    va_list args;
    va_start(args, format);
    aeron_err_update_entry(error_state, function, filename, line_number, format, args);
    va_end(args);
}

void aeron_err_append(const char *function, const char *filename, int line_number, const char *format, ...)
{
    aeron_per_thread_error_t *error_state = get_required_error_state();
    va_list args;
    va_start(args, format);
    aeron_err_update_entry(error_state, function, filename, line_number, format, args);
    va_end(args);
}

void aeron_err_clear(void)
{
    aeron_per_thread_error_t *error_state = get_required_error_state();

    aeron_set_errno(0);
    error_state->errcode = 0;
    error_state->offset = 0;
    strcpy(error_state->errmsg, "no error");
}

#if defined(AERON_COMPILER_MSVC)

bool aeron_error_dll_process_attach()
{
    if (error_key != TLS_OUT_OF_INDEXES)
    {
        return false;
    }

    error_key = TlsAlloc();

    return error_key != TLS_OUT_OF_INDEXES;
}

void aeron_error_dll_thread_detach()
{
    if (error_key == TLS_OUT_OF_INDEXES)
    {
        return;
    }

    aeron_per_thread_error_t *error_state = aeron_thread_get_specific(error_key);

    if (NULL != error_state)
    {
        aeron_free(error_state);
        aeron_thread_set_specific(error_key, NULL);
    }
}

void aeron_error_dll_process_detach()
{
    if (error_key == TLS_OUT_OF_INDEXES)
    {
        return;
    }

    aeron_error_dll_thread_detach();

    aeron_thread_key_delete(error_key);
    error_key = TLS_OUT_OF_INDEXES;
}

// Render a system error code into `err_buf` and return a pointer to a printable
// description (either err_buf or a static fallback). Negative codes are aeron's
// internal codes; positive codes are looked up via FormatMessage.
static const char *aeron_format_system_err(int errcode, char *err_buf, size_t err_buf_len)
{
    if (errcode <= 0)
    {
        return aeron_error_code_str(-errcode);
    }

    DWORD num_chars = FormatMessage(
        FORMAT_MESSAGE_FROM_SYSTEM | FORMAT_MESSAGE_IGNORE_INSERTS,
        NULL,
        errcode,
        MAKELANGID(LANG_NEUTRAL, SUBLANG_DEFAULT),
        (LPTSTR)err_buf,
        (DWORD)err_buf_len,
        NULL);

    if (0 == num_chars)
    {
        return "<error text unavailable>";
    }

    for (int i = (int)num_chars; i > -1; i--)
    {
        if ('\0' == err_buf[i] || isspace(err_buf[i]))
        {
            err_buf[i] = '\0';
        }
        else
        {
            break;
        }
    }

    return err_buf;
}

void aeron_err_set_windows(int errcode, const char *function, const char *filename, int line_number, const char *format, ...)
{
    aeron_per_thread_error_t *error_state = get_required_error_state();

    error_state->errcode = errcode;
    error_state->offset = 0;

    char err_buf[1024] = { 0 };
    const char *system_err_message = aeron_format_system_err(errcode, err_buf, sizeof(err_buf));

    aeron_err_printf(error_state, "(%d) %s\n", errcode, system_err_message);
    va_list args;
    va_start(args, format);
    aeron_err_update_entry(error_state, function, filename, line_number, format, args);
    va_end(args);
}

// Append a Windows error to the existing per-thread error buffer without resetting it
// or changing error_state->errcode. Mirrors aeron_err_append's POSIX semantics: the
// buffer accumulates chained context, and aeron_errcode() keeps reflecting whatever
// the most recent SET call recorded.
void aeron_err_append_windows(int errcode, const char *function, const char *filename, int line_number, const char *format, ...)
{
    aeron_per_thread_error_t *error_state = get_required_error_state();

    char err_buf[1024] = { 0 };
    const char *system_err_message = aeron_format_system_err(errcode, err_buf, sizeof(err_buf));

    aeron_err_printf(error_state, "(%d) %s\n", errcode, system_err_message);
    va_list args;
    va_start(args, format);
    aeron_err_update_entry(error_state, function, filename, line_number, format, args);
    va_end(args);
}

#endif
