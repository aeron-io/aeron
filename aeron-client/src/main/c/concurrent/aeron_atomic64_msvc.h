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

#ifndef AERON_ATOMIC64_MSVC_H
#define AERON_ATOMIC64_MSVC_H

#include <stdbool.h>
#include <stdint.h>
#include <string.h>
#include <winsock2.h>
#include <windows.h>
#include <intrin.h>

#if defined(AERON_CPU_ARM)
#define AERON_MEMORY_BARRIER() MemoryBarrier()
#else
#define AERON_MEMORY_BARRIER() _ReadWriteBarrier()
#endif

#define AERON_GET_ACQUIRE(dst, src) \
do \
{ \
    dst = src; \
    AERON_MEMORY_BARRIER(); \
} \
while (false) \

#define AERON_SET_RELEASE(dst, src) \
do \
{ \
    AERON_MEMORY_BARRIER(); \
    dst = src; \
} \
while (false) \

#if defined(AERON_CPU_X86)
/*
 * Plain 64-bit loads and stores are not atomic on 32-bit x86. Use single-copy atomic 64-bit accesses, as MSVC's
 * std::atomic does. Loads must not write, e.g. with cmpxchg8b, because CnC and loss report files can be mapped
 * read-only.
 */
#if defined(__clang__)
#define AERON_X86_LOAD_INT64(src) __atomic_load_n((src), __ATOMIC_RELAXED)
#define AERON_X86_STORE_INT64(dst, value) __atomic_store_n((dst), (value), __ATOMIC_RELAXED)
#else
#define AERON_X86_LOAD_INT64(src) __iso_volatile_load64(src)
#define AERON_X86_STORE_INT64(dst, value) __iso_volatile_store64((dst), (value))
#endif

#undef AERON_GET_ACQUIRE
#undef AERON_SET_RELEASE

#define AERON_GET_PLAIN(dst, src) \
do \
{ \
    if (sizeof(src) == sizeof(int64_t)) \
    { \
        long long aeron_get_plain_value_ = AERON_X86_LOAD_INT64((const volatile long long *)&(src)); \
        memcpy((void *)&(dst), &aeron_get_plain_value_, sizeof(dst)); \
    } \
    else \
    { \
        dst = src; \
    } \
} \
while (false) \

#define AERON_SET_PLAIN(dst, src) \
do \
{ \
    if (sizeof(dst) == sizeof(int64_t)) \
    { \
        AERON_X86_STORE_INT64((volatile long long *)&(dst), (long long)(src)); \
    } \
    else \
    { \
        dst = src; \
    } \
} \
while (false) \

#define AERON_GET_ACQUIRE(dst, src) \
do \
{ \
    AERON_GET_PLAIN(dst, src); \
    AERON_MEMORY_BARRIER(); \
} \
while (false) \

#define AERON_SET_RELEASE(dst, src) \
do \
{ \
    AERON_MEMORY_BARRIER(); \
    AERON_SET_PLAIN(dst, src); \
} \
while (false) \

#endif

#if defined(AERON_CPU_ARM)
#define AERON_GET_AND_ADD_INT64(original, current, value) \
do \
{ \
    original = _InterlockedAdd64((long long volatile *)&current, (long long)value) - value; \
} \
while (false) \

#define AERON_GET_AND_ADD_INT32(original, current, value) \
do \
{ \
    original = _InterlockedAdd((long volatile *)&current, (long)value) - value; \
} \
while (false) \

#else
#define AERON_GET_AND_ADD_INT64(original, current, value) \
do \
{ \
    original = _InlineInterlockedAdd64((long long volatile *)&current, (long long)value) - value; \
} \
while (false) \

#define AERON_GET_AND_ADD_INT32(original, current, value) \
do \
{ \
    original = _InlineInterlockedAdd((long volatile *)&current, (long)value) - value; \
} \
while (false) \

#endif

inline bool aeron_cas_int64(volatile int64_t *dst, int64_t expected, int64_t desired)
{
    int64_t original = _InterlockedCompareExchange64(
        (long long volatile *)dst, (long long)desired, (long long)expected);

    return original == expected;
}

inline bool aeron_cas_uint64(volatile uint64_t *dst, uint64_t expected, uint64_t desired)
{
    uint64_t original = _InterlockedCompareExchange64(
        (long long volatile *)dst, (long long)desired, (long long)expected);

    return original == expected;
}

inline bool aeron_cas_int32(volatile int32_t *dst, int32_t expected, int32_t desired)
{
    int32_t original = _InterlockedCompareExchange((long volatile *)dst, (long)desired, (long)expected);

    return original == expected;
}

inline void aeron_acquire(void)
{
    AERON_MEMORY_BARRIER();
}

inline void aeron_release(void)
{
    AERON_MEMORY_BARRIER();
}

#define AERON_DECL_ALIGNED(declaration, amt) __declspec(align(amt))  declaration

#endif //AERON_ATOMIC64_MSVC_H
