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
#ifndef AERON_CONCURRENT_ATOMIC64_MSVC_H
#define AERON_CONCURRENT_ATOMIC64_MSVC_H

#include <atomic>
#include <cstdint>
#include <intrin.h>

namespace aeron { namespace concurrent { namespace atomic {

inline void thread_fence()
{
    std::atomic_thread_fence(std::memory_order_acq_rel);
}

inline void fence()
{
    std::atomic_thread_fence(std::memory_order_seq_cst);
}

inline void acquire()
{
    std::atomic_thread_fence(std::memory_order_acquire);
}

inline void release()
{
    std::atomic_thread_fence(std::memory_order_release);
}

inline void cpu_pause()
{
#if defined(AERON_CPU_ARM)
    __yield();
#else
    _mm_pause();
#endif
}

inline std::int32_t getInt32Volatile(volatile std::int32_t *source)
{
    std::int32_t sequence = *reinterpret_cast<volatile std::int32_t *>(source);
    acquire();

    return sequence;
}

inline void putInt32Ordered(volatile std::int32_t *source, std::int32_t value)
{
    release();
    *reinterpret_cast<volatile std::int32_t *>(source) = value;
}

inline void putInt32Atomic(volatile std::int32_t *address, std::int32_t value)
{
    _InterlockedExchange(reinterpret_cast<volatile long *>(address), value);
}

inline void putInt32Volatile(volatile std::int32_t *address, std::int32_t value)
{
    _InterlockedExchange(reinterpret_cast<volatile long *>(address), value);
}

#if defined(AERON_CPU_X86)
// Plain 64-bit loads and stores are not atomic on 32-bit x86, and there are no 64-bit exchange/add intrinsics.
// Loads must not write, e.g. with cmpxchg8b, because CnC and loss report files can be mapped read-only.
inline std::int64_t x86Load64(volatile std::int64_t *source)
{
#if defined(__clang__)
    return __atomic_load_n(source, __ATOMIC_RELAXED);
#else
    return __iso_volatile_load64(reinterpret_cast<volatile long long *>(source));
#endif
}

inline void x86Store64(volatile std::int64_t *address, std::int64_t value)
{
#if defined(__clang__)
    __atomic_store_n(address, value, __ATOMIC_RELAXED);
#else
    __iso_volatile_store64(reinterpret_cast<volatile long long *>(address), value);
#endif
}

inline std::int64_t x86Exchange64(volatile std::int64_t *address, std::int64_t value)
{
    std::int64_t original;
    do
    {
        original = x86Load64(address);
    }
    while (_InterlockedCompareExchange64(reinterpret_cast<volatile long long *>(address), value, original) != original);

    return original;
}

inline std::int64_t x86ExchangeAdd64(volatile std::int64_t *address, std::int64_t value)
{
    std::int64_t original;
    do
    {
        original = x86Load64(address);
    }
    while (_InterlockedCompareExchange64(
        reinterpret_cast<volatile long long *>(address),
        static_cast<std::int64_t>(static_cast<std::uint64_t>(original) + static_cast<std::uint64_t>(value)),
        original) != original);

    return original;
}
#endif

inline std::int64_t getInt64Volatile(volatile std::int64_t *source)
{
#if defined(AERON_CPU_X86)
    std::int64_t sequence = x86Load64(source);
#else
    std::int64_t sequence = *reinterpret_cast<volatile std::int64_t *>(source);
#endif
    acquire();

    return sequence;
}

inline void putInt64Ordered(volatile std::int64_t *address, std::int64_t value)
{
    release();
#if defined(AERON_CPU_X86)
    x86Store64(address, value);
#else
    *reinterpret_cast<volatile std::int64_t *>(address) = value;
#endif
}

inline void putInt64Atomic(volatile std::int64_t *address, std::int64_t value)
{
#if defined(AERON_CPU_X86)
    x86Exchange64(address, value);
#else
    _InterlockedExchange64(address, value);
#endif
}

inline void putInt64Volatile(volatile std::int64_t *address, std::int64_t value)
{
#if defined(AERON_CPU_X86)
    x86Exchange64(address, value);
#else
    _InterlockedExchange64(address, value);
#endif
}

inline std::int64_t getAndAddInt64(volatile std::int64_t *address, std::int64_t value)
{
#if defined(AERON_CPU_X86)
    return x86ExchangeAdd64(address, value);
#else
    return _InterlockedExchangeAdd64(address, value);
#endif
}

inline std::int32_t getAndAddInt32(volatile std::int32_t *address, std::int32_t value)
{
    return _InterlockedExchangeAdd((volatile long *)address, value);
}

inline std::int32_t xchg(volatile std::int32_t *address, std::int32_t value)
{
    return _InterlockedExchange((volatile long *)address, value);
}

inline std::int64_t xchg(volatile std::int64_t *address, std::int64_t value)
{
#if defined(AERON_CPU_X86)
    return x86Exchange64(address, value);
#else
    return _InterlockedExchange64(address, value);
#endif
}

inline std::int32_t cmpxchg(volatile std::int32_t *address, std::int32_t expected, std::int32_t desired)
{
    return _InterlockedCompareExchange((volatile long *)address, desired, expected);
}

inline std::int64_t cmpxchg(volatile std::int64_t *address, std::int64_t expected, std::int64_t desired)
{
    return _InterlockedCompareExchange64(address, desired, expected);
}

//-------------------------------------
//  Alignment
//-------------------------------------
// Note: May not work on local variables.
#define AERON_DECL_ALIGNED(declaration, amt) __declspec(align(amt)) declaration

}}}

#endif
