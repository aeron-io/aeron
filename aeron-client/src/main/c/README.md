# C API

Here you will find the source for the C API for Aeron. The build process builds
a library for the client and places it in the following location

    ${CMAKE_CURRENT_BINARY_DIR}/lib/libaeron.so or libaeron.dylib

## Dependencies

The C API library requires the following dependencies.

- Aeron C API Library, source of which is included here and built and placed in `${CMAKE_CURRENT_BINARY_DIR}/lib`
- Linux Dependencies:
    - C Library (for the system built on)
    - `-lpthread` - pthread Library
    - `-ldl` - DL Library
    - `-lm` - Math Library
- Windows Dependencies:
	- Windows Version >= Vista 
	- MSVC >= v141 (Visual Studio 2017)

**Note:** The C API is supported in production on Linux. Windows build can be used for local development.

## Documentation and Samples

The C API has a single header that contains the API documentation 
[here](https://github.com/aeron-io/aeron/blob/master/aeron-client/src/main/c/aeronc.h)

The System Tests for the API and the C driver can be found 
[here](https://github.com/aeron-io/aeron/blob/master/aeron-driver/src/test/c/aeron_c_system_test.cpp).
	
Samples of usage of the C API are in development.
	
## Configuration

Configuration for the C API can be done programmatically and/or via environment variables. The variables are directly related to the Java properties
for the Java API. The environment variables simply have `_` in the place of `.`. For example, setting the environment variable `AERON_DIR` is equivalent
to setting `aeron.dir` in the Java API.

## Windows x86 and x64 interoperability

The Windows x86 C client can interoperate with an x64 C media driver, and vice versa, when both use compatible Aeron versions and the same Aeron directory for IPC. The shared-memory and wire layouts use fixed-width fields and are independent of pointer size. This does not remove the x86 process's virtual-address-space limit.

Windows builds remain for local development; this does not change the C API's production support status (Linux).

### 32-bit address-space limits

Aeron maps each raw log as one file containing three term partitions and metadata. A log therefore needs approximately three times its term length in contiguous virtual address space, in addition to the process's other mappings and allocations. For example, a 64 MiB term requires about 192 MiB per raw log; a 1 GiB term requires about 3 GiB.

The maximum term length is not a practical promise for a 32-bit process. On 64-bit Windows, a 32-bit executable linked with `/LARGEADDRESSAWARE` can use up to 4 GiB of user-mode virtual address space, but fragmentation and other mappings reduce the largest available contiguous range. A 3 GiB log can therefore fail with `ERROR_NOT_ENOUGH_MEMORY` even when its file length fits in `size_t`. On 32-bit Windows, the available user-mode address space is lower and depends on operating-system configuration.

The CMake build marks its 32-bit executables `/LARGEADDRESSAWARE`. Applications that link the C client into their own 32-bit executable must set `/LARGEADDRESSAWARE` on that executable to receive the larger address-space allowance on 64-bit Windows.

If a requested file length cannot be represented by a 32-bit `size_t`, the C client rejects it with `EFBIG` rather than truncating the length. Otherwise, a mapping can still fail if the process has insufficient contiguous address space. Choose term lengths and the number of active publications/subscriptions for the address space available to each 32-bit process; the driver and each client have separate process address spaces. The current defaults (64 MiB for IPC and 16 MiB for network) are smaller, but multiple active logs still consume address space.

A focused embedded IPC publish/subscribe test transferred a message with a 128 MiB term on both x86 and x64. In addition, separate x86 publisher and subscriber processes connected to an x64 C media driver at both 256 MiB and 512 MiB term lengths; each publisher completed a 10,000-message run and the subscriber received messages. The corresponding raw-log files were approximately 768 MiB and 1.5 GiB. These checks validate single-stream IPC at the tested sizes; they do not establish maximum-term support, large-term UDP, or capacity with many concurrent logs.

64-bit processes have a much larger virtual address space, so address-space exhaustion is less likely, but mappings remain subject to available system resources. Windows x86 performance and capacity are not guaranteed to match x64; measure the intended workload and term sizes on the target system.
