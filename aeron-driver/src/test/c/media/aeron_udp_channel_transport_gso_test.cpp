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

#include <cerrno>
#include <chrono>
#include <cstring>
#include <initializer_list>
#include <thread>
#include <vector>

#include <dlfcn.h>
#include <netinet/in.h>
#include <netinet/udp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <gtest/gtest.h>

extern "C"
{
#include "media/aeron_udp_channel_transport.h"
#include "aeron_driver_context.h"
}

static constexpr int64_t INITIAL_BYTES_SENT = 123;
static constexpr size_t MAX_BATCH = AERON_NETWORK_PUBLICATION_MAX_MESSAGES_PER_SEND;
static constexpr size_t MTU_LENGTH = 1408;
// The transport applies the IPv4 UDP payload limit to the segmented aggregate for both address families
static constexpr size_t GSO_MAX_AGGREGATE_LENGTH = 65507;

/*
 * Fault injection. These definitions interpose the libc symbols the transport calls (the binary links with
 * -rdynamic) so errors which a healthy nonblocking UDP socket cannot produce on demand can be injected, and so
 * each case can assert which syscall path carried the send.
 */
static int injected_errno = 0;          // fails send, sendmmsg and sendmsg without UDP_SEGMENT
static int gso_errno = 0;               // fails only sendmsg carrying UDP_SEGMENT
static int gso_calls = 0;
static int gso_segment_size = 0;
static int sendmmsg_calls = 0;
static unsigned int sendmmsg_limit = 0; // caps datagrams per sendmmsg to simulate a partial send

extern "C" int sendmmsg(int fd, struct mmsghdr *messages, unsigned int count, int flags)
{
    static auto real = reinterpret_cast<decltype(&::sendmmsg)>(dlsym(RTLD_NEXT, "sendmmsg"));

    sendmmsg_calls++;
    if (0 != injected_errno)
    {
        errno = injected_errno;
        return -1;
    }

    return real(fd, messages, 0 != sendmmsg_limit && sendmmsg_limit < count ? sendmmsg_limit : count, flags);
}

extern "C" ssize_t send(int fd, const void *buffer, size_t length, int flags)
{
    static auto real = reinterpret_cast<decltype(&::send)>(dlsym(RTLD_NEXT, "send"));

    if (0 != injected_errno)
    {
        errno = injected_errno;
        return -1;
    }

    return real(fd, buffer, length, flags);
}

extern "C" ssize_t sendmsg(int fd, const struct msghdr *message, int flags)
{
    static auto real = reinterpret_cast<decltype(&::sendmsg)>(dlsym(RTLD_NEXT, "sendmsg"));

    for (auto *cmsg = CMSG_FIRSTHDR(message);
        nullptr != cmsg;
        cmsg = CMSG_NXTHDR(const_cast<struct msghdr *>(message), cmsg))
    {
        if (IPPROTO_UDP == cmsg->cmsg_level && UDP_SEGMENT == cmsg->cmsg_type)
        {
            uint16_t segment_size;
            std::memcpy(&segment_size, CMSG_DATA(cmsg), sizeof(segment_size));
            gso_segment_size = segment_size;
            gso_calls++;
            if (0 != gso_errno)
            {
                errno = gso_errno;
                return -1;
            }
        }
    }

    if (0 != injected_errno)
    {
        errno = injected_errno;
        return -1;
    }

    return real(fd, message, flags);
}

class UdpChannelTransportGsoTest : public testing::TestWithParam<int>
{
protected:
    void SetUp() override
    {
        m_receiver = socket(GetParam(), SOCK_DGRAM | SOCK_NONBLOCK, 0);
        m_sender = socket(GetParam(), SOCK_DGRAM | SOCK_NONBLOCK, 0);
        ASSERT_NE(-1, m_receiver);
        ASSERT_NE(-1, m_sender);

        if (AF_INET == GetParam())
        {
            auto *address = reinterpret_cast<struct sockaddr_in *>(&m_address);
            address->sin_family = AF_INET;
            address->sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            m_address_length = sizeof(*address);
        }
        else
        {
            auto *address = reinterpret_cast<struct sockaddr_in6 *>(&m_address);
            address->sin6_family = AF_INET6;
            address->sin6_addr = in6addr_loopback;
            m_address_length = sizeof(*address);
        }

        ASSERT_EQ(0, bind(m_receiver, reinterpret_cast<struct sockaddr *>(&m_address), m_address_length));
        ASSERT_EQ(0, getsockname(m_receiver, reinterpret_cast<struct sockaddr *>(&m_address), &m_address_length));

        m_transport.fd = m_sender;
        m_transport.recv_fd = m_sender;

        for (size_t i = 0; i < m_payload.size(); i++)
        {
            m_payload[i] = static_cast<uint8_t>(i * 7 + 13);
        }
    }

    void TearDown() override
    {
        resetInjection();
        if (m_receiver >= 0)
        {
            close(m_receiver);
        }
        if (m_sender >= 0)
        {
            close(m_sender);
        }
        aeron_err_clear();
    }

    static void resetInjection()
    {
        injected_errno = 0;
        gso_errno = 0;
        gso_calls = 0;
        gso_segment_size = 0;
        sendmmsg_calls = 0;
        sendmmsg_limit = 0;
    }

    void resetCounters()
    {
        gso_calls = 0;
        gso_segment_size = 0;
        sendmmsg_calls = 0;
        m_bytes_sent = INITIAL_BYTES_SENT;
        aeron_err_clear();
    }

    std::vector<struct iovec> datagrams(std::initializer_list<size_t> lengths)
    {
        std::vector<struct iovec> iov;
        for (const size_t length : lengths)
        {
            iov.push_back({ m_payload.data(), length });
        }

        return iov;
    }

    std::vector<struct iovec> uniformDatagrams(size_t count, size_t length)
    {
        return std::vector<struct iovec>(count, { m_payload.data(), length });
    }

    int send(struct iovec *iov, size_t iov_length, struct sockaddr_storage *address)
    {
        return aeron_udp_channel_transport_send(nullptr, &m_transport, address, iov, iov_length, &m_bytes_sent);
    }

    int send(std::vector<struct iovec> &iov)
    {
        return send(iov.data(), iov.size(), &m_address);
    }

    void connectSender(bool track_connected_address)
    {
        ASSERT_EQ(0, connect(m_sender, reinterpret_cast<struct sockaddr *>(&m_address), m_address_length));
        if (track_connected_address)
        {
            m_transport.connected_address = &m_address;
        }
    }

    static int64_t totalLength(const struct iovec *iov, size_t iov_length)
    {
        int64_t total = 0;
        for (size_t i = 0; i < iov_length; i++)
        {
            total += static_cast<int64_t>(iov[i].iov_len);
        }

        return total;
    }

    /* Checks one datagram's length, content, address family and source port */
    void receiveDatagram(const struct iovec &expected)
    {
        struct sockaddr_storage source = {};
        socklen_t source_length = sizeof(source);
        ssize_t length = recvfrom(
            m_receiver,
            m_received.data(),
            m_received.size(),
            0,
            reinterpret_cast<struct sockaddr *>(&source),
            &source_length);
        if (length < 0 && EAGAIN == errno)
        {
            struct pollfd ready = { m_receiver, POLLIN, 0 };
            ASSERT_EQ(1, poll(&ready, 1, 1000));
            source_length = sizeof(source);
            length = recvfrom(
                m_receiver,
                m_received.data(),
                m_received.size(),
                0,
                reinterpret_cast<struct sockaddr *>(&source),
                &source_length);
        }

        ASSERT_EQ(static_cast<ssize_t>(expected.iov_len), length);
        ASSERT_EQ(0, std::memcmp(m_received.data(), expected.iov_base, expected.iov_len));
        ASSERT_EQ(GetParam(), source.ss_family);
        ASSERT_EQ(senderPort(), portOf(source));
    }

    void receiveAll(const struct iovec *iov, size_t iov_length)
    {
        for (size_t i = 0; i < iov_length; i++)
        {
            ASSERT_NO_FATAL_FAILURE(receiveDatagram(iov[i])) << "datagram " << i;
        }
    }

    void receiveAll(const std::vector<struct iovec> &iov)
    {
        receiveAll(iov.data(), iov.size());
    }

    void expectNothingReceived()
    {
        uint8_t byte;
        EXPECT_EQ(-1, recv(m_receiver, &byte, sizeof(byte), 0));
        EXPECT_EQ(EAGAIN, errno);
    }

    /*
     * Lays out one message per slot, back to back in `buffer`. Each message starts with its sequence number and is
     * otherwise filled from it, so loss, reordering or a merged datagram shows up as a content or length mismatch.
     */
    static void sequenceMessages(
        std::vector<uint8_t> &buffer,
        std::vector<struct iovec> &iov,
        uint64_t first_sequence,
        size_t length,
        size_t final_length)
    {
        for (size_t i = 0; i < iov.size(); i++)
        {
            uint8_t *slot = buffer.data() + i * length;
            const uint64_t sequence = first_sequence + i;
            for (size_t j = 0; j < length; j++)
            {
                slot[j] = static_cast<uint8_t>(sequence * 31 + j);
            }
            std::memcpy(slot, &sequence, sizeof(sequence));
            iov[i] = { slot, i + 1 == iov.size() ? final_length : length };
        }
    }

    void checkCapabilityErrorDisablesSegmentation(int error)
    {
        auto iov = uniformDatagrams(4, 256);

        resetCounters();
        gso_errno = error;
        ASSERT_EQ(4, send(iov));
        EXPECT_EQ(INITIAL_BYTES_SENT + 4 * 256, m_bytes_sent);
        EXPECT_EQ(1, gso_calls);
        EXPECT_EQ(1, sendmmsg_calls);
        EXPECT_EQ(0, aeron_errcode());
        receiveAll(iov);

        resetCounters();
        gso_errno = 0;
        ASSERT_EQ(4, send(iov));
        EXPECT_EQ(INITIAL_BYTES_SENT + 4 * 256, m_bytes_sent);
        EXPECT_EQ(0, gso_calls) << "segmentation should stay disabled for this transport";
        EXPECT_EQ(1, sendmmsg_calls);
        receiveAll(iov);

        aeron_udp_channel_transport_t other_transport = {};
        other_transport.fd = m_sender;
        other_transport.recv_fd = m_sender;
        resetCounters();
        ASSERT_EQ(
            4,
            aeron_udp_channel_transport_send(
                nullptr, &other_transport, &m_address, iov.data(), iov.size(), &m_bytes_sent));
        EXPECT_EQ(INITIAL_BYTES_SENT + 4 * 256, m_bytes_sent);
        EXPECT_EQ(1, gso_calls) << "other transports should keep segmentation";
        EXPECT_EQ(0, sendmmsg_calls);
        receiveAll(iov);
    }

    int m_receiver = -1;
    int m_sender = -1;
    struct sockaddr_storage m_address = {};
    socklen_t m_address_length = 0;
    aeron_udp_channel_transport_t m_transport = {};
    int64_t m_bytes_sent = INITIAL_BYTES_SENT;
    std::vector<uint8_t> m_payload = std::vector<uint8_t>(65536);
    std::vector<uint8_t> m_received = std::vector<uint8_t>(65536);

private:
    static in_port_t portOf(const struct sockaddr_storage &address)
    {
        return AF_INET == address.ss_family ?
            reinterpret_cast<const struct sockaddr_in *>(&address)->sin_port :
            reinterpret_cast<const struct sockaddr_in6 *>(&address)->sin6_port;
    }

    /* The sender is bound implicitly by its first send, so look its port up on first use */
    in_port_t senderPort()
    {
        if (0 == m_sender_port)
        {
            struct sockaddr_storage local = {};
            socklen_t local_length = sizeof(local);
            if (0 == getsockname(m_sender, reinterpret_cast<struct sockaddr *>(&local), &local_length))
            {
                m_sender_port = portOf(local);
            }
        }

        return m_sender_port;
    }

    in_port_t m_sender_port = 0;
};

/* Datagram paths which segmentation must leave unchanged */

TEST_P(UdpChannelTransportGsoTest, shouldSendSingleDatagramWithoutSegmentation)
{
    auto iov = datagrams({ MTU_LENGTH });

    ASSERT_EQ(1, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + static_cast<int64_t>(MTU_LENGTH), m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldCountZeroLengthUnconnectedDatagram)
{
    auto iov = datagrams({ 0 });

    ASSERT_EQ(1, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldSendConnectedSingleDatagram)
{
    connectSender(true);
    auto iov = datagrams({ 32 });

    ASSERT_EQ(1, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 32, m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldReturnZeroForConnectedZeroLengthDatagram)
{
    connectSender(true);
    auto iov = datagrams({ 0 });

    ASSERT_EQ(0, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldReturnZeroForEmptyVector)
{
    struct iovec iov = { m_payload.data(), 32 };

    ASSERT_EQ(0, send(&iov, 0, &m_address));
    EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    expectNothingReceived();
}

TEST_P(UdpChannelTransportGsoTest, shouldSendToNullDestinationOnConnectedSocket)
{
    connectSender(false);
    auto iov = datagrams({ 32 });

    ASSERT_EQ(1, send(iov.data(), iov.size(), nullptr));
    EXPECT_EQ(INITIAL_BYTES_SENT + 32, m_bytes_sent);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldReportInvalidSocketWithoutChangingBytes)
{
    m_transport.fd = -1;
    auto iov = datagrams({ 32 });

    ASSERT_EQ(-1, send(iov));
    EXPECT_EQ(EBADF, aeron_errcode());
    EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
}

TEST_P(UdpChannelTransportGsoTest, shouldReportOversizedDatagramWithoutChangingBytes)
{
    auto iov = datagrams({ 65536 });

    ASSERT_EQ(-1, send(iov));
    EXPECT_EQ(EMSGSIZE, aeron_errcode());
    EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
}

TEST_P(UdpChannelTransportGsoTest, shouldReturnZeroForTransientErrorsOnDatagramPaths)
{
    auto iov = datagrams({ 32 });

    for (const bool connected : { false, true })
    {
        if (connected)
        {
            connectSender(true);
        }

        for (const int error : { EAGAIN, EWOULDBLOCK, EINTR, ECONNREFUSED })
        {
            injected_errno = error;
            EXPECT_EQ(0, send(iov)) << "connected=" << connected << " errno=" << error;
            EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
            EXPECT_EQ(0, aeron_errcode());
        }
    }

    injected_errno = 0;
    expectNothingReceived();
}

TEST_P(UdpChannelTransportGsoTest, shouldReportFatalErrorsOnDatagramPaths)
{
    auto iov = datagrams({ 32 });

    for (const bool connected : { false, true })
    {
        if (connected)
        {
            connectSender(true);
        }

        for (const int error : { EBADF, EMSGSIZE, ENETUNREACH, EINVAL })
        {
            injected_errno = error;
            EXPECT_EQ(-1, send(iov)) << "connected=" << connected << " errno=" << error;
            EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
            EXPECT_EQ(error, aeron_errcode());
            EXPECT_NE(nullptr, std::strstr(aeron_errmsg(), "address="));
            aeron_err_clear();
        }
    }
}

/* Eligibility: equal segments, a final segment no longer than the rest, within the batch and payload limits */

TEST_P(UdpChannelTransportGsoTest, shouldSegmentDistinctPayloadsInOrder)
{
    std::vector<uint8_t> buffer(16 * MTU_LENGTH);
    std::vector<struct iovec> iov(16);
    sequenceMessages(buffer, iov, 0, MTU_LENGTH, MTU_LENGTH);

    ASSERT_EQ(16, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 16 * static_cast<int64_t>(MTU_LENGTH), m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(static_cast<int>(MTU_LENGTH), gso_segment_size);
    EXPECT_EQ(0, sendmmsg_calls);
    receiveAll(iov);
    expectNothingReceived();
}

TEST_P(UdpChannelTransportGsoTest, shouldSegmentTwoDatagrams)
{
    auto iov = uniformDatagrams(2, 32);

    ASSERT_EQ(2, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 64, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(32, gso_segment_size);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldSegmentShortFinalDatagram)
{
    auto iov = datagrams({ MTU_LENGTH, MTU_LENGTH, MTU_LENGTH, 17 });

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 3 * static_cast<int64_t>(MTU_LENGTH) + 17, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(static_cast<int>(MTU_LENGTH), gso_segment_size);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldSegmentConnectedDatagramsWithShortFinalDatagram)
{
    connectSender(true);
    auto iov = datagrams({ MTU_LENGTH, MTU_LENGTH, MTU_LENGTH, 17 });

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 3 * static_cast<int64_t>(MTU_LENGTH) + 17, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(0, sendmmsg_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldSegmentOneByteDatagrams)
{
    auto iov = uniformDatagrams(16, 1);

    ASSERT_EQ(16, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 16, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(1, gso_segment_size);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldSegmentAtMostMaxMessagesPerSend)
{
    auto iov = uniformDatagrams(MAX_BATCH + 1, 32);

    ASSERT_EQ(static_cast<int>(MAX_BATCH), send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + static_cast<int64_t>(MAX_BATCH) * 32, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(0, sendmmsg_calls);
    receiveAll(iov.data(), MAX_BATCH);
    expectNothingReceived();
}

TEST_P(UdpChannelTransportGsoTest, shouldSegmentAggregateAtPayloadLimit)
{
    auto iov = datagrams({ 65000, GSO_MAX_AGGREGATE_LENGTH - 65000 });

    ASSERT_EQ(2, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + static_cast<int64_t>(GSO_MAX_AGGREGATE_LENGTH), m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(65000, gso_segment_size);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldNotSegmentAggregateAbovePayloadLimit)
{
    auto iov = datagrams({ 65000, GSO_MAX_AGGREGATE_LENGTH - 65000 + 1 });

    ASSERT_EQ(2, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + static_cast<int64_t>(GSO_MAX_AGGREGATE_LENGTH) + 1, m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    EXPECT_EQ(1, sendmmsg_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldSegmentLargestMtuBatchWithinPayloadLimit)
{
    const size_t count = GSO_MAX_AGGREGATE_LENGTH / MTU_LENGTH;
    auto iov = uniformDatagrams(count, MTU_LENGTH);

    ASSERT_EQ(static_cast<int>(count), send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + totalLength(iov.data(), iov.size()), m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldNotSegmentMtuBatchAbovePayloadLimit)
{
    const size_t count = GSO_MAX_AGGREGATE_LENGTH / MTU_LENGTH + 1;
    auto iov = uniformDatagrams(count, MTU_LENGTH);

    ASSERT_EQ(static_cast<int>(count), send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + totalLength(iov.data(), iov.size()), m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    EXPECT_EQ(1, sendmmsg_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldNotSegmentZeroLengthFirstDatagram)
{
    auto iov = datagrams({ 0, 0 });

    ASSERT_EQ(2, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldNotSegmentZeroLengthFinalDatagram)
{
    auto iov = datagrams({ 32, 32, 32, 0 });

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 96, m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldNotSegmentNonUniformMiddleDatagram)
{
    auto iov = datagrams({ MTU_LENGTH, 32, MTU_LENGTH, MTU_LENGTH });

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 3 * static_cast<int64_t>(MTU_LENGTH) + 32, m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldNotSegmentLargerFinalDatagram)
{
    auto iov = datagrams({ 32, 32, 32, 256 });

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 96 + 256, m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldNotSegmentMixedLengthsInOrder)
{
    auto iov = datagrams({ 32, 256, 0, MTU_LENGTH });

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 32 + 256 + static_cast<int64_t>(MTU_LENGTH), m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldNotSegmentTimestampedTransport)
{
    m_transport.timestamp_flags = AERON_UDP_CHANNEL_TRANSPORT_MEDIA_RCV_TIMESTAMP;
    auto iov = uniformDatagrams(4, 256);

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 4 * 256, m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    receiveAll(iov);
}

/* Bursts larger than one batch, split by the transport and resumed by the caller as the sender does */

TEST_P(UdpChannelTransportGsoTest, shouldDeliverLargeBurstsOfSmallMessagesInOrder)
{
    const size_t message_length = 200;
    const size_t final_message_length = 120;
    const size_t burst_length = 1000; // 15 full batches and a 40 message tail per burst
    const size_t burst_count = 200;   // 200,000 messages in total
    std::vector<uint8_t> buffer(burst_length * message_length);
    std::vector<struct iovec> iov(burst_length);
    int64_t expected_bytes_sent = INITIAL_BYTES_SENT;
    int expected_gso_calls = 0;

    for (size_t burst = 0; burst < burst_count; burst++)
    {
        sequenceMessages(buffer, iov, burst * burst_length, message_length, final_message_length);

        size_t offset = 0;
        while (offset < burst_length)
        {
            const size_t remaining = burst_length - offset;
            const size_t expected = remaining < MAX_BATCH ? remaining : MAX_BATCH;

            ASSERT_EQ(static_cast<int>(expected), send(iov.data() + offset, remaining, &m_address))
                << "burst " << burst << " offset " << offset;
            expected_gso_calls++;
            expected_bytes_sent += totalLength(iov.data() + offset, expected);
            ASSERT_NO_FATAL_FAILURE(receiveAll(iov.data() + offset, expected))
                << "burst " << burst << " offset " << offset;
            offset += expected;
        }
    }

    EXPECT_EQ(expected_gso_calls, gso_calls);
    EXPECT_EQ(0, sendmmsg_calls);
    EXPECT_EQ(expected_bytes_sent, m_bytes_sent);
    expectNothingReceived();
}

TEST_P(UdpChannelTransportGsoTest, shouldProgressBurstOfSmallMessagesWithSmallSocketSendBuffer)
{
    const int requested = 1024;
    ASSERT_EQ(0, setsockopt(m_sender, SOL_SOCKET, SO_SNDBUF, &requested, sizeof(requested)));

    const size_t message_length = 200;
    const size_t burst_length = 1000;
    std::vector<uint8_t> buffer(burst_length * message_length);
    std::vector<struct iovec> iov(burst_length);
    sequenceMessages(buffer, iov, 0, message_length, message_length);

    size_t offset = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (offset < burst_length)
    {
        const int sent = send(iov.data() + offset, burst_length - offset, &m_address);
        ASSERT_GE(sent, 0) << aeron_errmsg();
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
        if (0 == sent)
        {
            std::this_thread::yield();
            continue;
        }

        ASSERT_NO_FATAL_FAILURE(receiveAll(iov.data() + offset, static_cast<size_t>(sent)));
        offset += static_cast<size_t>(sent);
    }

    EXPECT_EQ(INITIAL_BYTES_SENT + totalLength(iov.data(), iov.size()), m_bytes_sent);
    expectNothingReceived();
}

/* Errors from the segmented send */

TEST_P(UdpChannelTransportGsoTest, shouldReturnZeroWithoutFallbackForSegmentedTransientErrors)
{
    auto iov = uniformDatagrams(4, 256);

    for (const int error : { EINTR, ECONNREFUSED })
    {
        resetCounters();
        gso_errno = error;
        EXPECT_EQ(0, send(iov)) << "errno=" << error;
        EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
        EXPECT_EQ(1, gso_calls);
        EXPECT_EQ(0, sendmmsg_calls);
        EXPECT_EQ(0, aeron_errcode());
        expectNothingReceived();
    }
}

TEST_P(UdpChannelTransportGsoTest, shouldFallbackToDatagramsForSegmentedBufferErrors)
{
    auto iov = uniformDatagrams(4, 256);

    for (const int error : { EAGAIN, EWOULDBLOCK, ENOBUFS, EMSGSIZE })
    {
        resetCounters();
        gso_errno = error;
        ASSERT_EQ(4, send(iov)) << "errno=" << error;
        EXPECT_EQ(INITIAL_BYTES_SENT + 4 * 256, m_bytes_sent);
        EXPECT_EQ(1, gso_calls);
        EXPECT_EQ(1, sendmmsg_calls);
        EXPECT_EQ(0, aeron_errcode());
        receiveAll(iov);
    }

    resetCounters();
    gso_errno = 0;
    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(1, gso_calls) << "buffer errors should not disable segmentation";
    EXPECT_EQ(0, sendmmsg_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldFallbackToDatagramsForConnectedSegmentedBufferError)
{
    connectSender(true);
    auto iov = uniformDatagrams(4, 256);
    gso_errno = EAGAIN;

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 4 * 256, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(1, sendmmsg_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldReturnZeroWhenFallbackWouldAlsoBlock)
{
    auto iov = uniformDatagrams(4, 256);
    injected_errno = EAGAIN;

    for (const int error : { EAGAIN, EWOULDBLOCK, ENOBUFS, EMSGSIZE })
    {
        resetCounters();
        gso_errno = error;
        EXPECT_EQ(0, send(iov)) << "errno=" << error;
        EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
        EXPECT_EQ(1, gso_calls);
        EXPECT_EQ(1, sendmmsg_calls);
        EXPECT_EQ(0, aeron_errcode());
        expectNothingReceived();
    }
}

TEST_P(UdpChannelTransportGsoTest, shouldReportFatalErrorFromFallback)
{
    auto iov = uniformDatagrams(4, 256);
    gso_errno = EMSGSIZE;
    injected_errno = ENETUNREACH;

    EXPECT_EQ(-1, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(1, sendmmsg_calls);
    EXPECT_EQ(ENETUNREACH, aeron_errcode());
    EXPECT_NE(nullptr, std::strstr(aeron_errmsg(), "failed to sendmmsg"));
}

TEST_P(UdpChannelTransportGsoTest, shouldReportSegmentedFatalErrorsWithoutFallback)
{
    auto iov = uniformDatagrams(4, 256);

    for (const int error : { EBADF, EFAULT, ENETUNREACH, EPERM, EACCES })
    {
        resetCounters();
        gso_errno = error;
        EXPECT_EQ(-1, send(iov)) << "errno=" << error;
        EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
        EXPECT_EQ(1, gso_calls);
        EXPECT_EQ(0, sendmmsg_calls);
        EXPECT_EQ(error, aeron_errcode());
        EXPECT_NE(nullptr, std::strstr(aeron_errmsg(), "failed UDP_SEGMENT sendmsg: address="));
        expectNothingReceived();
    }

    resetCounters();
    gso_errno = 0;
    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(1, gso_calls) << "fatal errors should not disable segmentation";
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldReportInvalidSocketOnSegmentedSend)
{
    m_transport.fd = -1;
    auto iov = uniformDatagrams(4, 256);

    ASSERT_EQ(-1, send(iov));
    EXPECT_EQ(EBADF, aeron_errcode());
    EXPECT_EQ(INITIAL_BYTES_SENT, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(0, sendmmsg_calls);
}

TEST_P(UdpChannelTransportGsoTest, shouldReportConnectedSegmentedFatalErrorWithConnectedAddress)
{
    connectSender(true);
    auto iov = uniformDatagrams(4, 256);
    gso_errno = ENETUNREACH;

    EXPECT_EQ(-1, send(iov));
    EXPECT_EQ(ENETUNREACH, aeron_errcode());
    EXPECT_NE(nullptr, std::strstr(aeron_errmsg(), "failed UDP_SEGMENT sendmsg: address="));
}

TEST_P(UdpChannelTransportGsoTest, shouldReportSegmentedFatalErrorWithFileDescriptorWhenNoAddress)
{
    connectSender(false);
    auto iov = uniformDatagrams(4, 256);
    gso_errno = ENETUNREACH;

    EXPECT_EQ(-1, send(iov.data(), iov.size(), nullptr));
    EXPECT_EQ(ENETUNREACH, aeron_errcode());
    EXPECT_NE(nullptr, std::strstr(aeron_errmsg(), "failed UDP_SEGMENT sendmsg: fd="));
}

TEST_P(UdpChannelTransportGsoTest, shouldReportOnlyDatagramsSentByPartialFallback)
{
    auto iov = uniformDatagrams(4, 256);
    gso_errno = EAGAIN;
    sendmmsg_limit = 2;

    ASSERT_EQ(2, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 512, m_bytes_sent);
    receiveAll(iov.data(), 2);
    expectNothingReceived();

    gso_errno = 0;
    sendmmsg_limit = 0;
    ASSERT_EQ(2, send(iov.data() + 2, 2, &m_address));
    EXPECT_EQ(INITIAL_BYTES_SENT + 1024, m_bytes_sent);
    receiveAll(iov.data() + 2, 2);
    expectNothingReceived();
}

TEST_P(UdpChannelTransportGsoTest, shouldDisableSegmentationForInvalidArgument)
{
    checkCapabilityErrorDisablesSegmentation(EINVAL);
}

TEST_P(UdpChannelTransportGsoTest, shouldDisableSegmentationForMissingProtocolOption)
{
    checkCapabilityErrorDisablesSegmentation(ENOPROTOOPT);
}

TEST_P(UdpChannelTransportGsoTest, shouldDisableSegmentationForUnsupportedOperation)
{
    checkCapabilityErrorDisablesSegmentation(EOPNOTSUPP);
}

TEST_P(UdpChannelTransportGsoTest, shouldDisableSegmentationForIoError)
{
    checkCapabilityErrorDisablesSegmentation(EIO);
}

/* The send endpoint stamps channel send timestamps into the frames before the transport sends them */

TEST_P(UdpChannelTransportGsoTest, shouldSegmentWithChannelSendTimestamps)
{
    m_transport.timestamp_flags = AERON_UDP_CHANNEL_TRANSPORT_CHANNEL_SND_TIMESTAMP;
    auto iov = datagrams({ 256, 256, 256, 128 });

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 3 * 256 + 128, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(256, gso_segment_size);
    EXPECT_EQ(0, sendmmsg_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldSegmentConnectedWithChannelSendTimestamps)
{
    m_transport.timestamp_flags = AERON_UDP_CHANNEL_TRANSPORT_CHANNEL_SND_TIMESTAMP;
    ASSERT_NO_FATAL_FAILURE(connectSender(true));
    auto iov = datagrams({ 256, 256, 256, 128 });

    ASSERT_EQ(4, send(iov.data(), iov.size(), nullptr));
    EXPECT_EQ(INITIAL_BYTES_SENT + 3 * 256 + 128, m_bytes_sent);
    EXPECT_EQ(1, gso_calls);
    EXPECT_EQ(0, sendmmsg_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldNotSegmentMediaAndChannelSendTimestamps)
{
    m_transport.timestamp_flags =
        AERON_UDP_CHANNEL_TRANSPORT_MEDIA_RCV_TIMESTAMP | AERON_UDP_CHANNEL_TRANSPORT_CHANNEL_SND_TIMESTAMP;
    auto iov = uniformDatagrams(4, 256);

    ASSERT_EQ(4, send(iov));
    EXPECT_EQ(INITIAL_BYTES_SENT + 4 * 256, m_bytes_sent);
    EXPECT_EQ(0, gso_calls);
    EXPECT_EQ(1, sendmmsg_calls);
    receiveAll(iov);
}

TEST_P(UdpChannelTransportGsoTest, shouldDisableSegmentationWithChannelSendTimestamps)
{
    m_transport.timestamp_flags = AERON_UDP_CHANNEL_TRANSPORT_CHANNEL_SND_TIMESTAMP;
    checkCapabilityErrorDisablesSegmentation(EOPNOTSUPP);
}

INSTANTIATE_TEST_SUITE_P(IPv4AndIPv6, UdpChannelTransportGsoTest, testing::Values(AF_INET, AF_INET6));
