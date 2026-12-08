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
package io.aeron;

import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.driver.ext.DebugChannelEndpointConfiguration;
import io.aeron.driver.ext.DebugSendChannelEndpoint;
import io.aeron.driver.ext.LossGenerator;
import io.aeron.exceptions.RegistrationException;
import io.aeron.logbuffer.BufferClaim;
import io.aeron.logbuffer.ControlledFragmentHandler;
import io.aeron.logbuffer.FragmentHandler;
import io.aeron.logbuffer.Header;
import io.aeron.logbuffer.RawBlockHandler;
import io.aeron.test.EventLogExtension;
import io.aeron.test.InterruptAfter;
import io.aeron.test.InterruptingTestCallback;
import io.aeron.test.SlowTest;
import io.aeron.test.SystemTestWatcher;
import io.aeron.test.Tests;
import io.aeron.test.driver.TestMediaDriver;
import org.agrona.BitUtil;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.collections.MutableBoolean;
import org.agrona.collections.MutableInteger;
import org.agrona.collections.MutableLong;
import org.agrona.concurrent.AgentInvoker;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static io.aeron.AeronCounters.DRIVER_PUBLISHER_LIMIT_TYPE_ID;
import static io.aeron.AeronCounters.DRIVER_PUBLISHER_POS_TYPE_ID;
import static io.aeron.AeronCounters.DRIVER_RECEIVER_NAKS_SENT_TYPE_ID;
import static io.aeron.AeronCounters.DRIVER_RECEIVER_POS_TYPE_ID;
import static io.aeron.AeronCounters.DRIVER_SENDER_BPE_TYPE_ID;
import static io.aeron.AeronCounters.DRIVER_SENDER_LIMIT_TYPE_ID;
import static io.aeron.AeronCounters.DRIVER_SENDER_NAKS_RECEIVED_TYPE_ID;
import static io.aeron.SystemTests.verifyLossOccurredForStream;
import static io.aeron.logbuffer.FrameDescriptor.BEGIN_FRAG_FLAG;
import static io.aeron.logbuffer.FrameDescriptor.END_FRAG_FLAG;
import static io.aeron.logbuffer.FrameDescriptor.FRAME_ALIGNMENT;
import static io.aeron.logbuffer.LogBufferDescriptor.LOG_BUFFER_TYPE_CONCURRENT_PUBLICATION;
import static io.aeron.logbuffer.LogBufferDescriptor.LOG_BUFFER_TYPE_EXCLUSIVE_PUBLICATION;
import static io.aeron.logbuffer.LogBufferDescriptor.LOG_BUFFER_TYPE_PUBLICATION_IMAGE;
import static io.aeron.logbuffer.LogBufferDescriptor.computeFragmentedFrameLength;
import static io.aeron.logbuffer.LogBufferDescriptor.type;
import static io.aeron.protocol.DataHeaderFlyweight.BEGIN_AND_END_FLAGS;
import static io.aeron.protocol.DataHeaderFlyweight.BEGIN_END_AND_EOS_FLAGS;
import static io.aeron.protocol.DataHeaderFlyweight.CURRENT_VERSION;
import static io.aeron.protocol.DataHeaderFlyweight.HDR_TYPE_DATA;
import static io.aeron.protocol.DataHeaderFlyweight.HDR_TYPE_RSP_SETUP;
import static io.aeron.protocol.DataHeaderFlyweight.HDR_TYPE_SM;
import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;
import static io.aeron.protocol.DataHeaderFlyweight.VERSION_FIELD_OFFSET;
import static java.util.Arrays.asList;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.agrona.BitUtil.SIZE_OF_INT;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith({ EventLogExtension.class, InterruptingTestCallback.class })
class PubAndSubTest
{
    private static final String IPC_URI = "aeron:ipc";

    private static List<String> channels()
    {
        return asList(
            "aeron:udp?endpoint=localhost:24325",
            "aeron:udp?endpoint=localhost:24325|session=id=55555",
            "aeron:udp?endpoint=224.20.30.39:24326|interface=localhost",
            IPC_URI);
    }

    @RegisterExtension
    final SystemTestWatcher watcher = new SystemTestWatcher();

    private static final int STREAM_ID = 1001;

    private final MediaDriver.Context driverContext = new MediaDriver.Context()
        .publicationConnectionTimeoutNs(MILLISECONDS.toNanos(300))
        .publicationLingerTimeoutNs(MILLISECONDS.toNanos(1000))
        .imageLivenessTimeoutNs(MILLISECONDS.toNanos(500))
        .timerIntervalNs(MILLISECONDS.toNanos(10))
        .aeronDirectoryName(CommonContext.generateRandomDirName())
        .threadingMode(ThreadingMode.SHARED);

    private final Aeron.Context clientContext = new Aeron.Context()
        .resourceLingerDurationNs(MILLISECONDS.toNanos(200))
        .subscriberErrorHandler(RethrowingErrorHandler.INSTANCE)
        .aeronDirectoryName(driverContext.aeronDirectoryName());

    private Aeron publishingClient;
    private Aeron subscribingClient;
    private TestMediaDriver driver;
    private Subscription subscription;
    private Publication publication;

    private final UnsafeBuffer buffer = new UnsafeBuffer(new byte[8192]);
    private final FragmentHandler fragmentHandler = mock(FragmentHandler.class);
    private final RawBlockHandler rawBlockHandler = mock(RawBlockHandler.class);
    private final AvailableImageHandler availableImageHandler = mock(AvailableImageHandler.class);
    private final UnavailableImageHandler unavailableImageHandler = mock(UnavailableImageHandler.class);

    private void launch(final String channel)
    {
        driver = TestMediaDriver.launch(driverContext, watcher);
        watcher.dataCollector().add(driver.context().aeronDirectory());

        subscribingClient = Aeron.connect(clientContext.clone());
        publishingClient = Aeron.connect(clientContext.clone());
        subscription = subscribingClient.addSubscription(
            channel, STREAM_ID, availableImageHandler, unavailableImageHandler);
        publication = publishingClient.addPublication(channel, STREAM_ID);
    }

    @AfterEach
    void after()
    {
        CloseHelper.closeAll(publishingClient, subscribingClient, driver);
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldReceivePublishedMessageViaPollFile(final String channel)
    {
        launch(channel);

        publishMessage();

        while (true)
        {
            final long bytes = subscription.rawPoll(rawBlockHandler, Integer.MAX_VALUE);
            if (bytes > 0)
            {
                break;
            }

            Tests.yield();
        }

        final long expectedOffset = 0L;
        final int expectedLength = BitUtil.align(HEADER_LENGTH + SIZE_OF_INT, FRAME_ALIGNMENT);

        final ArgumentCaptor<FileChannel> channelArgumentCaptor = ArgumentCaptor.forClass(FileChannel.class);
        verify(rawBlockHandler).onBlock(
            channelArgumentCaptor.capture(),
            eq(expectedOffset),
            any(UnsafeBuffer.class),
            eq((int)expectedOffset),
            eq(expectedLength),
            anyInt(),
            anyInt());

        assertTrue(channelArgumentCaptor.getValue().isOpen(), "File Channel is closed");
    }

    @ParameterizedTest
    @ValueSource(ints = { 1408, 128 })
    void shouldSendAndReceiveMessage(final int mtu)
    {
        launch("aeron:udp?endpoint=localhost:24325|mtu=" + mtu);
        final MutableInteger frameLength = new MutableInteger(-1);
        final MutableLong position = new MutableLong(-1);

        final int payloadLength = 500;
        final FragmentHandler handler = (buffer, offset, length, header) ->
        {
            frameLength.set(header.frameLength());
            position.set(header.position());
        };

        final FragmentHandler assembler =
            HEADER_LENGTH + payloadLength < mtu ? handler : new FragmentAssembler(handler);

        while (publication.offer(buffer, 0, payloadLength) < 0)
        {
            Tests.yield();
        }

        while (-1 == frameLength.get() || -1 == position.get())
        {
            subscription.poll(assembler, 10);
            Tests.yield();
        }

        assertEquals(HEADER_LENGTH + payloadLength, frameLength.get());
        assertEquals(subscription.imageAtIndex(0).position(), position.get());
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldContinueAfterBufferRollover(final String channel)
    {
        final int termBufferLength = 64 * 1024;
        final int numMessagesInTermBuffer = 64;
        final int messageLength = (termBufferLength / numMessagesInTermBuffer) - HEADER_LENGTH;
        final int numMessagesToSend = numMessagesInTermBuffer + 1;

        driverContext.publicationTermBufferLength(termBufferLength);

        launch(channel);

        for (int i = 0; i < numMessagesToSend; i++)
        {
            while (publication.offer(buffer, 0, messageLength) < 0L)
            {
                Tests.yield();
            }

            pollForFragment();
        }

        verify(fragmentHandler, times(numMessagesToSend)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(messageLength),
            any(Header.class));
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldContinueAfterRolloverWithMinimalPaddingHeader(final String channel)
    {
        final int termBufferLength = 64 * 1024;
        final int termBufferLengthMinusPaddingHeader = termBufferLength - HEADER_LENGTH;
        final int num1kMessagesInTermBuffer = 63;
        final int lastMessageLength =
            termBufferLengthMinusPaddingHeader - (num1kMessagesInTermBuffer * 1024) - HEADER_LENGTH;
        final int messageLength = 1024 - HEADER_LENGTH;

        driverContext.publicationTermBufferLength(termBufferLength);

        launch(channel);

        // lock step reception until we get to within 8 messages of the end
        for (int i = 0; i < num1kMessagesInTermBuffer - 7; i++)
        {
            while (publication.offer(buffer, 0, messageLength) < 0L)
            {
                Tests.yield();
            }

            pollForFragment();
        }

        for (int i = 7; i > 0; i--)
        {
            while (publication.offer(buffer, 0, messageLength) < 0L)
            {
                Tests.yield();
            }
        }

        // small enough to leave room for padding that is just a header
        while (publication.offer(buffer, 0, lastMessageLength) < 0L)
        {
            Tests.yield();
        }

        // no roll over
        while (publication.offer(buffer, 0, messageLength) < 0L)
        {
            Tests.yield();
        }

        final MutableInteger fragmentsRead = new MutableInteger();

        Tests.executeUntil(
            () -> fragmentsRead.value == 9,
            (j) ->
            {
                final int fragments = subscription.poll(fragmentHandler, 10);
                if (0 == fragments)
                {
                    Thread.yield();
                }
                fragmentsRead.value += fragments;
            },
            Integer.MAX_VALUE,
            MILLISECONDS.toNanos(500));

        final InOrder inOrder = inOrder(fragmentHandler);

        inOrder.verify(fragmentHandler, times(num1kMessagesInTermBuffer)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(messageLength),
            any(Header.class));
        inOrder.verify(fragmentHandler, times(1)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(lastMessageLength),
            any(Header.class));
        inOrder.verify(fragmentHandler, times(1)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(messageLength),
            any(Header.class));
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(20)
    @SlowTest
    void shouldReceivePublishedMessageOneForOneWithDataLoss(final String channel) throws IOException
    {
        assumeFalse(IPC_URI.equals(channel));

        final int termBufferLength = 64 * 1024;
        final int numMessagesInTermBuffer = 64;
        final int messageLength = (termBufferLength / numMessagesInTermBuffer) - HEADER_LENGTH;
        final int numMessagesToSend = 2 * numMessagesInTermBuffer;

        final LossGenerator noLossGenerator =
            DebugChannelEndpointConfiguration.lossGeneratorSupplier(0, 0);

        driverContext.publicationTermBufferLength(termBufferLength);

        driverContext.sendChannelEndpointSupplier(
            (udpChannel, statusIndicator, context) ->
                new DebugSendChannelEndpoint(udpChannel, statusIndicator, context, noLossGenerator, noLossGenerator));

        TestMediaDriver.enableRandomLoss(driverContext, 0.1, 0xcafebabeL, true, false);

        launch(channel);

        for (int i = 0; i < numMessagesToSend; i++)
        {
            while (publication.offer(buffer, 0, messageLength) < 0L)
            {
                Tests.yield();
            }

            pollForFragment();
        }

        verify(fragmentHandler, times(numMessagesToSend)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(messageLength),
            any(Header.class));

        verifyLossOccurredForStream(driverContext.aeronDirectoryName(), STREAM_ID);
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldReceivePublishedMessageBatchedWithDataLoss(final String channel) throws IOException
    {
        assumeFalse(IPC_URI.equals(channel));

        final int termBufferLength = 64 * 1024;
        final int numMessagesInTermBuffer = 64;
        final int messageLength = (termBufferLength / numMessagesInTermBuffer) - HEADER_LENGTH;
        final int numMessagesToSend = 2 * numMessagesInTermBuffer;
        final int numBatches = 4;
        final int numMessagesPerBatch = numMessagesToSend / numBatches;

        final LossGenerator noLossGenerator =
            DebugChannelEndpointConfiguration.lossGeneratorSupplier(0, 0);

        driverContext.publicationTermBufferLength(termBufferLength);

        driverContext.sendChannelEndpointSupplier(
            (udpChannel, statusIndicator, context) ->
                new DebugSendChannelEndpoint(udpChannel, statusIndicator, context, noLossGenerator, noLossGenerator));

        TestMediaDriver.enableRandomLoss(driverContext, 0.1, 0xcafebabeL, true, false);

        launch(channel);

        for (int i = 0; i < numBatches; i++)
        {
            for (int j = 0; j < numMessagesPerBatch; j++)
            {
                while (publication.offer(buffer, 0, messageLength) < 0L)
                {
                    Tests.yield();
                }
            }

            pollForBatch(numMessagesPerBatch);
        }

        verify(fragmentHandler, times(numMessagesToSend)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(messageLength),
            any(Header.class));

        verifyLossOccurredForStream(driverContext.aeronDirectoryName(), STREAM_ID);
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldContinueAfterBufferRolloverBatched(final String channel)
    {
        final int termBufferLength = 64 * 1024;
        final int numBatchesPerTerm = 4;
        final int numMessagesPerBatch = 16;
        final int numMessagesInTermBuffer = numMessagesPerBatch * numBatchesPerTerm;
        final int messageLength = (termBufferLength / numMessagesInTermBuffer) - HEADER_LENGTH;
        final int numMessagesToSend = numMessagesInTermBuffer + 1;

        driverContext.publicationTermBufferLength(termBufferLength);

        launch(channel);

        for (int i = 0; i < numBatchesPerTerm; i++)
        {
            for (int j = 0; j < numMessagesPerBatch; j++)
            {
                while (publication.offer(buffer, 0, messageLength) < 0L)
                {
                    Tests.yield();
                }
            }

            pollForBatch(numMessagesPerBatch);
        }

        while (publication.offer(buffer, 0, messageLength) < 0L)
        {
            Tests.yield();
        }

        final MutableInteger fragmentsRead = new MutableInteger();

        Tests.executeUntil(
            () -> fragmentsRead.value > 0,
            (j) ->
            {
                final int fragments = subscription.poll(fragmentHandler, 10);
                if (0 == fragments)
                {
                    Thread.yield();
                }
                fragmentsRead.value += fragments;
            },
            Integer.MAX_VALUE,
            MILLISECONDS.toNanos(900));

        verify(fragmentHandler, times(numMessagesToSend)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(messageLength),
            any(Header.class));
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldContinueAfterBufferRolloverWithPadding(final String channel)
    {
        /*
         * 65536 bytes in the buffer
         * 63 * 1032 = 65016
         * 65536 - 65016 = 520 bytes padding at the end
         * so, sending 64 messages causes last to overflow
         */
        final int termBufferLength = 64 * 1024;
        final int messageLength = 1032 - HEADER_LENGTH;
        final int numMessagesToSend = 64;

        driverContext.publicationTermBufferLength(termBufferLength);

        launch(channel);

        for (int i = 0; i < numMessagesToSend; i++)
        {
            while (publication.offer(buffer, 0, messageLength) < 0L)
            {
                Tests.yield();
            }

            pollForFragment();
        }

        verify(fragmentHandler, times(numMessagesToSend)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(messageLength),
            any(Header.class));
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldContinueAfterBufferRolloverWithPaddingBatched(final String channel)
    {
        /*
         * 65536 bytes in the buffer
         * 63 * 1032 = 65016
         * 65536 - 65016 = 520 bytes padding at the end
         * so, sending 64 messages causes last to overflow
         */
        final int termBufferLength = 64 * 1024;
        final int messageLength = 1032 - HEADER_LENGTH;
        final int numMessagesToSend = 64;
        final int numBatchesPerTerm = 4;
        final int numMessagesPerBatch = numMessagesToSend / numBatchesPerTerm;

        driverContext.publicationTermBufferLength(termBufferLength);

        launch(channel);

        for (int i = 0; i < numBatchesPerTerm; i++)
        {
            for (int j = 0; j < numMessagesPerBatch; j++)
            {
                while (publication.offer(buffer, 0, messageLength) < 0L)
                {
                    Tests.yield();
                }
            }

            pollForBatch(numMessagesPerBatch);
        }

        verify(fragmentHandler, times(numMessagesToSend)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(messageLength),
            any(Header.class));
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldReceiveOnlyAfterSendingUpToFlowControlLimit(final String channel)
    {
        /*
         * The subscriber will flow control before an entire term buffer. So, send until can't send anymore.
         * Then start up subscriber to drain.
         */
        final int termBufferLength = 64 * 1024;
        final int numMessagesPerTerm = 64;
        final int messageLength = (termBufferLength / numMessagesPerTerm) - HEADER_LENGTH;
        final int maxFails = 10000;
        int messagesSent = 0;

        driverContext.publicationTermBufferLength(termBufferLength);

        launch(channel);

        for (int i = 0; i < numMessagesPerTerm; i++)
        {
            int offerFails = 0;

            while (publication.offer(buffer, 0, messageLength) < 0L)
            {
                if (++offerFails > maxFails)
                {
                    break;
                }

                Tests.yield();
            }

            if (offerFails > maxFails)
            {
                break;
            }

            messagesSent++;
        }

        final MutableInteger fragmentsRead = new MutableInteger();
        final int messagesToReceive = messagesSent;

        Tests.executeUntil(
            () -> fragmentsRead.value >= messagesToReceive,
            (j) ->
            {
                final int fragments = subscription.poll(fragmentHandler, 10);
                if (0 == fragments)
                {
                    Thread.yield();
                }
                fragmentsRead.value += fragments;
            },
            Integer.MAX_VALUE,
            MILLISECONDS.toNanos(500));

        verify(fragmentHandler, times(messagesToReceive)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(messageLength),
            any(Header.class));
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldReceivePublishedMessageOneForOneWithReSubscription(final String channel)
    {
        final int termBufferLength = 64 * 1024;
        final int numMessagesInTermBuffer = 64;
        final int messageLength = (termBufferLength / numMessagesInTermBuffer) - HEADER_LENGTH;
        final int numMessagesToSendStageOne = numMessagesInTermBuffer / 2;

        driverContext.publicationTermBufferLength(termBufferLength);

        launch(channel);

        Tests.awaitConnected(subscription);

        for (int i = 0; i < numMessagesToSendStageOne; i++)
        {
            while (publication.offer(buffer, 0, messageLength) < 0L)
            {
                Tests.yield();
            }

            pollForFragment();
        }

        assertEquals(publication.position(), subscription.imageAtIndex(0).position());

        subscription.close();
        subscription = Tests.reAddSubscription(subscribingClient, channel, STREAM_ID);

        Tests.awaitConnected(subscription);

        for (int i = 0; i < numMessagesInTermBuffer; i++)
        {
            while (publication.offer(buffer, 0, messageLength) < 0L)
            {
                Tests.yield();
            }

            pollForFragment();
        }

        assertEquals(publication.position(), subscription.imageAtIndex(0).position());
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldFragmentExactMessageLengthsCorrectly(final String channel)
    {
        final int termBufferLength = 64 * 1024;
        final int numFragmentsPerMessage = 2;
        final int mtuLength = driverContext.mtuLength();
        final int frameLength = mtuLength - HEADER_LENGTH;
        final int messageLength = frameLength * numFragmentsPerMessage;
        final int numMessagesToSend = 2;
        final int numFramesToExpect = numMessagesToSend * numFragmentsPerMessage;

        driverContext.publicationTermBufferLength(termBufferLength);

        launch(channel);

        for (int i = 0; i < numMessagesToSend; i++)
        {
            while (publication.offer(buffer, 0, messageLength) < 0L)
            {
                Tests.yield();
            }
        }

        final MutableInteger fragmentsRead = new MutableInteger();

        Tests.executeUntil(
            () -> fragmentsRead.value > numFramesToExpect,
            (j) ->
            {
                final int fragments = subscription.poll(fragmentHandler, 10);
                if (0 == fragments)
                {
                    Thread.yield();
                }
                fragmentsRead.value += fragments;
            },
            Integer.MAX_VALUE,
            MILLISECONDS.toNanos(500));

        verify(fragmentHandler, times(numFramesToExpect)).onFragment(
            any(DirectBuffer.class),
            anyInt(),
            eq(frameLength),
            any(Header.class));
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldNoticeDroppedSubscriber(final String channel)
    {
        launch(channel);

        Tests.awaitConnected(publication);

        subscription.close();

        while (publication.isConnected())
        {
            Tests.yield();
        }
    }

    @Test
    void shouldAllowSubscriptionsIfUsingTagsAndParametersAndAllMatch()
    {
        launch("aeron:ipc");

        final String pubChannel = "aeron:udp?control-mode=dynamic|control=127.0.0.1:9999";
        final String channel = "aeron:udp?endpoint=127.0.0.1:0|control=127.0.0.1:9999|tags=1001";
        try (
            Publication pub = subscribingClient.addPublication(pubChannel, 1000);
            Subscription sub1 = subscribingClient.addSubscription(channel, 1000);
            Subscription sub2 = subscribingClient.addSubscription(channel, 1000))
        {
            Tests.awaitConnected(sub1);
            Tests.awaitConnected(sub2);
            Tests.awaitConnected(pub);
        }
    }

    @Test
    void shouldRejectSubscriptionsIfUsingTagsAndParametersAndEndpointDoesNotMatchEndpointWithExplicitControl()
    {
        watcher.ignoreErrorsMatching((s) -> s.contains("has mismatched endpoint or control"));
        launch("aeron:ipc");

        final ChannelUriStringBuilder builder = new ChannelUriStringBuilder(
            "aeron:udp?endpoint=127.0.0.1:0|control=127.0.0.1:9999|tags=1001");

        try (Subscription ignore1 = subscribingClient.addSubscription(builder.build(), 1000))
        {
            Objects.requireNonNull(ignore1);
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addSubscription(builder.endpoint("127.0.0.1:9999").build(), 1000));
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addSubscription(builder.endpoint("127.0.0.2:0").build(), 1000));
        }
    }

    @Test
    void shouldRejectSubscriptionsIfUsingTagsAndParametersAndEndpointDoesNotMatchEndpointWithoutControl()
    {
        watcher.ignoreErrorsMatching((s) -> s.contains("has mismatched endpoint or control"));
        launch("aeron:ipc");

        final ChannelUriStringBuilder builder = new ChannelUriStringBuilder(
            "aeron:udp?endpoint=127.0.0.1:9999|tags=1001");

        try (Subscription ignore1 = subscribingClient.addSubscription(builder.build(), 1000))
        {
            Objects.requireNonNull(ignore1);
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addSubscription(builder.endpoint("127.0.0.1:0").build(), 1000));
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addSubscription(builder.endpoint("127.0.0.2:9999").build(), 1000));
        }
    }

    @Test
    void shouldRejectSubscriptionsIfUsingTagsAndParametersAndEndpointDoesNotMatchControl()
    {
        watcher.ignoreErrorsMatching((s) -> s.contains("has mismatched endpoint or control"));
        launch("aeron:ipc");

        final ChannelUriStringBuilder builder = new ChannelUriStringBuilder(
            "aeron:udp?endpoint=127.0.0.1:0|control=127.0.0.1:9999|tags=1001");

        try (Subscription ignore1 = subscribingClient.addSubscription(builder.build(), 1000))
        {
            Objects.requireNonNull(ignore1);
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addSubscription(builder.controlEndpoint("127.0.0.1:10000").build(), 1000));
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addSubscription(builder.controlEndpoint("127.0.0.2:9999").build(), 1000));
        }
    }

    @Test
    void shouldRejectSubscriptionsIfUsingTagsAndParametersAndEndpointDoesNotMatchSocketReceiveBufferLength()
    {
        watcher.ignoreErrorsMatching((s) -> true);
        launch("aeron:ipc");

        final ChannelUriStringBuilder builder = new ChannelUriStringBuilder(
            "aeron:udp?endpoint=127.0.0.1:0|control=127.0.0.1:9999|so-rcvbuf=128K|tags=1001");

        try (Subscription ignore1 = subscribingClient.addSubscription(builder.build(), 1000))
        {
            Objects.requireNonNull(ignore1);
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addSubscription(builder.socketRcvbufLength(64 * 1024).build(), 1000));
        }
    }

    @Test
    void shouldAllowPublicationsIfUsingTagsAndParametersAndAllMatch()
    {
        launch("aeron:ipc");

        final String channel = "aeron:udp?endpoint=127.0.0.1:9999|control=127.0.0.1:0|tags=1001";
        try (
            Publication ignore1 = subscribingClient.addPublication(channel, 1000);
            Publication ignore2 = subscribingClient.addPublication(channel, 1000))
        {
            Objects.requireNonNull(ignore1);
            Objects.requireNonNull(ignore2);
        }
    }

    @Test
    void shouldRejectPublicationsIfUsingTagsAndParametersAndEndpointDoesNotMatchEndpointWithExplicitControl()
    {
        watcher.ignoreErrorsMatching((s) -> s.contains("has mismatched endpoint or control"));
        launch("aeron:ipc");

        final ChannelUriStringBuilder builder = new ChannelUriStringBuilder(
            "aeron:udp?endpoint=127.0.0.1:10000|control=127.0.0.1:0|tags=1001");

        try (Publication ignore1 = subscribingClient.addPublication(builder.build(), 1000))
        {
            Objects.requireNonNull(ignore1);
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addPublication(builder.endpoint("127.0.0.1:9999").build(), 1000));
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addPublication(builder.endpoint("127.0.0.2:10000").build(), 1000));
        }
    }

    @Test
    void shouldRejectPublicationsIfUsingTagsAndParametersAndEndpointDoesNotMatchEndpointWithoutControl()
    {
        watcher.ignoreErrorsMatching((s) -> s.contains("has mismatched endpoint or control"));
        launch("aeron:ipc");

        final ChannelUriStringBuilder builder = new ChannelUriStringBuilder(
            "aeron:udp?endpoint=127.0.0.1:10000|tags=1001");

        try (Subscription ignore1 = subscribingClient.addSubscription(builder.build(), 1000))
        {
            Objects.requireNonNull(ignore1);
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addSubscription(builder.endpoint("127.0.0.1:9999").build(), 1000));
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addSubscription(builder.endpoint("127.0.0.2:10000").build(), 1000));
        }
    }

    @Test
    void shouldRejectPublicationsIfUsingTagsAndParametersAndEndpointDoesNotMatchControl()
    {
        watcher.ignoreErrorsMatching((s) -> s.contains("has mismatched endpoint or control"));
        launch("aeron:ipc");

        final ChannelUriStringBuilder builder = new ChannelUriStringBuilder(
            "aeron:udp?endpoint=127.0.0.1:10000|control=127.0.0.1:0|tags=1001");

        try (Publication ignore1 = subscribingClient.addPublication(builder.build(), 1000))
        {
            Objects.requireNonNull(ignore1);
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addPublication(builder.controlEndpoint("127.0.0.1:10000").build(), 1000));
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addPublication(builder.controlEndpoint("127.0.0.2:0").build(), 1000));
        }
    }

    @Test
    void shouldRejectPublicationsIfUsingTagsAndParametersAndMtuDoesNotMatch()
    {
        watcher.ignoreErrorsMatching((s) -> true);
        launch("aeron:ipc");

        final ChannelUriStringBuilder builder = new ChannelUriStringBuilder(
            "aeron:udp?endpoint=127.0.0.1:10000|control=127.0.0.1:0|mtu=1408|tags=1001");

        try (Publication ignore1 = subscribingClient.addPublication(builder.build(), 1000))
        {
            Objects.requireNonNull(ignore1);
            assertThrows(
                RegistrationException.class,
                () -> subscribingClient.addPublication(builder.mtu(8192).build(), 1000));
        }
    }

    @ParameterizedTest
    @MethodSource("fragmentAssemblers")
    @SuppressWarnings("MethodLength")
    void shouldReturnCompleteHeaderForAssembledMessages(final Class<?> assemblerClass)
        throws ReflectiveOperationException
    {
        final ArrayList<ExpectedFragment> messages = new ArrayList<>();
        final MutableInteger messageIndex = new MutableInteger();
        final FragmentHandler rawFragmentHandler =
            (buffer, offset, length, header) -> verifyFragment(buffer, offset, length, header, messageIndex, messages);
        final FragmentHandler fragmentAssembler;
        final ControlledFragmentHandler controlledFragmentAssembler;
        if (FragmentHandler.class.isAssignableFrom(assemblerClass))
        {
            fragmentAssembler = (FragmentHandler)assemblerClass.getConstructor(FragmentHandler.class)
                .newInstance(rawFragmentHandler);
            controlledFragmentAssembler = null;
        }
        else
        {
            final ControlledFragmentHandler delegate = (buffer, offset, length, header) ->
            {
                rawFragmentHandler.onFragment(buffer, offset, length, header);
                return ControlledFragmentHandler.Action.COMMIT;
            };
            controlledFragmentAssembler =
                (ControlledFragmentHandler)assemblerClass.getConstructor(ControlledFragmentHandler.class)
                    .newInstance(delegate);
            fragmentAssembler = null;
        }

        final int mtu = 2048;
        final int maxPayloadLength = mtu - HEADER_LENGTH;
        final int termLength = 64 * 1024;
        final int paddingLength = 1376;
        final int termOffset = termLength - paddingLength;
        final int initialTermId = 5;
        final int termId = 13;
        final long initialPosition = termLength * (termId - initialTermId) + termOffset;
        final UnsafeBuffer data = new UnsafeBuffer(new byte[maxPayloadLength * 3 + 317]);
        ThreadLocalRandom.current().nextBytes(data.byteArray());
        launch("aeron:ipc?mtu=" + mtu + "|term-length=64K|init-term-id=" + initialTermId +
            "|term-id=" + termId + "|term-offset=" + termOffset);

        try (Subscription unfragmentedSubscription =
            subscribingClient.addSubscription(subscription.channel(), STREAM_ID))
        {
            Tests.awaitConnected(publication);
            Tests.awaitConnected(subscription);
            Tests.awaitConnected(unfragmentedSubscription);

            final BufferClaim bufferClaim = new BufferClaim();
            final int firstMessageLength = 100;
            while (publication.tryClaim(firstMessageLength, bufferClaim) < 0)
            {
                Tests.yield();
            }
            final int headerType = HDR_TYPE_RSP_SETUP;
            final byte expectedFlags = (byte)(BEGIN_END_AND_EOS_FLAGS | 0xA);
            final long reservedValue = 13131313139871L;
            bufferClaim.headerType(headerType);
            bufferClaim.flags(expectedFlags);
            bufferClaim.reservedValue(reservedValue);
            bufferClaim.buffer().putBytes(bufferClaim.offset(), data, 0, firstMessageLength);
            bufferClaim.commit();

            final long secondReservedValue = -4239462982749823794L;
            final MutableLong fragmentedReservedValue = new MutableLong(secondReservedValue);
            final ReservedValueSupplier reservedValueSupplier =
                (tb, to, fl) -> fragmentedReservedValue.getAndAdd(reservedValue);
            while (publication.offer(data, 0, data.capacity(), reservedValueSupplier) < 0)
            {
                Tests.yield();
            }
            final int fragmentedMessageLength = computeFragmentedFrameLength(data.capacity(), maxPayloadLength);
            final int frameLength = HEADER_LENGTH + data.capacity();
            final int position1 = ((termId + 1 - initialTermId) * termLength) + fragmentedMessageLength;

            long position2;
            while ((position2 = publication.tryClaim(maxPayloadLength, bufferClaim)) < 0)
            {
                Tests.yield();
            }
            bufferClaim.headerType(HDR_TYPE_SM);
            bufferClaim.flags((byte)0xFF);
            bufferClaim.reservedValue(42);
            bufferClaim.buffer().putBytes(bufferClaim.offset(), data, 0, maxPayloadLength);
            bufferClaim.commit();

            messageIndex.set(0);
            messages.clear();
            final Image fragmentedImage = subscription.imageAtIndex(0);
            messages.add(new ExpectedFragment(
                fragmentedImage,
                firstMessageLength + HEADER_LENGTH,
                CURRENT_VERSION,
                expectedFlags,
                (short)headerType,
                termOffset,
                publication.sessionId(),
                STREAM_ID,
                termId,
                reservedValue,
                initialTermId,
                publication.positionBitsToShift(),
                BitUtil.align(initialPosition + firstMessageLength + HEADER_LENGTH, FRAME_ALIGNMENT),
                data,
                0,
                firstMessageLength));
            messages.add(new ExpectedFragment(
                fragmentedImage,
                frameLength,
                CURRENT_VERSION,
                (byte)BEGIN_AND_END_FLAGS,
                (short)HDR_TYPE_DATA,
                0,
                publication.sessionId(),
                STREAM_ID,
                termId + 1,
                secondReservedValue,
                initialTermId,
                publication.positionBitsToShift(),
                position1,
                data,
                0,
                data.capacity()));
            messages.add(new ExpectedFragment(
                fragmentedImage,
                mtu,
                CURRENT_VERSION,
                (byte)0xFF,
                (short)HDR_TYPE_SM,
                fragmentedMessageLength,
                publication.sessionId(),
                STREAM_ID,
                termId + 1,
                42,
                initialTermId,
                publication.positionBitsToShift(),
                position2,
                data,
                0,
                maxPayloadLength));

            if (null != fragmentAssembler)
            {
                while (messages.size() != messageIndex.get())
                {
                    if (0 == subscription.poll(fragmentAssembler, 10))
                    {
                        Tests.yield();
                    }
                }
            }
            else
            {
                while (messages.size() != messageIndex.get())
                {
                    if (0 == subscription.controlledPoll(controlledFragmentAssembler, 10))
                    {
                        Tests.yield();
                    }
                }
            }

            messageIndex.set(0);
            messages.clear();
            final Image unfragmentedImage = unfragmentedSubscription.imageAtIndex(0);
            messages.add(new ExpectedFragment(
                unfragmentedImage,
                firstMessageLength + HEADER_LENGTH,
                CURRENT_VERSION,
                expectedFlags,
                (short)headerType,
                termOffset,
                publication.sessionId(),
                STREAM_ID,
                termId,
                reservedValue,
                initialTermId,
                publication.positionBitsToShift(),
                BitUtil.align(initialPosition + firstMessageLength + HEADER_LENGTH, FRAME_ALIGNMENT),
                data,
                0,
                firstMessageLength));
            messages.add(new ExpectedFragment(
                unfragmentedImage,
                mtu,
                CURRENT_VERSION,
                BEGIN_FRAG_FLAG,
                (short)HDR_TYPE_DATA,
                0,
                publication.sessionId(),
                STREAM_ID,
                termId + 1,
                secondReservedValue,
                initialTermId,
                publication.positionBitsToShift(),
                (termId + 1 - initialTermId) * termLength + mtu,
                data,
                0,
                maxPayloadLength));
            messages.add(new ExpectedFragment(
                unfragmentedImage,
                mtu,
                CURRENT_VERSION,
                (byte)0,
                (short)HDR_TYPE_DATA,
                mtu,
                publication.sessionId(),
                STREAM_ID,
                termId + 1,
                secondReservedValue + reservedValue,
                initialTermId,
                publication.positionBitsToShift(),
                ((termId + 1 - initialTermId) * termLength) + 2 * mtu,
                data,
                maxPayloadLength,
                maxPayloadLength));
            messages.add(new ExpectedFragment(
                unfragmentedImage,
                mtu,
                CURRENT_VERSION,
                (byte)0,
                (short)HDR_TYPE_DATA,
                2 * mtu,
                publication.sessionId(),
                STREAM_ID,
                termId + 1,
                secondReservedValue + 2 * reservedValue,
                initialTermId,
                publication.positionBitsToShift(),
                ((termId + 1 - initialTermId) * termLength) + 3 * mtu,
                data,
                2 * maxPayloadLength,
                maxPayloadLength));
            messages.add(new ExpectedFragment(
                unfragmentedImage,
                317 + HEADER_LENGTH,
                CURRENT_VERSION,
                END_FRAG_FLAG,
                (short)HDR_TYPE_DATA,
                3 * mtu,
                publication.sessionId(),
                STREAM_ID,
                termId + 1,
                secondReservedValue + 3 * reservedValue,
                initialTermId,
                publication.positionBitsToShift(),
                position1,
                data,
                3 * maxPayloadLength,
                317));
            messages.add(new ExpectedFragment(
                unfragmentedImage,
                mtu,
                CURRENT_VERSION,
                (byte)0xFF,
                (short)HDR_TYPE_SM,
                fragmentedMessageLength,
                publication.sessionId(),
                STREAM_ID,
                termId + 1,
                42,
                initialTermId,
                publication.positionBitsToShift(),
                position2,
                data,
                0,
                maxPayloadLength));

            while (messages.size() != messageIndex.get())
            {
                if (0 == unfragmentedSubscription.poll(rawFragmentHandler, 1))
                {
                    Tests.yield();
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("channels")
    void shouldMarkPublicationNotConnectedWhenItLoosesAllSubscribers(final String channel)
    {
        TestMediaDriver.notSupportedOnCMediaDriver("publication image state management");

        driverContext.timerIntervalNs(MILLISECONDS.toNanos(1500))
            .publicationConnectionTimeoutNs(SECONDS.toNanos(2));
        launch(channel);
        Tests.awaitConnected(publication);
        Tests.awaitConnected(subscription);

        final BufferClaim bufferClaim = new BufferClaim();
        final ThreadLocalRandom random = ThreadLocalRandom.current();
        while (publication.tryClaim(random.nextInt(1, 1000), bufferClaim) < 0)
        {
            Tests.yield();
        }
        final int msgLength = bufferClaim.length();
        bufferClaim.buffer().setMemory(bufferClaim.offset(), msgLength, (byte)random.nextInt());
        bufferClaim.commit();

        final MutableBoolean received = new MutableBoolean();
        final FragmentHandler fragmentHandler = (buffer, offset, length, header) ->
        {
            received.set(true);
            assertEquals(msgLength, length);
        };
        while (0 == subscription.poll(fragmentHandler, 1))
        {
            Tests.yield();
        }
        assertTrue(received.get());

        subscription.close();

        final long startNs = System.nanoTime();
        Tests.await(() -> !publication.isConnected());
        final long durationNs = System.nanoTime() - startNs;
        assertThat(durationNs, lessThan(driver.context().timerIntervalNs() / 2));
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldCleanupImagesWhenPublicationIsClosed(final String channel)
    {
        final AtomicInteger unavailableCount = new AtomicInteger();
        doAnswer(invocation ->
        {
            unavailableCount.getAndIncrement();
            return null;
        }).when(unavailableImageHandler).onUnavailableImage(any(Image.class));

        launch(channel);
        final Subscription sub2 =
            subscribingClient.addSubscription(channel, STREAM_ID, availableImageHandler, unavailableImageHandler);
        Tests.awaitConnected(publication);
        Tests.awaitConnected(subscription);
        Tests.awaitConnected(sub2);

        final BufferClaim bufferClaim = new BufferClaim();
        final int msgLength = 555;
        while (publication.tryClaim(msgLength, bufferClaim) < 0)
        {
            Tests.yield();
        }
        bufferClaim.buffer().setMemory(bufferClaim.offset(), msgLength, (byte)0xFF);
        bufferClaim.commit();

        final Image image = subscription.imageAtIndex(0);
        final Image image2 = sub2.imageAtIndex(0);
        assertNotSame(image, image2);
        assertEquals(image.correlationId(), image2.correlationId());

        while (0 == image.poll(fragmentHandler, 1) || 0 == image2.poll(fragmentHandler, 1))
        {
            Tests.yield();
        }
        verify(fragmentHandler, times(2)).onFragment(
            any(DirectBuffer.class), eq(HEADER_LENGTH), eq(msgLength), any(Header.class));

        final Path aeronDir = driver.context().aeronDirectory().toPath();
        final Path pubLogBuffer = aeronDir.resolve("publications/" + publication.registrationId() + ".logbuffer");
        final Path imageLogBuffer;
        if (ChannelUri.parse(channel).isIpc())
        {
            imageLogBuffer = pubLogBuffer;
        }
        else
        {
            imageLogBuffer = aeronDir.resolve("images/" + image.correlationId() + ".logbuffer");
        }
        assertTrue(Files.exists(pubLogBuffer));
        assertTrue(Files.exists(imageLogBuffer));

        publication.close();

        Tests.await(() -> 2 == unavailableCount.get());
        assertEquals(0, subscription.imageCount());
        assertEquals(0, sub2.imageCount());

        while (Files.exists(pubLogBuffer) || Files.exists(imageLogBuffer))
        {
            Tests.yield();
        }
        assertFalse(Files.exists(pubLogBuffer));
        assertFalse(Files.exists(imageLogBuffer));
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldAssignOwnerIdForEachStreamCounter(final String channel)
    {
        launch(channel);
        Tests.awaitConnected(publication);
        Tests.awaitConnected(subscription);

        final CountersReader countersReader = subscribingClient.countersReader();
        verifyStreamCounters(countersReader, subscription.registrationId(), subscribingClient.clientId());

        verifyStreamCounters(countersReader, publication.registrationId(), publishingClient.clientId());
    }

    @ParameterizedTest
    @MethodSource("channels")
    @InterruptAfter(10)
    void shouldReflectPublicationTypeInTheCountersAndLogMetadata(final String channel)
    {
        launch(channel);

        final ExclusivePublication exclusivePublication =
            publishingClient.addExclusivePublication(channel, STREAM_ID + 1);
        Tests.awaitConnected(publication);
        Tests.awaitConnected(subscription);

        final CountersReader countersReader = subscribingClient.countersReader();
        final int concurrentPubPosCounterId = countersReader.findByTypeIdAndRegistrationId(
            DRIVER_PUBLISHER_POS_TYPE_ID, publication.registrationId());
        assertThat(
            countersReader.getCounterLabel(concurrentPubPosCounterId),
            startsWith("pub-pos (concurrent): "));
        final int exclusivePubPosCounterId = countersReader.findByTypeIdAndRegistrationId(
            DRIVER_PUBLISHER_POS_TYPE_ID, exclusivePublication.registrationId());
        assertThat(
            countersReader.getCounterLabel(exclusivePubPosCounterId),
            startsWith("pub-pos (exclusive): "));

        verifyLogBufferType(publication.registrationId(), "publications", LOG_BUFFER_TYPE_CONCURRENT_PUBLICATION);
        verifyLogBufferType(
            exclusivePublication.registrationId(), "publications", LOG_BUFFER_TYPE_EXCLUSIVE_PUBLICATION);

        if (ChannelUri.parse(channel).isUdp())
        {
            final Image image = subscription.imageBySessionId(publication.sessionId());
            verifyLogBufferType(image.correlationId(), "images", LOG_BUFFER_TYPE_PUBLICATION_IMAGE);
        }
    }

    @ParameterizedTest
    @EnumSource(ThreadingMode.class)
    @InterruptAfter(5)
    void shouldSharePublicationImagesBetweenSubscriptions(final ThreadingMode threadingMode)
    {
        if (ThreadingMode.INVOKER == threadingMode)
        {
            TestMediaDriver.notSupportedOnCMediaDriver("INVOKER mode tests require Java media driver");
        }

        testImageSharing(threadingMode, "aeron:udp?term-length=64k|endpoint=localhost:20802", 12345);
    }

    @ParameterizedTest
    @EnumSource(ThreadingMode.class)
    @InterruptAfter(5)
    void shouldShareLogBufferForIpc(final ThreadingMode threadingMode)
    {
        if (ThreadingMode.INVOKER == threadingMode)
        {
            TestMediaDriver.notSupportedOnCMediaDriver("INVOKER mode tests require Java media driver");
        }

        testImageSharing(threadingMode, "aeron:ipc?term-length=64k", 777);
    }

    @SuppressWarnings("MethodLength")
    private void testImageSharing(final ThreadingMode threadingMode, final String channel, final int streamId)
    {
        driverContext
            .threadingMode(threadingMode)
            .publicationReservedSessionIdLow(0)
            .publicationReservedSessionIdHigh(1000);
        driver = TestMediaDriver.launch(driverContext, watcher);
        watcher.dataCollector().add(driver.context().aeronDirectory());

        final AgentInvoker driverAgentInvoker = driver.sharedAgentInvoker();
        final Aeron.Context clientCtx = new Aeron.Context()
            .aeronDirectoryName(driverContext.aeronDirectoryName())
            .driverAgentInvoker(driverAgentInvoker)
            .useConductorAgentInvoker(true)
            .subscriberErrorHandler(RethrowingErrorHandler.INSTANCE);
        subscribingClient = Aeron.connect(clientCtx.clone());
        publishingClient = Aeron.connect(clientCtx.clone());

        final Subscription sub1 = subscribingClient.addSubscription(channel, streamId);
        final Publication pub1 = publishingClient.addPublication(channel, streamId);
        final Publication pub2 = subscribingClient.addPublication(channel, streamId);
        assertNotEquals(pub1.registrationId(), pub2.registrationId());
        assertEquals(pub1.registrationId(), pub2.originalRegistrationId());
        assertEquals(pub1.sessionId(), pub2.sessionId());

        while (!pub1.isConnected() || !pub2.isConnected() || !sub1.isConnected())
        {
            invokeInvokers();
        }

        final CountersReader pubCounters = publishingClient.countersReader();
        final int pub1LimitCounterId = pubCounters
            .findByTypeIdAndRegistrationId(DRIVER_PUBLISHER_LIMIT_TYPE_ID, pub1.registrationId());
        assertNotEquals(CountersReader.NULL_COUNTER_ID, pub1LimitCounterId);
        Tests.await(() -> 0 != pubCounters.getCounterValue(pub1LimitCounterId));

        publishRandomData(pub1);

        final Image sub1Img1 = sub1.imageBySessionId(pub1.sessionId());
        assertEquals(0, sub1Img1.joinPosition());
        final FragmentHandler fragmentHandler = (data, offset, length, header) ->
        {
            final byte[] bytes = buffer.byteArray();
            assertEquals(bytes.length, length);
            for (int i = 0; i < length; i++)
            {
                assertEquals(bytes[i], data.getByte(offset + i));
            }
        };
        final ImageFragmentAssembler messageAssembler1 = new ImageFragmentAssembler(fragmentHandler);
        pollImageFully(sub1Img1, pub1, messageAssembler1);
        assertEquals(pub1.position(), sub1Img1.position());

        final long positionMsg2 = pub1.position();

        publishRandomData(pub2);
        pollImageFully(sub1Img1, pub2, messageAssembler1);
        assertEquals(pub2.position(), sub1Img1.position());
        assertEquals(pub2.position(), pub1.position());

        Tests.await(() -> pubCounters.getCounterValue(pub1LimitCounterId) > positionMsg2 + pub1.termBufferLength() / 2);

        final Subscription sub2 =
            subscribingClient.addSubscription(ChannelUri.addSessionId(channel, pub1.sessionId()), streamId);
        while (!sub2.isConnected())
        {
            invokeInvokers();
        }

        final ImageFragmentAssembler messageAssembler2 = new ImageFragmentAssembler(fragmentHandler);
        final Image sub2Img1 = sub2.imageBySessionId(pub1.sessionId());
        assertThat(sub2Img1.joinPosition(), allOf(greaterThan(positionMsg2), lessThanOrEqualTo(pub1.position())));
        assertNotSame(sub1Img1, sub2Img1);
        assertEquals(sub1Img1.correlationId(), sub2Img1.correlationId());

        publishRandomData(pub1);

        pollImageFully(sub1Img1, pub1, messageAssembler1);
        pollImageFully(sub2Img1, pub1, messageAssembler2);

        assertEquals(pub1.position(), sub1Img1.position());
        assertEquals(pub1.position(), sub2Img1.position());

        final ChannelUri channelUri = ChannelUri.parse(channel);
        channelUri.put(CommonContext.SESSION_ID_PARAM_NAME, "42");
        final long initialPosition = 1024L * 1024 * 1024 * 1024 * 17;
        channelUri.initialPosition(initialPosition, 555, 128 * 1024);
        final Publication pub3 = publishingClient.addExclusivePublication(channelUri.toString(), streamId);
        assertEquals(initialPosition, pub3.position());

        Image sub1Img2;
        while (null == (sub1Img2 = sub1.imageBySessionId(pub3.sessionId())))
        {
            invokeInvokers();
        }
        assertEquals(pub3.position(), sub1Img2.joinPosition());
        assertEquals(pub3.position(), sub1Img2.position());

        assertEquals(2, sub1.imageCount());
        assertNotEquals(sub1Img1.correlationId(), sub1Img2.correlationId());

        publishRandomData(pub3);
        pollImageFully(sub1Img2, pub3, messageAssembler1);

        verifyLogBufferType(pub1.registrationId(), "publications", LOG_BUFFER_TYPE_CONCURRENT_PUBLICATION);
        verifyLogBufferType(pub3.registrationId(), "publications", LOG_BUFFER_TYPE_EXCLUSIVE_PUBLICATION);
        if (ChannelUri.parse(channel).isUdp())
        {
            verifyLogBufferType(sub1Img1.correlationId(), "images", LOG_BUFFER_TYPE_PUBLICATION_IMAGE);
            verifyLogBufferType(sub1Img2.correlationId(), "images", LOG_BUFFER_TYPE_PUBLICATION_IMAGE);
        }
    }

    private void invokeInvokers()
    {
        invoke(driver.sharedAgentInvoker());
        invoke(publishingClient.conductorAgentInvoker());
        invoke(subscribingClient.conductorAgentInvoker());
    }

    private void invoke(final AgentInvoker invoker)
    {
        if (null != invoker)
        {
            invoker.invoke();
        }
    }

    private void pollImageFully(
        final Image image, final Publication pub, final ImageFragmentAssembler messageHandler)
    {
        while (image.position() < pub.position())
        {
            image.poll(messageHandler, 1);
            invokeInvokers();
        }
    }

    private void publishRandomData(final Publication pub)
    {
        ThreadLocalRandom.current().nextBytes(buffer.byteArray());
        invokeInvokers();
        while (pub.offer(buffer) < 0)
        {
            invokeInvokers();
        }
    }

    private void verifyLogBufferType(final long registrationId, final String dir, final byte expectedType)
    {
        try (LogBuffers logBuffers =
            new LogBuffers(driver.aeronDirectoryName() + "/" + dir + "/" + registrationId + ".logbuffer"))
        {
            final UnsafeBuffer metaDataBuffer = logBuffers.metaDataBuffer();
            assertEquals(expectedType, type(metaDataBuffer));
        }
    }

    private static void verifyStreamCounters(
        final CountersReader countersReader, final long registrationId, final long clientId)
    {
        countersReader.forEach(
            (int counterId, int typeId, DirectBuffer keyBuffer, String label) ->
            {
                if ((typeId >= DRIVER_PUBLISHER_LIMIT_TYPE_ID &&
                    typeId <= DRIVER_RECEIVER_POS_TYPE_ID ||
                    (DRIVER_SENDER_LIMIT_TYPE_ID == typeId ||
                        DRIVER_PUBLISHER_POS_TYPE_ID == typeId ||
                        DRIVER_SENDER_BPE_TYPE_ID == typeId ||
                        DRIVER_SENDER_NAKS_RECEIVED_TYPE_ID == typeId ||
                        DRIVER_RECEIVER_NAKS_SENT_TYPE_ID == typeId)) &&
                    countersReader.getCounterRegistrationId(counterId) == registrationId)
                {
                    assertEquals(clientId, countersReader.getCounterOwnerId(counterId), label);
                }
            });
    }

    private static void verifyFragment(
        final DirectBuffer buffer,
        final int offset,
        final int length,
        final Header header,
        final MutableInteger messageIndex,
        final ArrayList<ExpectedFragment> messages)
    {
        final int index = messageIndex.getAndIncrement();
        final Supplier<String> errorMsg = () -> "index=" + index;
        final ExpectedFragment expectedFragment = messages.get(index);
        assertSame(expectedFragment.image, header.context(), errorMsg);
        assertEquals(expectedFragment.frameLength, header.frameLength(), errorMsg);
        assertEquals(
            expectedFragment.version,
            header.buffer().getByte(header.offset() + VERSION_FIELD_OFFSET),
            errorMsg);
        assertEquals(expectedFragment.flags, header.flags(), errorMsg);
        assertEquals(expectedFragment.type, (short)header.type(), errorMsg);
        assertEquals(expectedFragment.termOffset, header.termOffset(), errorMsg);
        assertEquals(expectedFragment.sessionId, header.sessionId(), errorMsg);
        assertEquals(expectedFragment.streamId, header.streamId(), errorMsg);
        assertEquals(expectedFragment.termId, header.termId(), errorMsg);
        assertEquals(expectedFragment.reservedValue, header.reservedValue(), errorMsg);
        assertEquals(expectedFragment.initialTermId, header.initialTermId(), errorMsg);
        assertEquals(expectedFragment.positionBitsToShift, header.positionBitsToShift(), errorMsg);
        assertEquals(expectedFragment.position, header.position(), errorMsg);
        assertEquals(expectedFragment.payload.length, length, errorMsg);
        for (int i = 0; i < length; i++)
        {
            assertEquals(expectedFragment.payload[i], buffer.getByte(offset + i), errorMsg);
        }
    }

    private void publishMessage()
    {
        buffer.putInt(0, 1);

        while (publication.offer(buffer, 0, SIZE_OF_INT) < 0L)
        {
            Tests.yield();
        }
    }

    private void pollForFragment()
    {
        while (true)
        {
            final int fragments = subscription.poll(fragmentHandler, 10);
            if (fragments > 0)
            {
                break;
            }

            Tests.yield();
        }
    }

    private void pollForBatch(final int batchSize)
    {
        long fragmentsRead = 0;

        while (true)
        {
            final int fragments = subscription.poll(fragmentHandler, 10);
            fragmentsRead += fragments;

            if (fragmentsRead >= batchSize)
            {
                break;
            }

            if (0 == fragments)
            {
                Tests.yield();
            }
        }
    }

    private static List<Class<?>> fragmentAssemblers()
    {
        return Arrays.asList(
            FragmentAssembler.class,
            ImageFragmentAssembler.class,
            ControlledFragmentAssembler.class,
            ImageControlledFragmentAssembler.class);
    }

    private static final class ExpectedFragment
    {
        private final Image image;
        final int frameLength;
        final byte version;
        final byte flags;
        final short type;
        final int termOffset;
        final int sessionId;
        final int streamId;
        final int termId;
        final long reservedValue;
        final int initialTermId;
        final int positionBitsToShift;
        final long position;
        final byte[] payload;

        private ExpectedFragment(
            final Image image,
            final int frameLength,
            final byte version,
            final byte flags,
            final short type,
            final int termOffset,
            final int sessionId,
            final int streamId,
            final int termId,
            final long reservedValue,
            final int initialTermId,
            final int positionBitsToShift,
            final long position,
            final UnsafeBuffer payload,
            final int payloadOffset,
            final int payloadLength)
        {
            this.image = image;
            this.frameLength = frameLength;
            this.version = version;
            this.flags = flags;
            this.type = type;
            this.termOffset = termOffset;
            this.sessionId = sessionId;
            this.streamId = streamId;
            this.termId = termId;
            this.reservedValue = reservedValue;
            this.initialTermId = initialTermId;
            this.positionBitsToShift = positionBitsToShift;
            this.position = position;
            this.payload = new byte[payloadLength];
            payload.getBytes(payloadOffset, this.payload);
        }
    }
}
