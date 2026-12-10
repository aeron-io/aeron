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
package io.aeron.driver;

import io.aeron.Aeron;
import io.aeron.ChannelUri;
import io.aeron.CommonContext;
import io.aeron.DriverProxy;
import io.aeron.ErrorCode;
import io.aeron.driver.buffer.RawLog;
import io.aeron.driver.buffer.TestLogFactory;
import io.aeron.driver.exceptions.InvalidChannelException;
import io.aeron.driver.media.ReceiveChannelEndpoint;
import io.aeron.driver.media.ReceiveChannelEndpointThreadLocals;
import io.aeron.driver.media.SendChannelEndpoint;
import io.aeron.driver.media.UdpChannel;
import io.aeron.driver.media.WildcardPortManager;
import io.aeron.driver.status.DutyCycleStallTracker;
import io.aeron.driver.status.SystemCounters;
import io.aeron.exceptions.ConfigurationException;
import io.aeron.exceptions.ControlProtocolException;
import io.aeron.logbuffer.HeaderWriter;
import io.aeron.logbuffer.LogBufferDescriptor;
import io.aeron.protocol.DataHeaderFlyweight;
import io.aeron.protocol.SetupFlyweight;
import io.aeron.protocol.StatusMessageFlyweight;
import io.aeron.test.Tests;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.IoUtil;
import org.agrona.concurrent.CachedEpochClock;
import org.agrona.concurrent.CachedNanoClock;
import org.agrona.concurrent.CountedErrorHandler;
import org.agrona.concurrent.ManyToOneConcurrentLinkedQueue;
import org.agrona.concurrent.OneToOneConcurrentArrayQueue;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBuffer;
import org.agrona.concurrent.status.AtomicCounter;
import org.agrona.concurrent.status.CountersManager;
import org.agrona.concurrent.status.CountersReader;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.stubbing.Answer;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;

import static io.aeron.CommonContext.CONTROL_MODE_RESPONSE;
import static io.aeron.CommonContext.InferableBoolean;
import static io.aeron.CommonContext.MDC_CONTROL_MODE_PARAM_NAME;
import static io.aeron.CommonContext.RESPONSE_CORRELATION_ID_PARAM_NAME;
import static io.aeron.ErrorCode.GENERIC_ERROR;
import static io.aeron.ErrorCode.INVALID_CHANNEL;
import static io.aeron.ErrorCode.UNKNOWN_PUBLICATION;
import static io.aeron.ErrorCode.UNKNOWN_SUBSCRIPTION;
import static io.aeron.driver.Configuration.CLIENT_LIVENESS_TIMEOUT_DEFAULT_NS;
import static io.aeron.driver.Configuration.CMD_QUEUE_CAPACITY;
import static io.aeron.driver.Configuration.CONDUCTOR_BUFFER_LENGTH_DEFAULT;
import static io.aeron.driver.Configuration.DEFAULT_TIMER_INTERVAL_NS;
import static io.aeron.driver.Configuration.MTU_LENGTH_DEFAULT;
import static io.aeron.driver.Configuration.PUBLICATION_LINGER_DEFAULT_NS;
import static io.aeron.driver.status.SystemCounterDescriptor.CONDUCTOR_CYCLE_TIME_THRESHOLD_EXCEEDED;
import static io.aeron.driver.status.SystemCounterDescriptor.CONDUCTOR_MAX_CYCLE_TIME;
import static io.aeron.driver.status.SystemCounterDescriptor.NAME_RESOLVER_MAX_TIME;
import static io.aeron.driver.status.SystemCounterDescriptor.NAME_RESOLVER_TIME_THRESHOLD_EXCEEDED;
import static io.aeron.logbuffer.FrameDescriptor.FRAME_ALIGNMENT;
import static io.aeron.logbuffer.FrameDescriptor.frameLengthOrdered;
import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;
import static io.aeron.protocol.DataHeaderFlyweight.createDefaultHeader;
import static io.aeron.status.ChannelEndpointStatus.ACTIVE;
import static io.aeron.status.ChannelEndpointStatus.CLOSING;
import static io.aeron.status.ChannelEndpointStatus.ERRORED;
import static io.aeron.status.ChannelEndpointStatus.INITIALIZING;
import static io.aeron.status.HeartbeatTimestamp.HEARTBEAT_TYPE_ID;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.agrona.BitUtil.align;
import static org.agrona.concurrent.status.CountersReader.METADATA_LENGTH;
import static org.agrona.concurrent.status.CountersReader.RECORD_ALLOCATED;
import static org.agrona.concurrent.status.CountersReader.RECORD_UNUSED;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class DriverConductorTest
{
    private static final String CHANNEL_4000 = "aeron:udp?endpoint=localhost:4000";
    private static final String CHANNEL_4001 = "aeron:udp?endpoint=localhost:4001";
    private static final String CHANNEL_4002 = "aeron:udp?endpoint=localhost:4002";
    private static final String CHANNEL_4003 = "aeron:udp?endpoint=localhost:4003";
    private static final String CHANNEL_4004 = "aeron:udp?endpoint=localhost:4004";
    private static final String CHANNEL_4000_TAG_ID_1 = "aeron:udp?endpoint=localhost:4000|tags=1001";
    private static final String CHANNEL_TAG_ID_1 = "aeron:udp?tags=1001";
    private static final String CHANNEL_SUB_CONTROL_MODE_MANUAL = "aeron:udp?control-mode=manual";
    private static final String CHANNEL_IPC = "aeron:ipc";
    private static final String INVALID_URI = "aeron:udp://";
    private static final String COUNTER_LABEL = "counter label";
    private static final int SESSION_ID = 100;
    private static final int STREAM_ID_1 = 1010;
    private static final int STREAM_ID_2 = 1020;
    private static final int STREAM_ID_3 = 1030;
    private static final int STREAM_ID_4 = 1040;
    private static final int TERM_BUFFER_LENGTH = LogBufferDescriptor.TERM_MIN_LENGTH;
    private static final int BUFFER_LENGTH = 16 * 1024;
    private static final int COUNTER_TYPE_ID = 101;
    private static final int COUNTER_KEY_OFFSET = 0;
    private static final int COUNTER_KEY_LENGTH = 12;
    private static final int COUNTER_LABEL_OFFSET = COUNTER_KEY_OFFSET + COUNTER_KEY_LENGTH;
    private static final int COUNTER_LABEL_LENGTH = COUNTER_LABEL.length();
    private static final long CLIENT_LIVENESS_TIMEOUT_NS = CLIENT_LIVENESS_TIMEOUT_DEFAULT_NS;
    private static final long PUBLICATION_LINGER_TIMEOUT_NS = PUBLICATION_LINGER_DEFAULT_NS;
    private static final int MTU_LENGTH = MTU_LENGTH_DEFAULT;

    private final ByteBuffer conductorBuffer = ByteBuffer.allocateDirect(CONDUCTOR_BUFFER_LENGTH_DEFAULT);
    private final UnsafeBuffer counterKeyAndLabel = new UnsafeBuffer(new byte[BUFFER_LENGTH]);

    private final RingBuffer toDriverCommands = spy(new ManyToOneRingBuffer(new UnsafeBuffer(conductorBuffer)));
    private final ClientProxy mockClientProxy = mock(ClientProxy.class);

    private final CountedErrorHandler mockErrorHandler = mock(CountedErrorHandler.class);
    private final AtomicCounter mockErrorCounter = mock(AtomicCounter.class);

    private final SenderProxy senderProxy = mock(SenderProxy.class);
    private final ReceiverProxy receiverProxy = mock(ReceiverProxy.class);
    private NativeResourceAgentProxy nativeResourceAgentProxy;
    private DriverConductorProxy driverConductorProxy;
    private ReceiveChannelEndpoint receiveChannelEndpoint = null;

    private final CachedNanoClock nanoClock = new CachedNanoClock();
    private final CachedEpochClock epochClock = new CachedEpochClock();

    private SystemCounters spySystemCounters;

    private CountersManager spyCountersManager;
    private MediaDriver.Context ctx;
    private DriverProxy driverProxy;
    private DriverConductor driverConductor;
    private NativeResourceAgent nativeResourceAgent;

    private final Answer<Void> closeChannelEndpointAnswer =
        (invocation) ->
        {
            final Object[] args = invocation.getArguments();
            final ReceiveChannelEndpoint channelEndpoint = (ReceiveChannelEndpoint)args[0];
            channelEndpoint.close();

            return null;
        };

    @BeforeEach
    void before(@TempDir final Path dir)
    {
        counterKeyAndLabel.putInt(COUNTER_KEY_OFFSET, 42);
        counterKeyAndLabel.putStringAscii(COUNTER_LABEL_OFFSET, COUNTER_LABEL);

        spyCountersManager = spy(Tests.newCountersManager(BUFFER_LENGTH));
        spySystemCounters = spy(new SystemCounters(spyCountersManager));

        final DutyCycleStallTracker conductorDutyCycleTracker = new DutyCycleStallTracker(
            spySystemCounters.get(CONDUCTOR_MAX_CYCLE_TIME),
            spySystemCounters.get(CONDUCTOR_CYCLE_TIME_THRESHOLD_EXCEEDED),
            600_000_000);

        final DutyCycleStallTracker nameResolverTimeTracker = new DutyCycleStallTracker(
            spySystemCounters.get(NAME_RESOLVER_MAX_TIME),
            spySystemCounters.get(NAME_RESOLVER_TIME_THRESHOLD_EXCEEDED),
            1_000_000_000);

        final OneToOneConcurrentArrayQueue<Runnable> nativeResourceAgentCommandQueue =
            new OneToOneConcurrentArrayQueue<>(CMD_QUEUE_CAPACITY);
        nativeResourceAgentProxy = spy(new NativeResourceAgentProxy(
            nativeResourceAgentCommandQueue, mockErrorCounter));

        final ManyToOneConcurrentLinkedQueue<Runnable> driverCommandQueue = new ManyToOneConcurrentLinkedQueue<>();
        driverConductorProxy =
            new DriverConductorProxy(driverCommandQueue);

        ctx = new MediaDriver.Context()
            .tempBuffer(new UnsafeBuffer(new byte[METADATA_LENGTH]))
            .timerIntervalNs(DEFAULT_TIMER_INTERVAL_NS)
            .publicationTermBufferLength(TERM_BUFFER_LENGTH)
            .ipcTermBufferLength(TERM_BUFFER_LENGTH)
            .unicastFlowControlSupplier(
                new DefaultUnicastFlowControlSupplier(Configuration.UNICAST_FLOW_CONTROL_STRATEGY_DEFAULT))
            .multicastFlowControlSupplier(
                new DefaultMulticastFlowControlSupplier(Configuration.MULTICAST_FLOW_CONTROL_STRATEGY_DEFAULT))
            .driverCommandQueue(driverCommandQueue)
            .nativeResourceAgentCommandQueue(nativeResourceAgentCommandQueue)
            .errorHandler(mockErrorHandler)
            .countedErrorHandler(mockErrorHandler)
            .logFactory(new TestLogFactory())
            .countersManager(spyCountersManager)
            .epochClock(epochClock)
            .nanoClock(nanoClock)
            .senderCachedNanoClock(nanoClock)
            .receiverCachedNanoClock(nanoClock)
            .cachedEpochClock(new CachedEpochClock())
            .cachedNanoClock(new CachedNanoClock())
            .sendChannelEndpointSupplier(new DefaultSendChannelEndpointSupplier())
            .receiveChannelEndpointSupplier(new DefaultReceiveChannelEndpointSupplier())
            .congestControlSupplier(new DefaultCongestionControlSupplier())
            .toDriverCommands(toDriverCommands)
            .clientProxy(mockClientProxy)
            .systemCounters(spySystemCounters)
            .receiverProxy(receiverProxy)
            .senderProxy(senderProxy)
            .nativeResourceAgentProxy(nativeResourceAgentProxy)
            .driverConductorProxy(driverConductorProxy)
            .receiveChannelEndpointThreadLocals(new ReceiveChannelEndpointThreadLocals())
            .conductorCycleThresholdNs(600_000_000)
            .nameResolver(DefaultNameResolver.INSTANCE)
            .threadingMode(ThreadingMode.INVOKER)
            .conductorDutyCycleTracker(conductorDutyCycleTracker)
            .nameResolverTimeTracker(nameResolverTimeTracker)
            .senderPortManager(new WildcardPortManager(WildcardPortManager.EMPTY_PORT_RANGE, true))
            .receiverPortManager(new WildcardPortManager(WildcardPortManager.EMPTY_PORT_RANGE, false))
            .cncByteBuffer(IoUtil.mapNewFile(dir.resolve("test.cnc").toFile(), 1024))
            .countersMetaDataBuffer((UnsafeBuffer)spyCountersManager.metaDataBuffer())
            .countersValuesBuffer((UnsafeBuffer)spyCountersManager.valuesBuffer());

        nativeResourceAgent = new NativeResourceAgent(ctx);
        nativeResourceAgentProxy.nativeResourceAgent(nativeResourceAgent);

        driverProxy = new DriverProxy(toDriverCommands, toDriverCommands.nextCorrelationId());
        driverConductor = new DriverConductor(ctx.clone());
        driverConductorProxy.driverConductor(driverConductor);

        driverConductor.onStart();
        nativeResourceAgent.onStart();

        doAnswer(closeChannelEndpointAnswer).when(receiverProxy).closeReceiveChannelEndpoint(any());
    }

    @AfterEach
    void after()
    {
        CloseHelper.close(receiveChannelEndpoint);
        nativeResourceAgent.onClose();
        driverConductor.onClose();
    }

    @Test
    void notAcceptingClientCommands()
    {

        doReturn(false, true, false)
            .when(senderProxy)
            .isApplyingBackpressure();

        doReturn(false, true, false)
            .when(receiverProxy)
            .isApplyingBackpressure();

        doReturn(false, true, false)
            .when(nativeResourceAgentProxy)
            .isApplyingBackpressure();

        final InOrder inOrder = inOrder(senderProxy, receiverProxy, nativeResourceAgentProxy);

        assertFalse(driverConductor.notAcceptingClientCommands());
        inOrder.verify(senderProxy).isApplyingBackpressure();
        inOrder.verify(receiverProxy).isApplyingBackpressure();
        inOrder.verify(nativeResourceAgentProxy).isApplyingBackpressure();

        assertTrue(driverConductor.notAcceptingClientCommands());
        inOrder.verify(senderProxy).isApplyingBackpressure();

        assertTrue(driverConductor.notAcceptingClientCommands());
        inOrder.verify(senderProxy).isApplyingBackpressure();
        inOrder.verify(receiverProxy).isApplyingBackpressure();

        assertTrue(driverConductor.notAcceptingClientCommands());
        inOrder.verify(senderProxy).isApplyingBackpressure();
        inOrder.verify(receiverProxy).isApplyingBackpressure();
        inOrder.verify(nativeResourceAgentProxy).isApplyingBackpressure();

        assertFalse(driverConductor.notAcceptingClientCommands());
        inOrder.verify(senderProxy).isApplyingBackpressure();
        inOrder.verify(receiverProxy).isApplyingBackpressure();
        inOrder.verify(nativeResourceAgentProxy).isApplyingBackpressure();
    }

    @Test
    void shouldErrorWhenOriginalPublicationHasNoDistinguishingCharacteristicBeyondTag()
    {
        final String expectedMessage =
            "URI must have explicit control, endpoint, or be manual control-mode when original:";

        driverProxy.addPublication("aeron:udp?tags=1001", STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockErrorHandler).onError(argThat(
            (ex) ->
            {
                assertThat(ex, instanceOf(InvalidChannelException.class));
                assertThat(ex.getMessage(), containsString(expectedMessage));
                return true;
            }));
    }

    private int doWork()
    {
        return driverConductor.doWork() + nativeResourceAgent.doWork();
    }

    private void doWorkUntilComplete()
    {
        while (0 != doWork())
        {
            Tests.yield();
        }
    }

    @Test
    void shouldBeAbleToAddSinglePublication()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        verify(senderProxy).registerSendChannelEndpoint(any());
        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());

        final NetworkPublication publication = captor.getValue();
        assertEquals(STREAM_ID_1, publication.streamId());

        verify(mockClientProxy).onPublicationReady(
            anyLong(), anyLong(), eq(STREAM_ID_1), anyInt(), any(), anyInt(), anyInt(), eq(false));
    }

    @Test
    void shouldBeAbleToAddPublicationForReplay()
    {
        final int mtu = 1024 * 8;
        final int termLength = 128 * 1024;
        final int initialTermId = 7;
        final int termId = 11;
        final int termOffset = 64;
        final String params =
            "|mtu=" + mtu +
                "|term-length=" + termLength +
                "|init-term-id=" + initialTermId +
                "|term-id=" + termId +
                "|term-offset=" + termOffset;

        driverProxy.addExclusivePublication(CHANNEL_4000 + params, STREAM_ID_1);

        doWorkUntilComplete();

        verify(senderProxy).registerSendChannelEndpoint(any());
        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());

        final NetworkPublication publication = captor.getValue();
        assertEquals(STREAM_ID_1, publication.streamId());
        assertEquals(mtu, publication.mtuLength());

        final long expectedPosition = termLength * (termId - initialTermId) + termOffset;
        assertEquals(expectedPosition, publication.producerPosition());
        assertEquals(expectedPosition, publication.consumerPosition());

        verify(mockClientProxy).onPublicationReady(
            anyLong(), anyLong(), eq(STREAM_ID_1), anyInt(), any(), anyInt(), anyInt(), eq(true));
    }

    @Test
    void shouldBeAbleToAddIpcPublicationForReplay()
    {
        final int termLength = 128 * 1024;
        final int initialTermId = 7;
        final int termId = 11;
        final int termOffset = 64;
        final String params =
            "?term-length=" + termLength +
                "|init-term-id=" + initialTermId +
                "|term-id=" + termId +
                "|term-offset=" + termOffset;

        driverProxy.addExclusivePublication(CHANNEL_IPC + params, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<Long> captor = ArgumentCaptor.forClass(Long.class);
        verify(mockClientProxy).onPublicationReady(
            anyLong(), captor.capture(), eq(STREAM_ID_1), anyInt(), any(), anyInt(), anyInt(), eq(true));

        final long registrationId = captor.getValue();
        final IpcPublication publication = driverConductor.getIpcPublication(registrationId);
        assertNotNull(publication);
        assertEquals(STREAM_ID_1, publication.streamId());

        final long expectedPosition = termLength * (termId - initialTermId) + termOffset;
        assertEquals(expectedPosition, publication.producerPosition());
        assertEquals(expectedPosition, publication.consumerPosition());
    }

    @Test
    void shouldBeAbleToAddSingleSubscription()
    {
        final long id = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor.capture());
        receiveChannelEndpoint = captor.getValue();

        verify(receiverProxy).addSubscription(any(), eq(STREAM_ID_1));
        verify(mockClientProxy).onSubscriptionReady(eq(id), anyInt());
    }

    @Test
    void shouldBeAbleToAddAndRemoveSingleSubscription()
    {
        final long id = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);
        driverProxy.removeSubscription(id);

        doWorkUntilComplete();

        verify(receiverProxy).registerReceiveChannelEndpoint(any());
        verify(receiverProxy).closeReceiveChannelEndpoint(any());
    }

    @Test
    void shouldBeAbleToAddMultipleStreams()
    {
        driverProxy.addPublication(CHANNEL_4001, STREAM_ID_1);
        driverProxy.addPublication(CHANNEL_4002, STREAM_ID_2);
        driverProxy.addPublication(CHANNEL_4003, STREAM_ID_3);
        driverProxy.addPublication(CHANNEL_4004, STREAM_ID_4);

        doWorkUntilComplete();

        verify(senderProxy, times(4)).newNetworkPublication(any());
    }

    @Test
    void shouldBeAbleToRemoveSingleStream()
    {
        final long id = driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        driverProxy.removePublication(id, false);

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS + PUBLICATION_LINGER_TIMEOUT_NS * 2) - nanoClock.nanoTime() < 0);

        verify(senderProxy).registerSendChannelEndpoint(any());
        verify(senderProxy).removeNetworkPublication(any());
    }

    @Test
    void shouldBeAbleToRemoveMultipleStreams()
    {
        final long id1 = driverProxy.addPublication(CHANNEL_4001, STREAM_ID_1);
        final long id2 = driverProxy.addPublication(CHANNEL_4002, STREAM_ID_2);
        final long id3 = driverProxy.addPublication(CHANNEL_4003, STREAM_ID_3);
        final long id4 = driverProxy.addPublication(CHANNEL_4004, STREAM_ID_4);

        driverProxy.removePublication(id1, false);
        driverProxy.removePublication(id2, false);
        driverProxy.removePublication(id3, false);
        driverProxy.removePublication(id4, false);

        doWorkUntil(
            () -> (CLIENT_LIVENESS_TIMEOUT_NS * 2 + PUBLICATION_LINGER_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        verify(senderProxy, times(4)).removeNetworkPublication(any());
    }

    @Test
    void shouldKeepSubscriptionMediaEndpointUponRemovalOfAllButOneSubscriber()
    {
        final long id1 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);
        final long id2 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_2);
        driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_3);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor.capture());
        receiveChannelEndpoint = captor.getValue();

        assertNotNull(receiveChannelEndpoint);
        assertEquals(3, receiveChannelEndpoint.distinctSubscriptionCount());

        driverProxy.removeSubscription(id1);
        driverProxy.removeSubscription(id2);

        doWorkUntilComplete();

        assertEquals(1, receiveChannelEndpoint.distinctSubscriptionCount());
    }

    @Test
    void shouldOnlyRemoveSubscriptionMediaEndpointUponRemovalOfAllSubscribers()
    {
        final long id1 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);
        final long id2 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_2);
        final long id3 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_3);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor.capture());
        receiveChannelEndpoint = captor.getValue();

        assertNotNull(receiveChannelEndpoint);
        assertEquals(3, receiveChannelEndpoint.distinctSubscriptionCount());

        driverProxy.removeSubscription(id2);
        driverProxy.removeSubscription(id3);

        doWorkUntilComplete();

        assertEquals(1, receiveChannelEndpoint.distinctSubscriptionCount());

        driverProxy.removeSubscription(id1);

        doWorkUntilComplete();

        verify(receiverProxy).closeReceiveChannelEndpoint(receiveChannelEndpoint);
    }

    @Test
    void shouldErrorOnRemovePublicationOnUnknownRegistrationId()
    {
        final long id = driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        driverProxy.removePublication(id + 1, false);

        doWorkUntilComplete();

        final InOrder inOrder = inOrder(senderProxy, mockClientProxy);

        inOrder.verify(senderProxy).newNetworkPublication(any());
        inOrder.verify(mockClientProxy).onPublicationReady(
            anyLong(), eq(id), eq(STREAM_ID_1), anyInt(), any(), anyInt(), anyInt(), eq(false));
        inOrder.verify(mockClientProxy).onError(anyLong(), eq(UNKNOWN_PUBLICATION), anyString());
        inOrder.verifyNoMoreInteractions();

        verify(mockErrorHandler).onError(any(Throwable.class));
    }

    @Test
    void shouldAddPublicationWithMtu()
    {
        final int mtuLength = 4096;
        final String mtuParam = "|" + CommonContext.MTU_LENGTH_PARAM_NAME + "=" + mtuLength;
        driverProxy.addPublication(CHANNEL_4000 + mtuParam, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> argumentCaptor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy).newNetworkPublication(argumentCaptor.capture());

        assertEquals(mtuLength, argumentCaptor.getValue().mtuLength());
    }

    @Test
    void shouldErrorOnRemoveSubscriptionOnUnknownRegistrationId()
    {
        final long id1 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);
        driverProxy.removeSubscription(id1 + 100);

        doWorkUntilComplete();

        final InOrder inOrder = inOrder(receiverProxy, mockClientProxy);

        inOrder.verify(receiverProxy).addSubscription(any(), anyInt());
        inOrder.verify(mockClientProxy).onSubscriptionReady(eq(id1), anyInt());
        inOrder.verify(mockClientProxy).onError(anyLong(), eq(UNKNOWN_SUBSCRIPTION), anyString());
        inOrder.verifyNoMoreInteractions();

        verify(mockErrorHandler).onError(any(Throwable.class));
    }

    @Test
    void shouldErrorOnAddSubscriptionWithInvalidChannel()
    {
        driverProxy.addSubscription(INVALID_URI, STREAM_ID_1);

        doWorkUntilComplete();

        verify(receiverProxy, never()).newPublicationImage(any(), any());

        verify(mockClientProxy).onError(anyLong(), eq(INVALID_CHANNEL), anyString());
        verify(mockClientProxy, never()).operationSucceeded(anyLong());

        verify(mockErrorHandler).onError(any(Throwable.class));
    }

    @Test
    void shouldTimeoutPublication()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());

        final NetworkPublication publication = captor.getValue();

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS + PUBLICATION_LINGER_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        verify(senderProxy).removeNetworkPublication(eq(publication));
        verify(senderProxy).registerSendChannelEndpoint(any());
    }

    @Test
    void shouldNotTimeoutPublicationOnKeepAlive()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());

        final NetworkPublication publication = captor.getValue();
        final AtomicCounter heartbeatCounter = clientHeartbeatCounter(spyCountersManager);

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS / 2) - nanoClock.nanoTime() <= 0);

        heartbeatCounter.setRelease(epochClock.time());

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS + 1000) - nanoClock.nanoTime() <= 0);

        heartbeatCounter.setRelease(epochClock.time());

        doWorkUntil(() -> nanoClock.nanoTime() >= CLIENT_LIVENESS_TIMEOUT_NS * 2);

        verify(senderProxy, never()).removeNetworkPublication(eq(publication));
    }

    @Test
    void shouldTimeoutPublicationWithNoKeepaliveButNotDrained()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());

        final NetworkPublication publication = captor.getValue();

        final int termId = 101;
        final int index = LogBufferDescriptor.indexByTerm(termId, termId);
        final RawLog rawLog = publication.rawLog();
        LogBufferDescriptor.rawTail(rawLog.metaData(), index, LogBufferDescriptor.packTail(termId, 0));
        final UnsafeBuffer srcBuffer = new UnsafeBuffer(new byte[256]);
        final HeaderWriter headerWriter = HeaderWriter.newInstance(
            createDefaultHeader(SESSION_ID, STREAM_ID_1, termId));

        final StatusMessageFlyweight msg = mock(StatusMessageFlyweight.class);
        when(msg.consumptionTermId()).thenReturn(termId);
        when(msg.consumptionTermOffset()).thenReturn(0);
        when(msg.receiverWindowLength()).thenReturn(10);

        publication.onStatusMessage(msg, new InetSocketAddress("localhost", 4059), driverConductorProxy);
        appendUnfragmentedMessage(
            rawLog, index, 0, termId, headerWriter, srcBuffer, 0, 256);

        assertEquals(NetworkPublication.State.ACTIVE, publication.state());

        doWorkUntil(
            () -> nanoClock.nanoTime() >= CLIENT_LIVENESS_TIMEOUT_NS * 1.25,
            (timeNs) ->
            {
                publication.onStatusMessage(msg, new InetSocketAddress("localhost", 4059), driverConductorProxy);
                publication.updateHasReceivers(timeNs);
            });

        assertThat(publication.state(),
            Matchers.anyOf(is(NetworkPublication.State.DRAINING), is(NetworkPublication.State.LINGER)));

        final long endTime = nanoClock.nanoTime() + ctx.publicationConnectionTimeoutNs() + DEFAULT_TIMER_INTERVAL_NS;
        doWorkUntil(() -> nanoClock.nanoTime() >= endTime, publication::updateHasReceivers);

        assertThat(publication.state(),
            Matchers.anyOf(is(NetworkPublication.State.LINGER), is(NetworkPublication.State.DONE)));

        nanoClock.advance(DEFAULT_TIMER_INTERVAL_NS + PUBLICATION_LINGER_TIMEOUT_NS);
        doWorkUntilComplete();
        assertEquals(NetworkPublication.State.DONE, publication.state());

        verify(senderProxy).removeNetworkPublication(eq(publication));
        verify(senderProxy).registerSendChannelEndpoint(any());
    }

    @Test
    void shouldTimeoutSubscription()
    {
        driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor.capture());
        receiveChannelEndpoint = captor.getValue();

        verify(receiverProxy).addSubscription(eq(receiveChannelEndpoint), eq(STREAM_ID_1));

        doWorkUntil(() -> nanoClock.nanoTime() >= CLIENT_LIVENESS_TIMEOUT_NS * 2);

        verify(receiverProxy, times(1))
            .removeSubscription(eq(receiveChannelEndpoint), eq(STREAM_ID_1));

        verify(receiverProxy).closeReceiveChannelEndpoint(receiveChannelEndpoint);
    }

    @Test
    void shouldNotTimeoutSubscriptionOnKeepAlive()
    {
        driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor.capture());
        receiveChannelEndpoint = captor.getValue();

        verify(receiverProxy).addSubscription(eq(receiveChannelEndpoint), eq(STREAM_ID_1));
        final AtomicCounter heartbeatCounter = clientHeartbeatCounter(spyCountersManager);

        doWorkUntil(() -> nanoClock.nanoTime() >= CLIENT_LIVENESS_TIMEOUT_NS);

        heartbeatCounter.setRelease(epochClock.time());

        doWorkUntil(() -> nanoClock.nanoTime() >= CLIENT_LIVENESS_TIMEOUT_NS + 1000);

        heartbeatCounter.setRelease(epochClock.time());

        doWorkUntil(() -> nanoClock.nanoTime() >= CLIENT_LIVENESS_TIMEOUT_NS * 2);

        verify(receiverProxy, never()).removeSubscription(any(), anyInt());
    }

    @Test
    void shouldCreateImageOnSubscription()
    {
        final InetSocketAddress sourceAddress = new InetSocketAddress("localhost", 4400);
        final int initialTermId = 1;
        final int activeTermId = 2;
        final int termOffset = 160;

        driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor1 = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor1.capture());
        receiveChannelEndpoint = captor1.getValue();

        driverConductor.onCreatePublicationImage(
            SESSION_ID, STREAM_ID_1, initialTermId, activeTermId, termOffset, TERM_BUFFER_LENGTH, MTU_LENGTH, 0,
            (short)0, mock(InetSocketAddress.class), sourceAddress, receiveChannelEndpoint);

        doWorkUntilComplete();
        doWorkUntilComplete();

        final ArgumentCaptor<PublicationImage> captor2 = ArgumentCaptor.forClass(PublicationImage.class);
        verify(receiverProxy).newPublicationImage(eq(receiveChannelEndpoint), captor2.capture());

        final PublicationImage publicationImage = captor2.getValue();
        assertEquals(SESSION_ID, publicationImage.sessionId());
        assertEquals(STREAM_ID_1, publicationImage.streamId());

        verify(mockClientProxy).onAvailableImage(
            anyLong(), eq(STREAM_ID_1), eq(SESSION_ID), anyLong(), anyInt(), anyString(), anyString());
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void shouldStoreSubscriptionSparseAndReliableInImageLogMetadata(final boolean sparse)
    {
        final boolean reliable = !sparse;
        driverProxy.addSubscription(CHANNEL_4000 + "|sparse=" + sparse + "|reliable=" + reliable, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor1 = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor1.capture());
        receiveChannelEndpoint = captor1.getValue();

        driverConductor.onCreatePublicationImage(
            SESSION_ID, STREAM_ID_1, 1, 2, 160, TERM_BUFFER_LENGTH, MTU_LENGTH, 0,
            (short)0, mock(InetSocketAddress.class), new InetSocketAddress("localhost", 4400), receiveChannelEndpoint);

        doWorkUntilComplete();
        doWorkUntilComplete();

        final ArgumentCaptor<PublicationImage> captor2 = ArgumentCaptor.forClass(PublicationImage.class);
        verify(receiverProxy).newPublicationImage(eq(receiveChannelEndpoint), captor2.capture());

        final UnsafeBuffer logMetaData = captor2.getValue().rawLog().metaData();
        assertEquals(sparse, LogBufferDescriptor.sparse(logMetaData));
        assertEquals(reliable, LogBufferDescriptor.reliable(logMetaData));
    }

    @Test
    void shouldNotCreateImageOnUnknownSubscription()
    {
        final InetSocketAddress sourceAddress = new InetSocketAddress("localhost", 4400);

        driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor.capture());
        receiveChannelEndpoint = captor.getValue();

        driverConductor.onCreatePublicationImage(
            SESSION_ID, STREAM_ID_2, 1, 1, 0, TERM_BUFFER_LENGTH, MTU_LENGTH, 0,
            (short)0, mock(InetSocketAddress.class), sourceAddress, receiveChannelEndpoint);

        verify(receiverProxy, never()).newPublicationImage(any(), any());
        verify(mockClientProxy, never()).onAvailableImage(
            anyLong(), anyInt(), anyInt(), anyLong(), anyInt(), anyString(), anyString());
    }

    @Test
    void shouldSignalInactiveImageWhenImageTimesOut()
    {
        final InetSocketAddress sourceAddress = new InetSocketAddress("localhost", 4400);

        final long subId = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor1 = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor1.capture());
        receiveChannelEndpoint = captor1.getValue();

        driverConductor.onCreatePublicationImage(
            SESSION_ID, STREAM_ID_1, 1, 1, 0, TERM_BUFFER_LENGTH, MTU_LENGTH, 0,
            (short)0, mock(InetSocketAddress.class), sourceAddress, receiveChannelEndpoint);

        doWorkUntilComplete();

        final ArgumentCaptor<PublicationImage> captor2 = ArgumentCaptor.forClass(PublicationImage.class);
        verify(receiverProxy).newPublicationImage(eq(receiveChannelEndpoint), captor2.capture());

        final PublicationImage publicationImage = captor2.getValue();

        publicationImage.activate();
        publicationImage.deactivate();

        doWorkUntil(() -> nanoClock.nanoTime() >= ctx.imageLivenessTimeoutNs() + 1000);

        verify(mockClientProxy).onUnavailableImage(
            eq(publicationImage.correlationId()), eq(subId), eq(STREAM_ID_1), anyString());
    }

    @Test
    void shouldAlwaysGiveNetworkPublicationCorrelationIdToClientCallbacks()
    {
        final InetSocketAddress sourceAddress = new InetSocketAddress("localhost", 4400);

        final long subId1 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor1 = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor1.capture());
        receiveChannelEndpoint = captor1.getValue();

        driverConductor.onCreatePublicationImage(
            SESSION_ID, STREAM_ID_1, 1, 1, 0, TERM_BUFFER_LENGTH, MTU_LENGTH, 0,
            (short)0, mock(InetSocketAddress.class), sourceAddress, receiveChannelEndpoint);

        doWorkUntilComplete();

        final ArgumentCaptor<PublicationImage> captor2 = ArgumentCaptor.forClass(PublicationImage.class);
        verify(receiverProxy).newPublicationImage(eq(receiveChannelEndpoint), captor2.capture());

        final PublicationImage publicationImage = captor2.getValue();

        publicationImage.activate();

        final long subId2 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        publicationImage.deactivate();

        doWorkUntil(() -> nanoClock.nanoTime() >= ctx.imageLivenessTimeoutNs() + 1000);

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy, times(2)).onAvailableImage(
            eq(publicationImage.correlationId()),
            eq(STREAM_ID_1),
            eq(SESSION_ID),
            anyLong(),
            anyInt(),
            anyString(),
            anyString());
        inOrder.verify(mockClientProxy, times(1)).onUnavailableImage(
            eq(publicationImage.correlationId()), eq(subId1), eq(STREAM_ID_1), anyString());
        inOrder.verify(mockClientProxy, times(1)).onUnavailableImage(
            eq(publicationImage.correlationId()), eq(subId2), eq(STREAM_ID_1), anyString());
    }

    @Test
    void shouldNotSendAvailableImageWhileImageNotActiveOnAddSubscription()
    {
        final InetSocketAddress sourceAddress = new InetSocketAddress("localhost", 4400);

        final long subOneId = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor1 = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor1.capture());
        receiveChannelEndpoint = captor1.getValue();

        driverConductor.onCreatePublicationImage(
            SESSION_ID, STREAM_ID_1, 1, 1, 0, TERM_BUFFER_LENGTH, MTU_LENGTH, 0,
            (short)0, mock(InetSocketAddress.class), sourceAddress, receiveChannelEndpoint);

        doWorkUntilComplete();

        final ArgumentCaptor<PublicationImage> captor2 = ArgumentCaptor.forClass(PublicationImage.class);
        verify(receiverProxy).newPublicationImage(eq(receiveChannelEndpoint), captor2.capture());

        final PublicationImage publicationImage = captor2.getValue();

        publicationImage.activate();
        publicationImage.deactivate();

        doWorkUntil(() -> nanoClock.nanoTime() >= ctx.imageLivenessTimeoutNs() / 2);

        final AtomicCounter heartbeatCounter = clientHeartbeatCounter(spyCountersManager);
        heartbeatCounter.setRelease(epochClock.time());

        doWorkUntil(() -> nanoClock.nanoTime() >= ctx.imageLivenessTimeoutNs() + 1000);

        final long subTwoId = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy, times(1)).onSubscriptionReady(eq(subOneId), anyInt());
        inOrder.verify(mockClientProxy, times(1)).onAvailableImage(
            eq(publicationImage.correlationId()),
            eq(STREAM_ID_1),
            eq(SESSION_ID),
            anyLong(),
            anyInt(),
            anyString(),
            anyString());
        inOrder.verify(mockClientProxy, times(1)).onUnavailableImage(
            eq(publicationImage.correlationId()), eq(subOneId), eq(STREAM_ID_1), anyString());
        inOrder.verify(mockClientProxy, times(1)).onSubscriptionReady(eq(subTwoId), anyInt());
        inOrder.verifyNoMoreInteractions();
    }

    @Test
    void shouldErrorOnAddPublicationWithInvalidMediaFollowedByParams()
    {
        final long id = driverProxy.addPublication("aeron:ipcx?alias=test", STREAM_ID_1);

        doWorkUntilComplete();

        assertNull(driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE));
        verify(mockClientProxy).onError(eq(id), eq(INVALID_CHANNEL), contains("unknown media: ipcx"));
        verify(mockClientProxy, never()).onPublicationReady(
            anyLong(), anyLong(), anyInt(), anyInt(), any(), anyInt(), anyInt(), anyBoolean());
    }

    @Test
    void shouldBeAbleToAddSingleIpcPublication()
    {
        final long id = driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);

        doWorkUntilComplete();

        assertNotNull(driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE));
        verify(mockClientProxy).onPublicationReady(
            anyLong(), eq(id), eq(STREAM_ID_1), anyInt(), any(), anyInt(), anyInt(), eq(false));
    }

    @Test
    void shouldBeAbleToAddIpcPublicationThenSubscription()
    {
        final long idPub = driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);
        final long idSub = driverProxy.addSubscription(CHANNEL_IPC, STREAM_ID_1);

        doWorkUntilComplete();

        final IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy).onPublicationReady(
            anyLong(), eq(idPub), eq(STREAM_ID_1), anyInt(), any(), anyInt(), anyInt(), eq(false));
        inOrder.verify(mockClientProxy).onSubscriptionReady(eq(idSub), anyInt());
        inOrder.verify(mockClientProxy).onAvailableImage(
            eq(ipcPublication.registrationId()), eq(STREAM_ID_1), eq(ipcPublication.sessionId()),
            anyLong(), anyInt(), eq(ipcPublication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldBeAbleToAddThenRemoveTheAddIpcPublicationWithExistingSubscription()
    {
        final long idSub = driverProxy.addSubscription(CHANNEL_IPC, STREAM_ID_1);
        final long idPubOne = driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);
        doWorkUntilComplete();

        final IpcPublication ipcPublicationOne =
            driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublicationOne);

        final long idPubOneRemove = driverProxy.removePublication(idPubOne, false);
        doWorkUntilComplete();

        final long idPubTwo = driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);
        doWorkUntilComplete();

        final IpcPublication ipcPublicationTwo =
            driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublicationTwo);

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy).onSubscriptionReady(eq(idSub), anyInt());
        inOrder.verify(mockClientProxy).onPublicationReady(
            anyLong(), eq(idPubOne), eq(STREAM_ID_1), anyInt(), any(), anyInt(), anyInt(), eq(false));
        inOrder.verify(mockClientProxy).onAvailableImage(
            eq(ipcPublicationOne.registrationId()), eq(STREAM_ID_1), eq(ipcPublicationOne.sessionId()),
            anyLong(), anyInt(), eq(ipcPublicationOne.rawLog().fileName()), anyString());
        inOrder.verify(mockClientProxy).operationSucceeded(eq(idPubOneRemove));
        inOrder.verify(mockClientProxy).onPublicationReady(
            anyLong(), eq(idPubTwo), eq(STREAM_ID_1), anyInt(), any(), anyInt(), anyInt(), eq(false));
        inOrder.verify(mockClientProxy).onAvailableImage(
            eq(ipcPublicationTwo.registrationId()), eq(STREAM_ID_1), eq(ipcPublicationTwo.sessionId()),
            anyLong(), anyInt(), eq(ipcPublicationTwo.rawLog().fileName()), anyString());
    }

    @Test
    void shouldBeAbleToAddSubscriptionThenIpcPublication()
    {
        final long idSub = driverProxy.addSubscription(CHANNEL_IPC, STREAM_ID_1);
        final long idPub = driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);

        doWorkUntilComplete();

        final IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy).onSubscriptionReady(eq(idSub), anyInt());
        inOrder.verify(mockClientProxy).onPublicationReady(
            anyLong(), eq(idPub), eq(STREAM_ID_1), anyInt(), any(), anyInt(), anyInt(), eq(false));
        inOrder.verify(mockClientProxy).onAvailableImage(
            eq(ipcPublication.registrationId()), eq(STREAM_ID_1), eq(ipcPublication.sessionId()),
            anyLong(), anyInt(), eq(ipcPublication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldBeAbleToAddAndRemoveIpcPublication()
    {
        final long idAdd = driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);
        driverProxy.removePublication(idAdd, false);

        doWorkUntil(() -> nanoClock.nanoTime() >= CLIENT_LIVENESS_TIMEOUT_NS);

        final IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNull(ipcPublication);
    }

    @Test
    void shouldBeAbleToAddAndRemoveSubscriptionToIpcPublication()
    {
        final long idAdd = driverProxy.addSubscription(CHANNEL_IPC, STREAM_ID_1);
        driverProxy.removeSubscription(idAdd);

        doWorkUntil(() -> nanoClock.nanoTime() >= CLIENT_LIVENESS_TIMEOUT_NS);

        final IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNull(ipcPublication);
    }

    @Test
    void shouldBeAbleToAddAndRemoveTwoIpcPublications()
    {
        final long idAdd1 = driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);
        final long idAdd2 = driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);
        driverProxy.removePublication(idAdd1, false);

        doWorkUntilComplete();

        IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        driverProxy.removePublication(idAdd2, false);

        doWorkUntil(() -> CLIENT_LIVENESS_TIMEOUT_NS - nanoClock.nanoTime() <= 0);

        ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNull(ipcPublication);
    }

    @Test
    void shouldBeAbleToAddAndRemoveIpcPublicationAndSubscription()
    {
        final long idAdd1 = driverProxy.addSubscription(CHANNEL_IPC, STREAM_ID_1);
        final long idAdd2 = driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);
        driverProxy.removeSubscription(idAdd1);

        doWorkUntilComplete();

        IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        driverProxy.removePublication(idAdd2, false);

        doWorkUntil(() -> CLIENT_LIVENESS_TIMEOUT_NS - nanoClock.nanoTime() <= 0);

        ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNull(ipcPublication);
    }

    @Test
    void shouldTimeoutIpcPublication()
    {
        driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);

        doWorkUntilComplete();

        IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNull(ipcPublication);
    }

    @Test
    void shouldNotTimeoutIpcPublicationWithKeepalive()
    {
        driverProxy.addPublication(CHANNEL_IPC, STREAM_ID_1);

        doWorkUntilComplete();

        IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        doWorkUntil(() -> CLIENT_LIVENESS_TIMEOUT_NS - nanoClock.nanoTime() <= 0);

        final AtomicCounter heartbeatCounter = clientHeartbeatCounter(spyCountersManager);
        heartbeatCounter.setRelease(epochClock.time());

        doWorkUntil(() -> CLIENT_LIVENESS_TIMEOUT_NS - nanoClock.nanoTime() <= 0);

        ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);
    }

    @Test
    void shouldBeAbleToAddSingleSpy()
    {
        final long id = driverProxy.addSubscription(spyForChannel(CHANNEL_4000), STREAM_ID_1);

        doWorkUntilComplete();

        verify(receiverProxy, never()).registerReceiveChannelEndpoint(any());
        verify(receiverProxy, never()).addSubscription(any(), eq(STREAM_ID_1));
        verify(mockClientProxy).onSubscriptionReady(eq(id), anyInt());
    }

    @Test
    void shouldBeAbleToAddNetworkPublicationThenSingleSpy()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        final long idSpy = driverProxy.addSubscription(spyForChannel(CHANNEL_4000), STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertTrue(publication.hasSpies());

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy).onSubscriptionReady(eq(idSpy), anyInt());
        inOrder.verify(mockClientProxy).onAvailableImage(
            eq(networkPublicationCorrelationId(publication)), eq(STREAM_ID_1), eq(publication.sessionId()),
            anyLong(), anyInt(), eq(publication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldBeAbleToAddSingleSpyThenNetworkPublication()
    {
        final long idSpy = driverProxy.addSubscription(spyForChannel(CHANNEL_4000), STREAM_ID_1);
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertTrue(publication.hasSpies());

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy).onSubscriptionReady(eq(idSpy), anyInt());
        inOrder.verify(mockClientProxy).onAvailableImage(
            eq(networkPublicationCorrelationId(publication)), eq(STREAM_ID_1), eq(publication.sessionId()),
            anyLong(), anyInt(), eq(publication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldBeAbleToAddNetworkPublicationThenSingleSpyThenRemoveSpy()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        final long idSpy = driverProxy.addSubscription(spyForChannel(CHANNEL_4000), STREAM_ID_1);
        driverProxy.removeSubscription(idSpy);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertFalse(publication.hasSpies());
    }

    @Test
    void shouldTimeoutSpy()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        driverProxy.addSubscription(spyForChannel(CHANNEL_4000), STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertTrue(publication.hasSpies());

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        assertFalse(publication.hasSpies());
    }

    @Test
    void shouldNotTimeoutSpyWithKeepalive()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        driverProxy.addSubscription(spyForChannel(CHANNEL_4000), STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertTrue(publication.hasSpies());

        doWorkUntil(() -> CLIENT_LIVENESS_TIMEOUT_NS - nanoClock.nanoTime() <= 0);

        final AtomicCounter heartbeatCounter = clientHeartbeatCounter(spyCountersManager);
        heartbeatCounter.setRelease(epochClock.time());

        doWorkUntil(() -> CLIENT_LIVENESS_TIMEOUT_NS - nanoClock.nanoTime() <= 0);

        assertTrue(publication.hasSpies());
    }

    @Test
    void shouldTimeoutNetworkPublicationWithSpy()
    {
        final long clientId = toDriverCommands.nextCorrelationId();
        final DriverProxy spyDriverProxy = new DriverProxy(toDriverCommands, clientId);

        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        final long subId = spyDriverProxy.addSubscription(spyForChannel(CHANNEL_4000), STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();
        final AtomicCounter heartbeatCounter = clientHeartbeatCounter(spyCountersManager);

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS / 2) - nanoClock.nanoTime() <= 0);

        heartbeatCounter.setRelease(epochClock.time());

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS + 1000) - nanoClock.nanoTime() <= 0);

        heartbeatCounter.setRelease(0);

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        verify(mockClientProxy).onUnavailableImage(
            eq(networkPublicationCorrelationId(publication)), eq(subId), eq(STREAM_ID_1), anyString());
    }

    @Test
    void shouldOnlyCloseSendChannelEndpointOnceWithMultiplePublications()
    {
        final long id1 = driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        final long id2 = driverProxy.addPublication(CHANNEL_4000, STREAM_ID_2);
        driverProxy.removePublication(id1, false);
        driverProxy.removePublication(id2, false);

        doWorkUntil(() -> (PUBLICATION_LINGER_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        verify(senderProxy, times(1)).closeSendChannelEndpoint(any());
    }

    @Test
    void shouldOnlyCloseReceiveChannelEndpointOnceWithMultipleSubscriptions()
    {
        final long id1 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);
        final long id2 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_2);
        driverProxy.removeSubscription(id1);
        driverProxy.removeSubscription(id2);

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        verify(receiverProxy, times(1)).closeReceiveChannelEndpoint(any());
    }

    @Test
    void shouldErrorWhenConflictingUnreliableSubscriptionAdded()
    {
        driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);
        doWorkUntilComplete();

        final long id2 = driverProxy.addSubscription(CHANNEL_4000 + "|reliable=false", STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy).onError(eq(id2), any(ErrorCode.class), anyString());
    }

    @Test
    void shouldErrorWhenConflictingUnreliableSessionSpecificSubscriptionAdded()
    {
        driverProxy.addSubscription(CHANNEL_4000 + "|session-id=1024", STREAM_ID_1);
        doWorkUntilComplete();

        final long id2 = driverProxy.addSubscription(CHANNEL_4000 + "|session-id=1024|reliable=false", STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy).onError(eq(id2), any(ErrorCode.class), anyString());
    }

    @Test
    void shouldNotErrorWhenConflictingUnreliableSessionSpecificSubscriptionAddedToDifferentSessions()
    {
        final long id1 = driverProxy.addSubscription(CHANNEL_4000 + "|session-id=1024|reliable=true", STREAM_ID_1);
        doWorkUntilComplete();

        final long id2 = driverProxy.addSubscription(CHANNEL_4000 + "|session-id=1025|reliable=false", STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy).onSubscriptionReady(eq(id1), anyInt());
        verify(mockClientProxy).onSubscriptionReady(eq(id2), anyInt());
    }

    @Test
    void shouldNotErrorWhenConflictingUnreliableSessionSpecificSubscriptionAddedToDifferentSessionsVsWildcard()
    {
        final long id1 = driverProxy.addSubscription(CHANNEL_4000 + "|session-id=1024|reliable=false", STREAM_ID_1);
        doWorkUntilComplete();

        final long id2 = driverProxy.addSubscription(CHANNEL_4000 + "|reliable=true", STREAM_ID_1);
        doWorkUntilComplete();

        final long id3 = driverProxy.addSubscription(CHANNEL_4000 + "|session-id=1025|reliable=false", STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy).onSubscriptionReady(eq(id1), anyInt());
        verify(mockClientProxy).onSubscriptionReady(eq(id2), anyInt());
        verify(mockClientProxy).onSubscriptionReady(eq(id3), anyInt());
    }

    @Test
    void shouldErrorWhenConflictingDefaultReliableSubscriptionAdded()
    {
        driverProxy.addSubscription(CHANNEL_4000 + "|reliable=false", STREAM_ID_1);
        doWorkUntilComplete();

        final long id2 = driverProxy.addSubscription(CHANNEL_4000, STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy).onError(eq(id2), any(ErrorCode.class), anyString());
    }

    @Test
    void shouldErrorWhenConflictingReliableSubscriptionAdded()
    {
        driverProxy.addSubscription(CHANNEL_4000 + "|reliable=false", STREAM_ID_1);
        doWorkUntilComplete();

        final long id2 = driverProxy.addSubscription(CHANNEL_4000 + "|reliable=true", STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy).onError(eq(id2), any(ErrorCode.class), anyString());
    }

    @Test
    void shouldAddSingleCounter()
    {
        final long registrationId = driverProxy.addCounter(
            COUNTER_TYPE_ID,
            counterKeyAndLabel,
            COUNTER_KEY_OFFSET,
            COUNTER_KEY_LENGTH,
            counterKeyAndLabel,
            COUNTER_LABEL_OFFSET,
            COUNTER_LABEL_LENGTH);

        doWorkUntilComplete();

        verify(mockClientProxy).onCounterReady(eq(registrationId), anyInt());
        verify(spyCountersManager).newCounter(
            eq(COUNTER_TYPE_ID),
            any(),
            anyInt(),
            eq(COUNTER_KEY_LENGTH),
            any(),
            anyInt(),
            eq(COUNTER_LABEL_LENGTH));
    }

    @Test
    void shouldRemoveSingleCounter()
    {
        final long registrationId = driverProxy.addCounter(
            COUNTER_TYPE_ID,
            counterKeyAndLabel,
            COUNTER_KEY_OFFSET,
            COUNTER_KEY_LENGTH,
            counterKeyAndLabel,
            COUNTER_LABEL_OFFSET,
            COUNTER_LABEL_LENGTH);

        doWorkUntilComplete();

        final long removeCorrelationId = driverProxy.removeCounter(registrationId);
        doWorkUntilComplete();

        final ArgumentCaptor<Integer> captor = ArgumentCaptor.forClass(Integer.class);

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy).onCounterReady(eq(registrationId), captor.capture());
        inOrder.verify(mockClientProxy).operationSucceeded(removeCorrelationId);

        verify(spyCountersManager).free(captor.getValue());
    }

    @Test
    void shouldRemoveCounterOnClientTimeout()
    {
        final long registrationId = driverProxy.addCounter(
            COUNTER_TYPE_ID,
            counterKeyAndLabel,
            COUNTER_KEY_OFFSET,
            COUNTER_KEY_LENGTH,
            counterKeyAndLabel,
            COUNTER_LABEL_OFFSET,
            COUNTER_LABEL_LENGTH);

        doWorkUntilComplete();

        final ArgumentCaptor<Integer> captor = ArgumentCaptor.forClass(Integer.class);

        verify(mockClientProxy).onCounterReady(eq(registrationId), captor.capture());

        doWorkUntil(() -> (CLIENT_LIVENESS_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        verify(spyCountersManager).free(captor.getValue());
    }

    @Test
    void shouldNotRemoveCounterOnClientKeepalive()
    {
        final long registrationId = driverProxy.addCounter(
            COUNTER_TYPE_ID,
            counterKeyAndLabel,
            COUNTER_KEY_OFFSET,
            COUNTER_KEY_LENGTH,
            counterKeyAndLabel,
            COUNTER_LABEL_OFFSET,
            COUNTER_LABEL_LENGTH);

        doWorkUntilComplete();

        final ArgumentCaptor<Integer> captor = ArgumentCaptor.forClass(Integer.class);

        verify(mockClientProxy).onCounterReady(eq(registrationId), captor.capture());
        final AtomicCounter heartbeatCounter = clientHeartbeatCounter(spyCountersManager);

        doWorkUntil(() ->
        {
            heartbeatCounter.setRelease(epochClock.time());
            return (CLIENT_LIVENESS_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0;
        });

        verify(spyCountersManager, never()).free(captor.getValue());
    }

    @Test
    void shouldInformClientsOfRemovedCounter()
    {
        final long registrationId = driverProxy.addCounter(
            COUNTER_TYPE_ID,
            counterKeyAndLabel,
            COUNTER_KEY_OFFSET,
            COUNTER_KEY_LENGTH,
            counterKeyAndLabel,
            COUNTER_LABEL_OFFSET,
            COUNTER_LABEL_LENGTH);

        doWorkUntilComplete();

        final long removeCorrelationId = driverProxy.removeCounter(registrationId);
        doWorkUntilComplete();

        final ArgumentCaptor<Integer> captor = ArgumentCaptor.forClass(Integer.class);

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy).onCounterReady(eq(registrationId), captor.capture());
        inOrder.verify(mockClientProxy).operationSucceeded(removeCorrelationId);
        inOrder.verify(mockClientProxy).onUnavailableCounter(eq(registrationId), captor.capture());

        verify(spyCountersManager).free(captor.getValue());
    }

    @Test
    void shouldAddPublicationWithSessionId()
    {
        final int sessionId = 4096;
        final String sessionIdParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionId;
        driverProxy.addPublication(CHANNEL_4000 + sessionIdParam, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> argumentCaptor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy).newNetworkPublication(argumentCaptor.capture());

        assertEquals(sessionId, argumentCaptor.getValue().sessionId());
    }

    @Test
    void shouldAddExclusivePublicationWithSessionId()
    {
        final int sessionId = 4096;
        final String sessionIdParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionId;
        driverProxy.addExclusivePublication(CHANNEL_4000 + sessionIdParam, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> argumentCaptor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy).newNetworkPublication(argumentCaptor.capture());

        assertEquals(sessionId, argumentCaptor.getValue().sessionId());
    }

    @Test
    void shouldAddPublicationWithSameSessionId()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> argumentCaptor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy).newNetworkPublication(argumentCaptor.capture());

        final int sessionId = argumentCaptor.getValue().sessionId();
        final String sessionIdParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionId;
        driverProxy.addPublication(CHANNEL_4000 + sessionIdParam, STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy, times(2)).onPublicationReady(
            anyLong(), anyLong(), eq(STREAM_ID_1), eq(sessionId), anyString(), anyInt(), anyInt(), eq(false));
    }

    @Test
    void shouldAddExclusivePublicationWithSameSessionId()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> argumentCaptor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy).newNetworkPublication(argumentCaptor.capture());

        final int sessionId = argumentCaptor.getValue().sessionId();
        final String sessionIdParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + (sessionId + 1);
        driverProxy.addExclusivePublication(CHANNEL_4000 + sessionIdParam, STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy).onPublicationReady(
            anyLong(), anyLong(), eq(STREAM_ID_1), eq(sessionId), anyString(), anyInt(), anyInt(), eq(false));
        verify(mockClientProxy).onPublicationReady(
            anyLong(), anyLong(), eq(STREAM_ID_1), eq(sessionId + 1), anyString(), anyInt(), anyInt(), eq(true));
    }

    @Test
    void shouldErrorOnAddPublicationWithNonEqualSessionId()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> argumentCaptor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy).newNetworkPublication(argumentCaptor.capture());

        final String sessionIdParam =
            "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + (argumentCaptor.getValue().sessionId() + 1);
        final long correlationId = driverProxy.addPublication(CHANNEL_4000 + sessionIdParam, STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy).onError(eq(correlationId), eq(GENERIC_ERROR), anyString());
        verify(mockErrorHandler).onError(any(Throwable.class));
    }

    @Test
    void shouldErrorOnAddPublicationWithClashingSessionId()
    {
        driverProxy.addPublication(CHANNEL_4000, STREAM_ID_1);
        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> argumentCaptor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy).newNetworkPublication(argumentCaptor.capture());

        final String sessionIdParam =
            "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + argumentCaptor.getValue().sessionId();
        final long correlationId = driverProxy.addExclusivePublication(CHANNEL_4000 + sessionIdParam, STREAM_ID_1);
        doWorkUntilComplete();

        verify(mockClientProxy).onError(eq(correlationId), eq(INVALID_CHANNEL), anyString());
        verify(mockErrorHandler).onError(any(Throwable.class));
    }

    @Test
    void shouldAddIpcPublicationThenSubscriptionWithSessionId()
    {
        final int sessionId = -4097;
        final String sessionIdParam = "?" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionId;
        final String channelIpcAndSessionId = CHANNEL_IPC + sessionIdParam;

        driverProxy.addPublication(channelIpcAndSessionId, STREAM_ID_1);
        driverProxy.addSubscription(channelIpcAndSessionId, STREAM_ID_1);

        doWorkUntilComplete();

        final IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        verify(mockClientProxy).onAvailableImage(
            eq(ipcPublication.registrationId()), eq(STREAM_ID_1), eq(ipcPublication.sessionId()),
            anyLong(), anyInt(), eq(ipcPublication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldAddIpcSubscriptionThenPublicationWithSessionId()
    {
        final int sessionId = -4097;
        final String sessionIdParam = "?" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionId;
        final String channelIpcAndSessionId = CHANNEL_IPC + sessionIdParam;

        driverProxy.addSubscription(channelIpcAndSessionId, STREAM_ID_1);
        driverProxy.addPublication(channelIpcAndSessionId, STREAM_ID_1);

        doWorkUntilComplete();

        final IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        verify(mockClientProxy).onAvailableImage(
            eq(ipcPublication.registrationId()), eq(STREAM_ID_1), eq(ipcPublication.sessionId()),
            anyLong(), anyInt(), eq(ipcPublication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldNotAddIpcPublicationThenSubscriptionWithDifferentSessionId()
    {
        final int sessionIdPub = -4097;
        final int sessionIdSub = -4098;
        final String sessionIdPubParam = "?" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionIdPub;
        final String sessionIdSubParam = "?" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionIdSub;

        driverProxy.addPublication(CHANNEL_IPC + sessionIdPubParam, STREAM_ID_1);
        driverProxy.addSubscription(CHANNEL_IPC + sessionIdSubParam, STREAM_ID_1);

        doWorkUntilComplete();

        final IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        verify(mockClientProxy, never()).onAvailableImage(
            anyLong(), eq(STREAM_ID_1), anyInt(), anyLong(), anyInt(), anyString(), anyString());
    }

    @Test
    void shouldNotAddIpcSubscriptionThenPublicationWithDifferentSessionId()
    {
        final int sessionIdPub = -4097;
        final int sessionIdSub = -4098;
        final String sessionIdPubParam = "?" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionIdPub;
        final String sessionIdSubParam = "?" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionIdSub;

        driverProxy.addSubscription(CHANNEL_IPC + sessionIdSubParam, STREAM_ID_1);
        driverProxy.addPublication(CHANNEL_IPC + sessionIdPubParam, STREAM_ID_1);

        doWorkUntilComplete();

        final IpcPublication ipcPublication = driverConductor.findSharedIpcPublication(STREAM_ID_1, Aeron.NULL_VALUE);
        assertNotNull(ipcPublication);

        verify(mockClientProxy, never()).onAvailableImage(
            anyLong(), eq(STREAM_ID_1), anyInt(), anyLong(), anyInt(), anyString(), anyString());
    }

    @Test
    void shouldAddNetworkPublicationThenSingleSpyWithSameSessionId()
    {
        final int sessionId = -4097;
        final String sessionIdParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionId;
        driverProxy.addPublication(CHANNEL_4000 + sessionIdParam, STREAM_ID_1);
        driverProxy.addSubscription(spyForChannel(CHANNEL_4000 + sessionIdParam), STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertTrue(publication.hasSpies());

        verify(mockClientProxy).onAvailableImage(
            eq(networkPublicationCorrelationId(publication)), eq(STREAM_ID_1), eq(publication.sessionId()),
            anyLong(), anyInt(), eq(publication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldNotAddNetworkPublicationThenSingleSpyWithDifferentSessionId()
    {
        final int sessionIdPub = -4097;
        final int sessionIdSub = -4098;
        final String sessionIdPubParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionIdPub;
        final String sessionIdSubParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionIdSub;
        driverProxy.addPublication(CHANNEL_4000 + sessionIdPubParam, STREAM_ID_1);
        driverProxy.addSubscription(spyForChannel(CHANNEL_4000 + sessionIdSubParam), STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertFalse(publication.hasSpies());

        verify(mockClientProxy, never()).onAvailableImage(
            anyLong(), eq(STREAM_ID_1), anyInt(), anyLong(), anyInt(), anyString(), anyString());
    }

    @Test
    void shouldAddSingleSpyThenNetworkPublicationWithSameSessionId()
    {
        final int sessionId = -4097;
        final String sessionIdParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionId;
        driverProxy.addSubscription(spyForChannel(CHANNEL_4000 + sessionIdParam), STREAM_ID_1);
        doWorkUntilComplete();
        driverProxy.addPublication(CHANNEL_4000 + sessionIdParam, STREAM_ID_1);
        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertTrue(publication.hasSpies());

        verify(mockClientProxy).onAvailableImage(
            eq(networkPublicationCorrelationId(publication)), eq(STREAM_ID_1), eq(publication.sessionId()),
            anyLong(), anyInt(), eq(publication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldNotAddSingleSpyThenNetworkPublicationWithDifferentSessionId()
    {
        final int sessionIdPub = -4097;
        final int sessionIdSub = -4098;
        final String sessionIdPubParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionIdPub;
        final String sessionIdSubParam = "|" + CommonContext.SESSION_ID_PARAM_NAME + "=" + sessionIdSub;
        driverProxy.addSubscription(spyForChannel(CHANNEL_4000 + sessionIdSubParam), STREAM_ID_1);
        driverProxy.addPublication(CHANNEL_4000 + sessionIdPubParam, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertFalse(publication.hasSpies());

        verify(mockClientProxy, never()).onAvailableImage(
            anyLong(), eq(STREAM_ID_1), anyInt(), anyLong(), anyInt(), anyString(), anyString());
    }

    @Test
    void shouldUseExistingChannelEndpointOnAddPublicationWithSameTagIdAndSameStreamId()
    {
        final long id1 = driverProxy.addPublication(CHANNEL_4000_TAG_ID_1, STREAM_ID_1);
        final long id2 = driverProxy.addPublication(CHANNEL_TAG_ID_1, STREAM_ID_1);

        doWorkUntilComplete();
        verify(mockErrorHandler, never()).onError(any());

        verify(senderProxy).registerSendChannelEndpoint(any());
        verify(senderProxy).newNetworkPublication(any());

        driverProxy.removePublication(id1, false);
        driverProxy.removePublication(id2, false);

        doWorkUntil(
            () -> (PUBLICATION_LINGER_TIMEOUT_NS * 2 + CLIENT_LIVENESS_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        verify(senderProxy).closeSendChannelEndpoint(any());
    }

    @Test
    void shouldUseExistingChannelEndpointOnAddPublicationWithSameTagIdDifferentStreamId()
    {
        final long id1 = driverProxy.addPublication(CHANNEL_4000_TAG_ID_1, STREAM_ID_1);
        final long id2 = driverProxy.addPublication(CHANNEL_TAG_ID_1, STREAM_ID_2);

        doWorkUntilComplete();
        verify(mockErrorHandler, never()).onError(any());

        verify(senderProxy).registerSendChannelEndpoint(any());
        verify(senderProxy, times(2)).newNetworkPublication(any());

        driverProxy.removePublication(id1, false);
        driverProxy.removePublication(id2, false);

        doWorkUntil(
            () -> (PUBLICATION_LINGER_TIMEOUT_NS * 2 + CLIENT_LIVENESS_TIMEOUT_NS * 2) - nanoClock.nanoTime() <= 0);

        verify(senderProxy).closeSendChannelEndpoint(any());
    }

    @Test
    void shouldUseExistingChannelEndpointOnAddSubscriptionWithSameTagId()
    {
        final long id1 = driverProxy.addSubscription(CHANNEL_4000_TAG_ID_1, STREAM_ID_1);
        final long id2 = driverProxy.addSubscription(CHANNEL_TAG_ID_1, STREAM_ID_1);

        doWorkUntilComplete();
        verify(mockErrorHandler, never()).onError(any());

        verify(receiverProxy).registerReceiveChannelEndpoint(any());

        driverProxy.removeSubscription(id1);
        driverProxy.removeSubscription(id2);

        doWorkUntilComplete();

        verify(receiverProxy).closeReceiveChannelEndpoint(any());
    }

    @Test
    void shouldUseUniqueChannelEndpointOnAddSubscriptionWithNoDistinguishingCharacteristics()
    {
        final long id1 = driverProxy.addSubscription(CHANNEL_SUB_CONTROL_MODE_MANUAL, STREAM_ID_1);
        final long id2 = driverProxy.addSubscription(CHANNEL_SUB_CONTROL_MODE_MANUAL, STREAM_ID_1);

        doWorkUntilComplete();

        verify(receiverProxy, times(2)).registerReceiveChannelEndpoint(any());

        driverProxy.removeSubscription(id1);
        driverProxy.removeSubscription(id2);

        doWorkUntilComplete();

        verify(receiverProxy, times(2)).closeReceiveChannelEndpoint(any());

        verify(mockErrorHandler, never()).onError(any());
    }

    @Test
    void shouldBeAbleToAddNetworkPublicationThenSingleSpyWithTag()
    {
        driverProxy.addPublication(CHANNEL_4000_TAG_ID_1, STREAM_ID_1);
        final long idSpy = driverProxy.addSubscription(spyForChannel(CHANNEL_TAG_ID_1), STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertTrue(publication.hasSpies());

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy).onSubscriptionReady(eq(idSpy), anyInt());
        inOrder.verify(mockClientProxy).onAvailableImage(
            eq(networkPublicationCorrelationId(publication)), eq(STREAM_ID_1), eq(publication.sessionId()),
            anyLong(), anyInt(), eq(publication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldBeAbleToAddSingleSpyThenNetworkPublicationWithTag()
    {
        final long idSpy = driverProxy.addSubscription(spyForChannel(CHANNEL_TAG_ID_1), STREAM_ID_1);
        driverProxy.addPublication(CHANNEL_4000_TAG_ID_1, STREAM_ID_1);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        assertTrue(publication.hasSpies());

        final InOrder inOrder = inOrder(mockClientProxy);
        inOrder.verify(mockClientProxy).onSubscriptionReady(eq(idSpy), anyInt());
        inOrder.verify(mockClientProxy).onAvailableImage(
            eq(networkPublicationCorrelationId(publication)), eq(STREAM_ID_1), eq(publication.sessionId()),
            anyLong(), anyInt(), eq(publication.rawLog().fileName()), anyString());
    }

    @Test
    void shouldIncrementCounterOnConductorThresholdExceeded()
    {
        final AtomicCounter maxCycleTime = spySystemCounters.get(CONDUCTOR_MAX_CYCLE_TIME);
        final AtomicCounter thresholdExceeded = spySystemCounters.get(CONDUCTOR_CYCLE_TIME_THRESHOLD_EXCEEDED);

        doWorkUntilComplete();
        nanoClock.advance(MILLISECONDS.toNanos(750));
        doWorkUntilComplete();
        nanoClock.advance(MILLISECONDS.toNanos(1000));
        doWorkUntilComplete();
        nanoClock.advance(MILLISECONDS.toNanos(500));
        doWorkUntilComplete();
        nanoClock.advance(MILLISECONDS.toNanos(600));
        doWorkUntilComplete();
        nanoClock.advance(MILLISECONDS.toNanos(601));
        doWorkUntilComplete();

        assertEquals(SECONDS.toNanos(1), maxCycleTime.get());
        assertEquals(3, thresholdExceeded.get());
    }

    @Test
    void shouldThrowExceptionWhenSendDestinationHasControlModeResponseSet()
    {
        driverConductor.onAddSendDestination(13, "aeron:udp?control-mode=response", 19);

        doWorkUntilComplete();

        verify(mockClientProxy).onError(
            eq(19L),
            eq(INVALID_CHANNEL),
            startsWith("ERROR - destinations may not specify " +
                MDC_CONTROL_MODE_PARAM_NAME + "=" + CONTROL_MODE_RESPONSE)
        );
    }

    @Test
    void shouldThrowExceptionWhenSendDestinationHasResponseCorrelationIdSet()
    {
        driverConductor.onAddSendDestination(4, "aeron:udp?response-correlation-id=1234", 8);

        doWorkUntilComplete();

        verify(mockClientProxy).onError(
            eq(8L),
            eq(INVALID_CHANNEL),
            startsWith("ERROR - destinations must not contain the key: " + RESPONSE_CORRELATION_ID_PARAM_NAME)
        );
    }

    @Test
    void shouldThrowExceptionWhenRcvDestinationHasControlModeResponseSet()
    {
        driverConductor.onAddRcvDestination(5, "aeron:udp?control-mode=response", 7);
        doWorkUntilComplete();
        verify(mockClientProxy).onError(
            eq(7L),
            eq(INVALID_CHANNEL),
            startsWith("ERROR - destinations may not specify " +
                MDC_CONTROL_MODE_PARAM_NAME + "=" + CONTROL_MODE_RESPONSE)
        );
    }

    @Test
    void shouldThrowExceptionWhenRcvDestinationHasResponseCorrelationIdSet()
    {
        driverConductor.onAddRcvDestination(42, "aeron:udp?endpoint=localhost:8080|response-correlation-id=1234", 1L);
        doWorkUntilComplete();
        verify(mockClientProxy).onError(
            eq(1L),
            eq(INVALID_CHANNEL),
            startsWith("ERROR - destinations must not contain the key: response-correlation-id")
        );
    }

    @Test
    void onCloseShouldCallForceOnTheCncByteBuffer(@TempDir final Path dir)
    {
        final MappedByteBuffer cncByteBuffer = spy(IoUtil.mapNewFile(dir.resolve("test.cnc").toFile(), 1024));
        final DriverConductor conductor =
            new DriverConductor(ctx.clone().cncByteBuffer(cncByteBuffer));
        conductor.onStart();

        conductor.onClose();

        final InOrder inOrder = inOrder(toDriverCommands, cncByteBuffer);
        inOrder.verify(toDriverCommands).consumerHeartbeatTime(Aeron.NULL_VALUE);
        inOrder.verify(cncByteBuffer).force();
    }

    @ParameterizedTest
    @ValueSource(longs = { ERRORED, INITIALIZING, CLOSING })
    void shouldSkipControlAddressReResolutionIfReceiveChannelEndpointIsNotActive(final long endpointStatus)
    {
        final ReceiveChannelEndpoint endpoint = mock(ReceiveChannelEndpoint.class);
        when(endpoint.status()).thenReturn(endpointStatus);
        final UdpChannel udpChannel = mock(UdpChannel.class);
        final InetSocketAddress address = InetSocketAddress.createUnresolved("some", 5555);

        driverConductor.onReResolveControl("$^#&*^$*$#^", udpChannel, endpoint, address);

        doWork();
        doWork();

        verify(mockErrorHandler, never()).onError(any());
    }

    @ParameterizedTest
    @ValueSource(longs = { ERRORED, INITIALIZING, CLOSING })
    void shouldNotNotifyReceiverOfControlAddressChangesIfReceiveChannelEndpointIsNotActiveWhenComplete(
        final long finalEndpointStatus)
    {
        final ReceiveChannelEndpoint endpoint = mock(ReceiveChannelEndpoint.class);
        when(endpoint.status()).thenReturn(ACTIVE, finalEndpointStatus);
        final UdpChannel udpChannel = mock(UdpChannel.class);
        final InetSocketAddress address = InetSocketAddress.createUnresolved("some", 5555);

        driverConductor.onReResolveControl("127.0.0.1:5050", udpChannel, endpoint, address);

        doWork();
        doWork();

        verify(endpoint, times(2)).status();
        verify(mockErrorHandler, never()).onError(any());
    }

    @ParameterizedTest
    @ValueSource(longs = { ERRORED, INITIALIZING, ACTIVE, CLOSING })
    void shouldLogControlAddressReResolutionErrorAlways(final long finalEndpointStatus)
    {
        final ReceiveChannelEndpoint endpoint = mock(ReceiveChannelEndpoint.class);
        when(endpoint.status()).thenReturn(ACTIVE, finalEndpointStatus);
        final UdpChannel udpChannel = mock(UdpChannel.class);
        final InetSocketAddress address = InetSocketAddress.createUnresolved("some", 5555);
        final String control = "$#^%*#(";

        driverConductor.onReResolveControl(control, udpChannel, endpoint, address);

        doWork();
        doWork();

        verify(endpoint).status();
        verify(mockErrorHandler).onError(argThat(error -> error.getMessage().contains(control)));
    }

    @ParameterizedTest
    @ValueSource(longs = { ERRORED, INITIALIZING, CLOSING })
    void shouldSkipEndpointAddressReResolutionIfSendChannelEndpointIsNotActive(final long endpointStatus)
    {
        final SendChannelEndpoint channelEndpoint = mock(SendChannelEndpoint.class);
        when(channelEndpoint.status()).thenReturn(endpointStatus);
        final InetSocketAddress address = InetSocketAddress.createUnresolved("some", 5555);

        driverConductor.onReResolveEndpoint("$^#&*^$*$#^", channelEndpoint, address);

        doWork();
        doWork();

        verify(mockErrorHandler, never()).onError(any());
    }

    @ParameterizedTest
    @ValueSource(longs = { ERRORED, INITIALIZING, CLOSING })
    void shouldNotNotifyReceiverOfEndpointAddressChangesIfSendChannelEndpointIsNotActiveWhenComplete(
        final long finalEndpointStatus)
    {
        final SendChannelEndpoint channelEndpoint = mock(SendChannelEndpoint.class);
        when(channelEndpoint.status()).thenReturn(ACTIVE, finalEndpointStatus);
        final InetSocketAddress address = InetSocketAddress.createUnresolved("some", 5555);

        driverConductor.onReResolveEndpoint("127.0.0.1:5050", channelEndpoint, address);

        doWork();
        doWork();

        verify(channelEndpoint, times(2)).status();
        verify(mockErrorHandler, never()).onError(any());
    }

    @ParameterizedTest
    @ValueSource(longs = { ERRORED, INITIALIZING, ACTIVE, CLOSING })
    void shouldLogEndpointAddressReResolutionErrorAlways(final long finalEndpointStatus)
    {
        final SendChannelEndpoint channelEndpoint = mock(SendChannelEndpoint.class);
        when(channelEndpoint.status()).thenReturn(ACTIVE, finalEndpointStatus);
        final InetSocketAddress address = InetSocketAddress.createUnresolved("some", 5555);
        final String endpoint = "$#^%*#(";

        driverConductor.onReResolveEndpoint(endpoint, channelEndpoint, address);

        doWork();
        doWork();

        verify(channelEndpoint).status();
        verify(mockErrorHandler).onError(argThat(error -> error.getMessage().contains(endpoint)));
    }

    @Test
    void shouldInferFeedbackGeneratorBasedOnMulticastAddress()
    {
        final MediaDriver.Context context = new MediaDriver.Context()
            .multicastFeedbackDelayGenerator(new OptimalMulticastDelayGenerator(10, 10))
            .unicastFeedbackDelayGenerator(new StaticDelayGenerator(10));
        final UdpChannel udpChannel = UdpChannel.parse("aeron:udp?endpoint=224.20.30.39:24326");

        assertTrue(DriverConductor.isMulticastSemantics(udpChannel, InferableBoolean.INFER, (short)0));
        assertSame(context.multicastFeedbackDelayGenerator(), DriverConductor.resolveDelayGenerator(
            context, udpChannel, true, true));
    }

    @Test
    void shouldInferFeedbackGeneratorBasedOnUnicastAddress()
    {
        final MediaDriver.Context context = new MediaDriver.Context()
            .multicastFeedbackDelayGenerator(new OptimalMulticastDelayGenerator(10, 10))
            .unicastFeedbackDelayGenerator(new StaticDelayGenerator(10));
        final UdpChannel udpChannel = UdpChannel.parse("aeron:udp?endpoint=192.168.0.1:24326");

        assertFalse(DriverConductor.isMulticastSemantics(udpChannel, InferableBoolean.INFER, (short)0));
        assertSame(context.unicastFeedbackDelayGenerator(), DriverConductor.resolveDelayGenerator(
            context, udpChannel, false, true));
    }

    @Test
    void shouldFixMulticastFeedbackGeneratorBasedOnReceiverGroupConsideration()
    {
        final MediaDriver.Context context = new MediaDriver.Context()
            .multicastFeedbackDelayGenerator(new OptimalMulticastDelayGenerator(10, 10))
            .unicastFeedbackDelayGenerator(new StaticDelayGenerator(10));
        final UdpChannel udpChannel = UdpChannel.parse("aeron:udp?endpoint=192.168.0.1:24326");

        assertTrue(DriverConductor.isMulticastSemantics(udpChannel, InferableBoolean.FORCE_TRUE, (short)0));
        assertSame(context.multicastFeedbackDelayGenerator(), DriverConductor.resolveDelayGenerator(
            context, udpChannel, true, true));
    }

    @Test
    void shouldFixUnicastFeedbackGeneratorBasedOnReceiverGroupConsideration()
    {
        final MediaDriver.Context context = new MediaDriver.Context()
            .multicastFeedbackDelayGenerator(new OptimalMulticastDelayGenerator(10, 10))
            .unicastFeedbackDelayGenerator(new StaticDelayGenerator(10));
        final UdpChannel udpChannel = UdpChannel.parse("aeron:udp?endpoint=192.168.0.1:24326");

        assertFalse(DriverConductor.isMulticastSemantics(udpChannel, InferableBoolean.FORCE_FALSE, (short)0));
        assertSame(context.unicastFeedbackDelayGenerator(), DriverConductor.resolveDelayGenerator(
            context, udpChannel, false, true));
    }

    @Test
    void shouldInferFeedbackGeneratorBasedOnReceiverGroupFlag()
    {
        final MediaDriver.Context context = new MediaDriver.Context()
            .multicastFeedbackDelayGenerator(new OptimalMulticastDelayGenerator(10, 10))
            .unicastFeedbackDelayGenerator(new StaticDelayGenerator(10));
        final UdpChannel udpChannel = UdpChannel.parse("aeron:udp?endpoint=192.168.0.1:24326");

        assertTrue(DriverConductor.isMulticastSemantics(udpChannel, InferableBoolean.INFER, SetupFlyweight.GROUP_FLAG));
        assertSame(context.multicastFeedbackDelayGenerator(), DriverConductor.resolveDelayGenerator(
            context, udpChannel, true, true));
    }

    @Test
    void shouldCreateFeedbackGeneratorFromManualNakDelayConfiguration()
    {
        final MediaDriver.Context context = new MediaDriver.Context()
            .multicastFeedbackDelayGenerator(new OptimalMulticastDelayGenerator(10, 10))
            .unicastFeedbackDelayGenerator(new StaticDelayGenerator(10))
            .nakUnicastRetryDelayRatio(55);
        final UdpChannel udpChannel = UdpChannel.parse("aeron:udp?endpoint=192.168.0.1:24326|nak-delay=14ms");

        final FeedbackDelayGenerator feedbackDelayGenerator = DriverConductor.resolveDelayGenerator(
            context, udpChannel, false, true);
        assertNotNull(feedbackDelayGenerator);
        assertInstanceOf(StaticDelayGenerator.class, feedbackDelayGenerator);
        assertEquals(MILLISECONDS.toNanos(14), feedbackDelayGenerator.generateDelayNs());
        assertEquals(MILLISECONDS.toNanos(14 * 55), feedbackDelayGenerator.retryDelayNs());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "aeron:udp?endpoint=192.168.0.1:24326",
        "aeron:udp?endpoint=224.20.30.39:5555",
        "aeron:udp?endpoint=192.168.0.1:10000|nak-delay=14ms"
    })
    void shouldUseZeroDelayFeedbackGeneratorIfSubscriptionIsUnreliable(final String uri)
    {
        final MediaDriver.Context context = new MediaDriver.Context()
            .multicastFeedbackDelayGenerator(new OptimalMulticastDelayGenerator(123, 10))
            .unicastFeedbackDelayGenerator(new StaticDelayGenerator(321, 456));
        final UdpChannel udpChannel = UdpChannel.parse(uri);
        final boolean isMulticastSemantics =
            DriverConductor.isMulticastSemantics(udpChannel, InferableBoolean.INFER, (short)0);

        final FeedbackDelayGenerator feedbackDelayGenerator = DriverConductor.resolveDelayGenerator(
            context, udpChannel, isMulticastSemantics, false);

        assertSame(StaticDelayGenerator.ZERO_DELAY_GENERATOR, feedbackDelayGenerator);
        assertEquals(0, feedbackDelayGenerator.generateDelayNs());
        assertEquals(0, feedbackDelayGenerator.retryDelayNs());
    }

    @Test
    void onAddSendDestinationShouldReturnResourceTemporaryUnavailableIfSendEndpointIsClosing0()
    {
        final long correlationId = 3, clientId = 1;
        final int streamId = 444;
        final String channel = "aeron:udp?control=localhost:5555|control-mode=manual";
        driverConductor.onAddNetworkPublication(channel, streamId, correlationId, clientId, false);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();
        publication.channelEndpoint().indicateClosing();

        final long destinationCorrelationId = 81;
        driverConductor.onAddSendDestination(
            publication.registrationId(), "aeron:udp?endpoint=localhost:8888", destinationCorrelationId);

        doWorkUntilComplete();

        verify(mockErrorHandler, never()).onError(any(Throwable.class));
        verify(mockClientProxy).onError(
            destinationCorrelationId,
            ErrorCode.RESOURCE_TEMPORARILY_UNAVAILABLE,
            "WARN - SendChannelEndpoint found in CLOSING state, please retry");
    }

    @Test
    void onAddSendDestinationShouldReturnResourceTemporaryUnavailableIfSendEndpointIsClosing1()
    {
        final long correlationId = 3, clientId = 1;
        final int streamId = 444;
        final String channel = "aeron:udp?control=localhost:5555|control-mode=manual";
        driverConductor.onAddNetworkPublication(channel, streamId, correlationId, clientId, false);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        final long destinationCorrelationId = 99;
        driverConductor.onAddSendDestination(
            publication.registrationId(), "aeron:udp?endpoint=localhost:8888", destinationCorrelationId);

        doWork();

        publication.channelEndpoint().indicateClosing(); // after resolution completed
        doWorkUntilComplete();

        verify(mockErrorHandler, never()).onError(any(Throwable.class));
        verify(mockClientProxy).onError(
            destinationCorrelationId,
            ErrorCode.RESOURCE_TEMPORARILY_UNAVAILABLE,
            "WARN - SendChannelEndpoint found in CLOSING state, please retry");
    }

    @Test
    void onRemoveSendDestinationShouldReturnResourceTemporaryUnavailableIfSendEndpointIsClosing0()
    {
        final long correlationId = 3, clientId = 1;
        final int streamId = 444;
        final String channel = "aeron:udp?control=localhost:5555|control-mode=manual";
        driverConductor.onAddNetworkPublication(channel, streamId, correlationId, clientId, false);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();
        publication.channelEndpoint().indicateClosing();

        final long destinationCorrelationId = 117;
        driverConductor.onRemoveSendDestination(
            publication.registrationId(), "aeron:udp?endpoint=localhost:8888", destinationCorrelationId);

        doWorkUntilComplete();

        verify(mockErrorHandler, never()).onError(any(Throwable.class));
        verify(mockClientProxy).onError(
            destinationCorrelationId,
            ErrorCode.RESOURCE_TEMPORARILY_UNAVAILABLE,
            "WARN - SendChannelEndpoint found in CLOSING state, please retry");
    }

    @Test
    void onRemoveSendDestinationShouldReturnResourceTemporaryUnavailableIfSendEndpointIsClosing1()
    {
        final long correlationId = 3, clientId = 1;
        final int streamId = 444;
        final String channel = "aeron:udp?control=localhost:5555|control-mode=manual";
        driverConductor.onAddNetworkPublication(channel, streamId, correlationId, clientId, false);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        final long destinationCorrelationId = 117;
        driverConductor.onRemoveSendDestination(
            publication.registrationId(), "aeron:udp?endpoint=localhost:8888", destinationCorrelationId);

        doWork();

        publication.channelEndpoint().indicateClosing(); // after resolution completed
        doWorkUntilComplete();

        verify(mockErrorHandler, never()).onError(any(Throwable.class));
        verify(mockClientProxy).onError(
            destinationCorrelationId,
            ErrorCode.RESOURCE_TEMPORARILY_UNAVAILABLE,
            "WARN - SendChannelEndpoint found in CLOSING state, please retry");
    }

    @Test
    void onRemoveSendDestinationShouldReturnResourceTemporaryUnavailableIfSendEndpointIsClosing2()
    {
        final long correlationId = 3, clientId = 1;
        final int streamId = 444;
        final String channel = "aeron:udp?control=localhost:5555|control-mode=manual";
        driverConductor.onAddNetworkPublication(channel, streamId, correlationId, clientId, false);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();
        publication.channelEndpoint().indicateClosing();

        final long destinationCorrelationId = 199999999, destinationRegistrationId = 555;
        final ControlProtocolException exception = assertThrowsExactly(
            ControlProtocolException.class,
            () -> driverConductor.onRemoveSendDestination(
                publication.registrationId(), destinationRegistrationId, destinationCorrelationId));
        assertEquals(ErrorCode.RESOURCE_TEMPORARILY_UNAVAILABLE, exception.errorCode());
    }

    @Test
    void onAddNetworkPublicationShouldReturnResourceTemporaryUnavailableIfSendEndpointIsClosing0()
    {
        final long correlationId = 3, clientId = 1;
        final int streamId = 444;
        final String channel = "aeron:udp?endpoint=localhost:7777";
        driverConductor.onAddNetworkPublication(channel, streamId, correlationId, clientId, false);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();
        publication.channelEndpoint().indicateClosing();

        final long secondCorrelationId = 33333;
        driverConductor.onAddNetworkPublication(channel, streamId, secondCorrelationId, clientId, false);

        doWorkUntilComplete();

        verify(mockErrorHandler, never()).onError(any(Throwable.class));
        verify(mockClientProxy).onError(
            secondCorrelationId,
            ErrorCode.RESOURCE_TEMPORARILY_UNAVAILABLE,
            "WARN - SendChannelEndpoint found in CLOSING state, please retry");
    }

    @Test
    void onAddNetworkPublicationShouldReturnResourceTemporaryUnavailableIfSendEndpointIsClosing1()
    {
        final long correlationId = -13, clientId = 10;
        final int streamId = 1000;
        final String channel = "aeron:udp?endpoint=localhost:5555";
        driverConductor.onAddNetworkPublication(channel, streamId, correlationId, clientId, true);

        doWorkUntilComplete();

        final ArgumentCaptor<NetworkPublication> captor = ArgumentCaptor.forClass(NetworkPublication.class);
        verify(senderProxy, times(1)).newNetworkPublication(captor.capture());
        final NetworkPublication publication = captor.getValue();

        final long secondCorrelationId = 51;
        driverConductor.onAddNetworkPublication(channel, streamId, secondCorrelationId, clientId, true);

        // needs to cycles to get past log buffer creation in order to verify second state check
        doWork();
        doWork();

        publication.channelEndpoint().indicateClosing();
        doWorkUntilComplete();

        verify(mockErrorHandler, never()).onError(any(Throwable.class));
        verify(mockClientProxy).onError(
            secondCorrelationId,
            ErrorCode.RESOURCE_TEMPORARILY_UNAVAILABLE,
            "WARN - SendChannelEndpoint found in CLOSING state, please retry");
    }

    @Test
    void createPublicationImageShouldRemoveInProgressStreamInterestMarkerIfThereAreNoSubscribers()
    {
        final int sessionId = 17;
        final int streamId = 100;
        final int initialTermId = 0;
        final int activeTermId = 4;
        final int termOffset = 128;
        final int termBufferLength = 1024 * 1024;
        final int mtuLength = 8 * 1024;
        final int transportIndex = 6;
        final short flags = 0;
        final InetSocketAddress controlAddress = mock(InetSocketAddress.class);
        final InetSocketAddress sourceAddress = mock(InetSocketAddress.class);
        final ReceiveChannelEndpoint endpoint = mock(ReceiveChannelEndpoint.class);
        when(endpoint.status()).thenReturn(ACTIVE);
        final UdpChannel udpChannel = mock(UdpChannel.class);
        when(udpChannel.channelUri()).thenReturn(ChannelUri.parse("aeron:udp?endpoint=localhost:5555"));
        when(endpoint.subscriptionUdpChannel()).thenReturn(udpChannel);

        driverConductor.onCreatePublicationImage(
            sessionId,
            streamId,
            initialTermId,
            activeTermId,
            termOffset,
            termBufferLength,
            mtuLength,
            transportIndex,
            flags,
            controlAddress,
            sourceAddress,
            endpoint);
        doWorkUntilComplete();

        verify(receiverProxy).removeInitInProgress(endpoint, sessionId, streamId);
        verify(nativeResourceAgentProxy).nativeResourceAgent(nativeResourceAgent);
        verifyNoMoreInteractions(receiverProxy, nativeResourceAgentProxy);
    }

    @Test
    void createPublicationImageShouldRemoveInProgressStreamInterestMarkerIfEndpointIsNotActive()
    {
        final int sessionId = 17;
        final int streamId = 100;
        final int initialTermId = 0;
        final int activeTermId = 4;
        final int termOffset = 128;
        final int termBufferLength = 1024 * 1024;
        final int mtuLength = 8 * 1024;
        final int transportIndex = 6;
        final short flags = 0;
        final InetSocketAddress controlAddress = mock(InetSocketAddress.class);
        final InetSocketAddress sourceAddress = mock(InetSocketAddress.class);
        final ReceiveChannelEndpoint endpoint = mock(ReceiveChannelEndpoint.class);
        when(endpoint.status()).thenReturn(CLOSING);
        final UdpChannel udpChannel = mock(UdpChannel.class);
        final String channel = "aeron:udp?endpoint=localhost:5555";
        when(udpChannel.channelUri()).thenReturn(ChannelUri.parse(channel));
        when(endpoint.subscriptionUdpChannel()).thenReturn(udpChannel);

        driverProxy.addSubscription(channel, streamId);
        doWorkUntilComplete();

        driverConductor.onCreatePublicationImage(
            sessionId,
            streamId,
            initialTermId,
            activeTermId,
            termOffset,
            termBufferLength,
            mtuLength,
            transportIndex,
            flags,
            controlAddress,
            sourceAddress,
            endpoint);
        doWorkUntilComplete();

        verify(receiverProxy).removeInitInProgress(endpoint, sessionId, streamId);
        verify(receiverProxy).isApplyingBackpressure();
        verify(receiverProxy).receiver();
        verify(receiverProxy).registerReceiveChannelEndpoint(any(ReceiveChannelEndpoint.class));
        verify(receiverProxy).addSubscription(any(ReceiveChannelEndpoint.class), eq(streamId));
        verify(endpoint).subscriptionUdpChannel();
        verify(endpoint).status();
        verify(nativeResourceAgentProxy).nativeResourceAgent(nativeResourceAgent);
        verify(nativeResourceAgentProxy).isApplyingBackpressure();
        verify(nativeResourceAgentProxy).parseChannel(anyString(), anyBoolean());
        verify(nativeResourceAgentProxy).offer(any());
        verifyNoMoreInteractions(receiverProxy, endpoint, nativeResourceAgentProxy);
    }

    @Test
    void createPublicationImageShouldRemoveInProgressStreamInterestMarkerOnError()
    {
        final int sessionId = 17;
        final int streamId = 100;
        final int initialTermId = 0;
        final int activeTermId = 4;
        final int termOffset = 128;
        final int termBufferLength = 1024 * 1024;
        final int mtuLength = DataHeaderFlyweight.HEADER_LENGTH - 1;
        final int transportIndex = 6;
        final short flags = 0;
        final InetSocketAddress controlAddress = mock(InetSocketAddress.class);
        final InetSocketAddress sourceAddress = mock(InetSocketAddress.class);
        final ReceiveChannelEndpoint endpoint = mock(ReceiveChannelEndpoint.class);
        when(endpoint.status()).thenReturn(ACTIVE);
        final UdpChannel udpChannel = mock(UdpChannel.class);
        when(udpChannel.channelUri()).thenReturn(ChannelUri.parse("aeron:udp?endpoint=localhost:5555"));
        when(endpoint.subscriptionUdpChannel()).thenReturn(udpChannel);

        driverConductor.onCreatePublicationImage(
            sessionId,
            streamId,
            initialTermId,
            activeTermId,
            termOffset,
            termBufferLength,
            mtuLength,
            transportIndex,
            flags,
            controlAddress,
            sourceAddress,
            endpoint);
        doWorkUntilComplete();

        verify(receiverProxy).removeInitInProgress(endpoint, sessionId, streamId);
        final ArgumentCaptor<Throwable> captor = ArgumentCaptor.forClass(Throwable.class);
        verify(mockErrorHandler).onError(captor.capture());
        final Throwable error = captor.getValue();
        assertInstanceOf(ConfigurationException.class, error);
        assertEquals(
            "ERROR - mtuLength=" + mtuLength + " <= HEADER_LENGTH=" + DataHeaderFlyweight.HEADER_LENGTH,
            error.getMessage());
        verify(nativeResourceAgentProxy).nativeResourceAgent(nativeResourceAgent);
        verifyNoMoreInteractions(receiverProxy, mockErrorCounter, nativeResourceAgentProxy);
    }

    @Test
    void createPublicationImageShouldRemoveInProgressStreamInterestMarkerIfEndpointBecomesNonActive()
    {
        final int sessionId = 42;
        final int streamId = -666;
        final int initialTermId = 10;
        final int activeTermId = 14;
        final int termOffset = 128;
        final int termBufferLength = 1024 * 1024;
        final int mtuLength = 8 * 1024;
        final int transportIndex = 6;
        final short flags = 0;
        final InetSocketAddress controlAddress = mock(InetSocketAddress.class);
        final InetSocketAddress sourceAddress = mock(InetSocketAddress.class);
        final String channel = "aeron:udp?endpoint=localhost:4444";

        driverProxy.addSubscription(channel, streamId);
        doWorkUntilComplete();

        final ArgumentCaptor<ReceiveChannelEndpoint> captor = ArgumentCaptor.forClass(ReceiveChannelEndpoint.class);
        verify(receiverProxy).registerReceiveChannelEndpoint(captor.capture());
        receiveChannelEndpoint = captor.getValue();

        driverConductor.onCreatePublicationImage(
            sessionId,
            streamId,
            initialTermId,
            activeTermId,
            termOffset,
            termBufferLength,
            mtuLength,
            transportIndex,
            flags,
            controlAddress,
            sourceAddress,
            receiveChannelEndpoint);
        doWork();

        receiveChannelEndpoint.indicateClosing();
        doWorkUntilComplete();

        verify(receiverProxy).removeInitInProgress(receiveChannelEndpoint, sessionId, streamId);
        verify(receiverProxy).isApplyingBackpressure();
        verify(receiverProxy).receiver();
        verify(receiverProxy).addSubscription(eq(receiveChannelEndpoint), eq(streamId));
        verify(nativeResourceAgentProxy).nativeResourceAgent(nativeResourceAgent);
        verify(nativeResourceAgentProxy).isApplyingBackpressure();
        verify(nativeResourceAgentProxy).parseChannel(anyString(), anyBoolean());
        verify(nativeResourceAgentProxy).newImageLog(
            anyLong(),
            anyInt(),
            anyBoolean());
        verify(nativeResourceAgentProxy).freeLogBuffer(any());
        verify(nativeResourceAgentProxy, times(3)).offer(any());
        verifyNoMoreInteractions(receiverProxy, nativeResourceAgentProxy);
    }

    private void doWorkUntil(final BooleanSupplier condition, final LongConsumer timeConsumer)
    {
        while (!condition.getAsBoolean())
        {
            final long millisecondsToAdvance = 16;

            nanoClock.advance(TimeUnit.MILLISECONDS.toNanos(millisecondsToAdvance));
            epochClock.advance(millisecondsToAdvance);
            timeConsumer.accept(nanoClock.nanoTime());
            doWork();
        }
    }

    private void doWorkUntil(final BooleanSupplier condition)
    {
        doWorkUntil(condition, (j) -> {});
    }

    private static String spyForChannel(final String channel)
    {
        return CommonContext.SPY_PREFIX + channel;
    }

    private static long networkPublicationCorrelationId(final NetworkPublication publication)
    {
        return LogBufferDescriptor.correlationId(publication.rawLog().metaData());
    }

    private static AtomicCounter clientHeartbeatCounter(final CountersReader countersReader)
    {
        for (int counterId = 0, maxId = countersReader.maxCounterId(); counterId <= maxId; counterId++)
        {
            final int counterState = countersReader.getCounterState(counterId);
            if (counterState == RECORD_ALLOCATED && countersReader.getCounterTypeId(counterId) == HEARTBEAT_TYPE_ID)
            {
                return new AtomicCounter(countersReader.valuesBuffer(), counterId);
            }
            else if (RECORD_UNUSED == counterState)
            {
                break;
            }
        }

        throw new IllegalStateException("could not find client heartbeat counter");
    }

    private void appendUnfragmentedMessage(
        final RawLog rawLog,
        final int partitionIndex,
        final int termId,
        final int termOffset,
        final HeaderWriter header,
        final DirectBuffer srcBuffer,
        final int srcOffset,
        final int length)
    {
        final UnsafeBuffer termBuffer = rawLog.termBuffers()[partitionIndex];
        final int frameLength = length + HEADER_LENGTH;
        final int alignedLength = align(frameLength, FRAME_ALIGNMENT);
        final int resultingOffset = termOffset + alignedLength;
        final long rawTail = LogBufferDescriptor.packTail(termId, resultingOffset);

        LogBufferDescriptor.rawTail(rawLog.metaData(), partitionIndex, rawTail);

        header.write(termBuffer, termOffset, frameLength, termId);
        termBuffer.putBytes(termOffset + HEADER_LENGTH, srcBuffer, srcOffset, length);

        frameLengthOrdered(termBuffer, termOffset, frameLength);
    }
}
