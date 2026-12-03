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

import io.aeron.logbuffer.BufferClaim;
import io.aeron.logbuffer.FrameDescriptor;
import io.aeron.protocol.DataHeaderFlyweight;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.ReadablePosition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import static io.aeron.Publication.ADMIN_ACTION;
import static io.aeron.Publication.MAX_POSITION_EXCEEDED;
import static io.aeron.logbuffer.FrameDescriptor.FRAME_ALIGNMENT;
import static io.aeron.logbuffer.LogBufferDescriptor.LOG_META_DATA_LENGTH;
import static io.aeron.logbuffer.LogBufferDescriptor.TERM_MIN_LENGTH;
import static io.aeron.logbuffer.LogBufferDescriptor.activeTermCount;
import static io.aeron.logbuffer.LogBufferDescriptor.computeFragmentedFrameLength;
import static io.aeron.logbuffer.LogBufferDescriptor.computeTermBeginPosition;
import static io.aeron.logbuffer.LogBufferDescriptor.indexByTerm;
import static io.aeron.logbuffer.LogBufferDescriptor.indexByTermCount;
import static io.aeron.logbuffer.LogBufferDescriptor.initialTermId;
import static io.aeron.logbuffer.LogBufferDescriptor.isConnected;
import static io.aeron.logbuffer.LogBufferDescriptor.mtuLength;
import static io.aeron.logbuffer.LogBufferDescriptor.nextPartitionIndex;
import static io.aeron.logbuffer.LogBufferDescriptor.packTail;
import static io.aeron.logbuffer.LogBufferDescriptor.positionBitsToShift;
import static io.aeron.logbuffer.LogBufferDescriptor.rawTail;
import static io.aeron.logbuffer.LogBufferDescriptor.storeDefaultFrameHeader;
import static io.aeron.protocol.DataHeaderFlyweight.BEGIN_FLAG;
import static io.aeron.protocol.DataHeaderFlyweight.DEFAULT_RESERVE_VALUE;
import static io.aeron.protocol.DataHeaderFlyweight.END_FLAG;
import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;
import static io.aeron.protocol.DataHeaderFlyweight.createDefaultHeader;
import static io.aeron.protocol.HeaderFlyweight.CURRENT_VERSION;
import static io.aeron.protocol.HeaderFlyweight.HDR_TYPE_DATA;
import static io.aeron.protocol.HeaderFlyweight.HDR_TYPE_PAD;
import static org.agrona.BitUtil.SIZE_OF_INT;
import static org.agrona.BitUtil.align;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.greaterThan;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ExclusivePublicationUnitTest
{
    private static final int MTU_LENGTH = 1408;
    private static final long REGISTRATION_ID = 8;
    private static final int CHANNEL_STATUS_ID = 33;
    private static final int SESSION_ID = -3435643;
    private static final int STREAM_ID = 111;

    private final DataHeaderFlyweight defaultDataHeader = new DataHeaderFlyweight(createDefaultHeader(0, 0, 0));
    private final UnsafeBuffer dataBuffer = new UnsafeBuffer(new byte[5000]);
    private final UnsafeBuffer metadataBuffer = new UnsafeBuffer(new byte[LOG_META_DATA_LENGTH]);
    private final UnsafeBuffer[] termBuffers = new UnsafeBuffer[]
    {
        new UnsafeBuffer(new byte[TERM_MIN_LENGTH]),
        new UnsafeBuffer(new byte[TERM_MIN_LENGTH]),
        new UnsafeBuffer(new byte[TERM_MIN_LENGTH])
    };
    private final ClientConductor clientConductor = mock(ClientConductor.class);
    private final ReadablePosition positionLimit = mock(ReadablePosition.class);
    private final LogBuffers logBuffers = mock(LogBuffers.class);

    @BeforeEach
    void setUp()
    {
        when(logBuffers.metaDataBuffer()).thenReturn(metadataBuffer);
        when(logBuffers.duplicateTermBuffers()).thenReturn(termBuffers);
        when(logBuffers.termLength()).thenReturn(TERM_MIN_LENGTH);

        for (final UnsafeBuffer termBuffer : termBuffers)
        {
            termBuffer.setMemory(0, termBuffer.capacity(), (byte)0xFF);
        }
    }

    @ParameterizedTest
    @MethodSource("unfragmentedMethods")
    void unfragmentedOfferShouldPreZeroNextFrame(final OfferMethod method)
    {
        dataBuffer.putInt(0, Integer.MAX_VALUE);
        final int termOffset = 0;
        final ExclusivePublication publication = newPublication(0, 0, termOffset);

        assertEquals(64, method.execute(publication, dataBuffer, 0, SIZE_OF_INT));

        final UnsafeBuffer activeTerm = termBuffers[0];
        final DataHeaderFlyweight headerFlyweight = new DataHeaderFlyweight();
        headerFlyweight.wrap(activeTerm, termOffset, 64);
        assertEquals(36, headerFlyweight.frameLength());
        assertEquals(HDR_TYPE_DATA, headerFlyweight.headerType());
        assertEquals(CURRENT_VERSION, headerFlyweight.version());
        assertEquals(termOffset, headerFlyweight.termOffset());
        assertEquals(SESSION_ID, headerFlyweight.sessionId());
        assertEquals(STREAM_ID, headerFlyweight.streamId());
        assertEquals(0, headerFlyweight.termId());
        assertEquals(DEFAULT_RESERVE_VALUE, headerFlyweight.reservedValue());
        assertEquals(Integer.MAX_VALUE, activeTerm.getInt(32));
        assertEquals(0, FrameDescriptor.frameLength(activeTerm, 64));
    }

    @ParameterizedTest
    @MethodSource("unfragmentedMethods")
    void unfragmentedOfferShouldPreZeroFirstFrameInTheNextBufferOnAdminAction(final OfferMethod method)
    {
        dataBuffer.putInt(0, Integer.MIN_VALUE);
        final int termOffset = TERM_MIN_LENGTH - 32;
        final ExclusivePublication publication = newPublication(17, 4003, termOffset);
        final int activeIndex = indexByTermCount(activeTermCount(metadataBuffer));

        assertEquals(ADMIN_ACTION, method.execute(publication, dataBuffer, 0, SIZE_OF_INT));

        final UnsafeBuffer activeTerm = termBuffers[activeIndex];
        final DataHeaderFlyweight headerFlyweight = new DataHeaderFlyweight();
        headerFlyweight.wrap(activeTerm, termOffset, 32);
        final UnsafeBuffer nextTerm = termBuffers[nextPartitionIndex(activeIndex)];
        assertEquals(32, headerFlyweight.frameLength());
        assertEquals(HDR_TYPE_PAD, headerFlyweight.headerType());
        assertEquals(0, FrameDescriptor.frameLength(nextTerm, 0));
    }

    @ParameterizedTest
    @MethodSource("unfragmentedMethods")
    void unfragmentedOfferShouldPreZeroFirstFrameInTheNextBufferIfCurrentMessageFitsTheBufferEnd(
        final OfferMethod method)
    {
        final int length = 100;
        final int frameLength = DataHeaderFlyweight.HEADER_LENGTH + length;
        final int alignedFrameLength = align(frameLength, FRAME_ALIGNMENT);
        dataBuffer.putInt(0, 42);
        final int termOffset = TERM_MIN_LENGTH - alignedFrameLength;
        final int termId = 19;
        final ExclusivePublication publication = newPublication(5, termId, termOffset);
        final long position = publication.position();
        final int activeIndex = indexByTermCount(activeTermCount(metadataBuffer));

        assertEquals(position + alignedFrameLength, method.execute(publication, dataBuffer, 0, length));

        final UnsafeBuffer activeTerm = termBuffers[activeIndex];
        final DataHeaderFlyweight headerFlyweight = new DataHeaderFlyweight();
        headerFlyweight.wrap(activeTerm, termOffset, alignedFrameLength);
        assertEquals(frameLength, headerFlyweight.frameLength());
        assertEquals(HDR_TYPE_DATA, headerFlyweight.headerType());
        assertEquals(CURRENT_VERSION, headerFlyweight.version());
        assertEquals(termOffset, headerFlyweight.termOffset());
        assertEquals(SESSION_ID, headerFlyweight.sessionId());
        assertEquals(STREAM_ID, headerFlyweight.streamId());
        assertEquals(termId, headerFlyweight.termId());
        assertEquals(DEFAULT_RESERVE_VALUE, headerFlyweight.reservedValue());
        assertEquals(42, activeTerm.getInt(termOffset + HEADER_LENGTH));
        final UnsafeBuffer nextTerm = termBuffers[nextPartitionIndex(activeIndex)];
        assertEquals(0, FrameDescriptor.frameLength(nextTerm, 0));
    }

    @ParameterizedTest
    @MethodSource("fragmentedMethods")
    void fragmentedOfferShouldPreZeroNextFrame(final OfferMethod method)
    {
        final int length = dataBuffer.capacity();
        ThreadLocalRandom.current().nextBytes(dataBuffer.byteArray());
        final int termOffset = 128;
        final ExclusivePublication publication = newPublication(-3, 32, termOffset);
        final long position = publication.position();
        final int fragmentedLength = computeFragmentedFrameLength(length, publication.maxPayloadLength());
        final int activeIndex = indexByTermCount(activeTermCount(metadataBuffer));

        assertEquals(position + fragmentedLength, method.execute(publication, dataBuffer, 0, length));

        final UnsafeBuffer activeTerm = termBuffers[activeIndex];
        final DataHeaderFlyweight headerFlyweight = new DataHeaderFlyweight();
        int offset = termOffset;
        while (offset < termOffset + fragmentedLength)
        {
            final int frameLength = FrameDescriptor.frameLength(activeTerm, offset);
            assertThat(fragmentedLength, greaterThan(0));
            headerFlyweight.wrap(activeTerm, offset, frameLength);
            assertEquals(HDR_TYPE_DATA, headerFlyweight.headerType());
            assertEquals(DEFAULT_RESERVE_VALUE, headerFlyweight.reservedValue());
            if (offset == termOffset)
            {
                assertEquals(BEGIN_FLAG, headerFlyweight.flags());
            }
            else if (frameLength > publication.maxPayloadLength())
            {
                assertEquals(0, headerFlyweight.flags());
            }
            else
            {
                assertEquals(END_FLAG, headerFlyweight.flags());
                break;
            }
            offset += align(frameLength, FRAME_ALIGNMENT);
        }
        assertEquals(0, FrameDescriptor.frameLength(activeTerm, termOffset + fragmentedLength));
    }

    @ParameterizedTest
    @MethodSource("fragmentedMethods")
    void fragmentedOfferShouldPreZeroFirstFrameInTheNextBufferOnAdminAction(final OfferMethod method)
    {
        final int length = dataBuffer.capacity();
        dataBuffer.putInt(0, Integer.MIN_VALUE);
        final int termOffset = TERM_MIN_LENGTH - 32;
        final ExclusivePublication publication = newPublication(10, 10, termOffset);
        final int activeIndex = indexByTermCount(activeTermCount(metadataBuffer));

        assertEquals(ADMIN_ACTION, method.execute(publication, dataBuffer, 0, length));

        final UnsafeBuffer activeTerm = termBuffers[activeIndex];
        final UnsafeBuffer nextTerm = termBuffers[nextPartitionIndex(activeIndex)];
        assertEquals(32, FrameDescriptor.frameLength(activeTerm, termOffset));
        assertEquals(HDR_TYPE_PAD, FrameDescriptor.frameType(activeTerm, termOffset));
        assertEquals(0, FrameDescriptor.frameLength(nextTerm, 0));
    }

    @ParameterizedTest
    @MethodSource("fragmentedMethods")
    void fragmentedOfferShouldPreZeroFirstFrameInTheNextBufferIfCurrentMessageFitsTheBufferEnd(
        final OfferMethod method)
    {
        final int length = dataBuffer.capacity();
        final int frameLength = computeFragmentedFrameLength(length, MTU_LENGTH - HEADER_LENGTH);
        dataBuffer.putInt(0, 42);
        dataBuffer.putInt(length - SIZE_OF_INT, Integer.MIN_VALUE);
        final int termOffset = TERM_MIN_LENGTH - frameLength;
        final ExclusivePublication publication = newPublication(5, 19, termOffset);
        final long position = publication.position();
        final int activeIndex = indexByTermCount(activeTermCount(metadataBuffer));

        assertEquals(position + frameLength, method.execute(publication, dataBuffer, 0, length));

        final UnsafeBuffer activeTerm = termBuffers[activeIndex];
        final UnsafeBuffer nextTerm = termBuffers[nextPartitionIndex(activeIndex)];
        assertEquals(MTU_LENGTH, FrameDescriptor.frameLength(activeTerm, termOffset));
        assertEquals(HDR_TYPE_DATA, FrameDescriptor.frameType(activeTerm, termOffset));
        assertEquals(42, activeTerm.getInt(termOffset + HEADER_LENGTH));
        final int lastFragmentOffset = termOffset + 3 * MTU_LENGTH;
        final int lastFrameLength = FrameDescriptor.frameLength(activeTerm, lastFragmentOffset);
        assertEquals(
            Integer.MIN_VALUE,
            activeTerm.getInt(lastFragmentOffset + lastFrameLength - SIZE_OF_INT));

        assertEquals(0, FrameDescriptor.frameLength(nextTerm, 0));
    }

    @ParameterizedTest
    @MethodSource("paddingLengths")
    void appendPaddingShouldPreZeroNextFrame(final int length)
    {
        final int termOffset = 256;
        final int frameLength = length + HEADER_LENGTH;
        final int alignedFrameLength = align(frameLength, FRAME_ALIGNMENT);
        final ExclusivePublication publication = newPublication(0, 0, termOffset);

        assertEquals(termOffset + alignedFrameLength, publication.appendPadding(length));

        final UnsafeBuffer activeTerm = termBuffers[0];
        assertEquals(frameLength, FrameDescriptor.frameLength(activeTerm, termOffset));
        assertEquals(HDR_TYPE_PAD, FrameDescriptor.frameType(activeTerm, termOffset));
        assertEquals(0, FrameDescriptor.frameLength(activeTerm, termOffset + alignedFrameLength));
    }

    @Test
    void appendPaddingShouldPreZeroNextFrameAdminAction()
    {
        final int termOffset = TERM_MIN_LENGTH - 128;
        final ExclusivePublication publication = newPublication(11, 49, termOffset);
        final int activeIndex = indexByTermCount(activeTermCount(metadataBuffer));

        assertEquals(ADMIN_ACTION, publication.appendPadding(300));

        final UnsafeBuffer nextTerm = termBuffers[nextPartitionIndex(activeIndex)];
        assertEquals(0, FrameDescriptor.frameLength(nextTerm, 0));
    }

    @Test
    void appendPaddingShouldPreZeroFirstFrameInTheNextTermWhenEndsAtTheTermBoundary()
    {
        final int termOffset = TERM_MIN_LENGTH - 128;
        final ExclusivePublication publication = newPublication(11, 49, termOffset);
        final int activeIndex = indexByTermCount(activeTermCount(metadataBuffer));
        final long position = publication.position();

        assertEquals(position + 128, publication.appendPadding(96));

        final UnsafeBuffer activeTerm = termBuffers[activeIndex];
        final UnsafeBuffer nextTerm = termBuffers[nextPartitionIndex(activeIndex)];
        assertEquals(128, FrameDescriptor.frameLength(activeTerm, termOffset));
        assertEquals(HDR_TYPE_PAD, FrameDescriptor.frameType(activeTerm, termOffset));
        assertEquals(0, FrameDescriptor.frameLength(nextTerm, 0));
    }

    @ParameterizedTest
    @ValueSource(ints = { Integer.MIN_VALUE, -1024, 8384, TERM_MIN_LENGTH })
    void appendPaddingShouldRejectInvalidLength(final int length)
    {
        final ExclusivePublication publication = newPublication(0, 0, 0);

        final IllegalArgumentException exception =
            assertThrowsExactly(IllegalArgumentException.class, () -> publication.appendPadding(length));
        assertEquals(
            "invalid length: " + length + " max allowed length is 8352", exception.getMessage());
    }

    @Test
    void offerBlockShouldPreZeroNextFrameAfterBlockEnds()
    {
        final int termOffset = 256;
        final int length = 4096;
        ThreadLocalRandom.current().nextBytes(dataBuffer.byteArray());
        final DataHeaderFlyweight headerFlyweight = new DataHeaderFlyweight();
        for (int i = 0; i < 4096; i += 1024)
        {
            headerFlyweight.wrap(dataBuffer, i, 1024);
            headerFlyweight
                .termId(0)
                .sessionId(SESSION_ID)
                .streamId(STREAM_ID)
                .termOffset(termOffset + i)
                .headerType(HDR_TYPE_DATA)
                .frameLength(1024);
        }
        final ExclusivePublication publication = newPublication(0, 0, termOffset);

        assertEquals(termOffset + length, publication.offerBlock(dataBuffer, 0, length));

        final UnsafeBuffer activeTerm = termBuffers[0];
        assertEquals(1024, FrameDescriptor.frameLength(activeTerm, termOffset));
        assertEquals(HDR_TYPE_DATA, FrameDescriptor.frameType(activeTerm, termOffset));
        assertEquals(0, FrameDescriptor.frameLength(activeTerm, termOffset + length));
    }

    @Test
    void offerBlockShouldPreZeroFirstFrameInTheNextTerm()
    {
        final int length = 4096;
        final int termOffset = TERM_MIN_LENGTH - length;
        final int termId = 119;
        ThreadLocalRandom.current().nextBytes(dataBuffer.byteArray());
        final DataHeaderFlyweight headerFlyweight = new DataHeaderFlyweight();
        for (int i = 0; i < 4096; i += 1024)
        {
            headerFlyweight.wrap(dataBuffer, i, 1024);
            headerFlyweight
                .termId(termId)
                .sessionId(SESSION_ID)
                .streamId(STREAM_ID)
                .termOffset(termOffset + i)
                .headerType(HDR_TYPE_DATA)
                .frameLength(1024);
        }
        final ExclusivePublication publication = newPublication(5, termId, termOffset);
        final long position = publication.position();
        final int activeIndex = indexByTermCount(activeTermCount(metadataBuffer));

        assertEquals(position + length, publication.offerBlock(dataBuffer, 0, length));

        final UnsafeBuffer activeTerm = termBuffers[activeIndex];
        final UnsafeBuffer nextTerm = termBuffers[nextPartitionIndex(activeIndex)];
        assertEquals(1024, FrameDescriptor.frameLength(activeTerm, termOffset));
        assertEquals(HDR_TYPE_DATA, FrameDescriptor.frameType(activeTerm, termOffset));
        assertEquals(0, FrameDescriptor.frameLength(nextTerm, 0));
    }

    @Test
    void offerBlockShouldRotateToNextTermBeforeInsert()
    {
        final int termOffset = TERM_MIN_LENGTH;
        final int length = 4096;
        ThreadLocalRandom.current().nextBytes(dataBuffer.byteArray());
        final DataHeaderFlyweight headerFlyweight = new DataHeaderFlyweight();
        for (int i = 0; i < 4096; i += 1024)
        {
            headerFlyweight.wrap(dataBuffer, i, 1024);
            headerFlyweight
                .termId(1)
                .sessionId(SESSION_ID)
                .streamId(STREAM_ID)
                .termOffset(i)
                .headerType(HDR_TYPE_DATA)
                .frameLength(1024);
        }
        final ExclusivePublication publication = newPublication(0, 0, termOffset);
        when(positionLimit.getVolatile()).thenReturn(Long.MAX_VALUE);

        assertEquals(termOffset + length, publication.offerBlock(dataBuffer, 0, length));

        final UnsafeBuffer activeTerm = termBuffers[1];
        assertEquals(1024, FrameDescriptor.frameLength(activeTerm, 0));
        assertEquals(HDR_TYPE_DATA, FrameDescriptor.frameType(activeTerm, 0));
        assertEquals(0, FrameDescriptor.frameLength(activeTerm, length));
    }

    @ParameterizedTest
    @ValueSource(ints = { -5, 0, 31, 1_000_000 })
    void offerBlockShouldRejectOutOfBoundsLength(final int length)
    {
        final ExclusivePublication publication = newPublication(42, 119, 4096);

        final IllegalArgumentException exception =
            assertThrowsExactly(IllegalArgumentException.class, () -> publication.offerBlock(dataBuffer, 0, length));
        assertEquals("invalid block length: " + length + " remaining space in term is 61440", exception.getMessage());
    }

    @ParameterizedTest
    @ValueSource(ints = { 39, 100 })
    void offerBlockShouldRejectLengthIfItIsNotFrameAligned(final int length)
    {
        final ExclusivePublication publication = newPublication(42, 119, 4096);

        final IllegalArgumentException exception =
            assertThrowsExactly(IllegalArgumentException.class, () -> publication.offerBlock(dataBuffer, 0, length));
        assertEquals(
            "invalid block length: " + length + " is not a multiple of FRAME_ALIGNMENT=32", exception.getMessage());
    }

    @Test
    void offerBlockShouldReturnMaxPositionReachedBeforeRotatingIntoTheNextTerm()
    {
        final ExclusivePublication publication = newPublication(0, Integer.MAX_VALUE, TERM_MIN_LENGTH);

        assertEquals(MAX_POSITION_EXCEEDED, publication.offerBlock(dataBuffer, 0, 32));
        assertEquals(publication.termOffset(), TERM_MIN_LENGTH);
        assertEquals(publication.termId(), Integer.MAX_VALUE);
        assertEquals(Integer.MAX_VALUE, activeTermCount(logBuffers.metaDataBuffer()));
    }

    @ParameterizedTest
    @MethodSource("unfragmentedMethods")
    void unfragmentedOfferSupportsMaxPossiblePosition(final OfferMethod method)
    {
        dataBuffer.putLong(0, Long.MIN_VALUE);
        final int length = 8;
        final int frameLength = length + HEADER_LENGTH;
        final int termOffset = TERM_MIN_LENGTH - 64;
        final int initialTermId = -19;
        final int termId = initialTermId + Integer.MAX_VALUE;
        final int activeIndex = indexByTerm(initialTermId, termId);
        final ExclusivePublication publication = newPublication(initialTermId, termId, termOffset);

        assertEquals(publication.maxPossiblePosition(), method.execute(publication, dataBuffer, 0, length));

        assertEquals(Integer.MAX_VALUE, activeTermCount(logBuffers.metaDataBuffer()));
        assertEquals(initialTermId, initialTermId(logBuffers.metaDataBuffer()));
        final long rawTail = rawTail(logBuffers.metaDataBuffer(), activeIndex);
        assertEquals(packTail(termId, TERM_MIN_LENGTH), rawTail);
        final UnsafeBuffer activeTerm = termBuffers[activeIndex];
        assertEquals(frameLength, FrameDescriptor.frameLength(activeTerm, termOffset));
        assertEquals(HDR_TYPE_DATA, FrameDescriptor.frameType(activeTerm, termOffset));
        assertEquals(Long.MIN_VALUE, activeTerm.getLong(termOffset + HEADER_LENGTH));
        final int nextIndex = nextPartitionIndex(activeIndex);
        final UnsafeBuffer nextBuffer = termBuffers[nextIndex];
        assertEquals(0, FrameDescriptor.frameLength(nextBuffer, 0));
    }

    @ParameterizedTest
    @MethodSource("unfragmentedMethods")
    void unfragmentedOfferMaxPositionExceeded(final OfferMethod method)
    {
        dataBuffer.putLong(0, Long.MIN_VALUE);
        final int length = 128;
        final int frameLength = length + HEADER_LENGTH;
        final int termOffset = TERM_MIN_LENGTH - 32;
        final int initialTermId = -19;
        final int termId = initialTermId + Integer.MAX_VALUE;
        final int activeIndex = indexByTerm(initialTermId, termId);
        final ExclusivePublication publication = newPublication(initialTermId, termId, termOffset);

        assertEquals(MAX_POSITION_EXCEEDED, method.execute(publication, dataBuffer, 0, length));

        assertEquals(Integer.MAX_VALUE, activeTermCount(logBuffers.metaDataBuffer()));
        assertEquals(initialTermId, initialTermId(logBuffers.metaDataBuffer()));
        final long rawTail = rawTail(logBuffers.metaDataBuffer(), activeIndex);
        assertEquals(packTail(termId, termOffset + frameLength), rawTail);
        final UnsafeBuffer activeTerm = termBuffers[activeIndex];
        assertEquals(32, FrameDescriptor.frameLength(activeTerm, termOffset));
        assertEquals(HDR_TYPE_PAD, FrameDescriptor.frameType(activeTerm, termOffset));
        final int nextIndex = nextPartitionIndex(activeIndex);
        final UnsafeBuffer nextBuffer = termBuffers[nextIndex];
        assertEquals(0, FrameDescriptor.frameLength(nextBuffer, 0));
    }

    private ExclusivePublication newPublication(final int initialTermId, final int termId, final int termOffset)
    {
        initialTermId(metadataBuffer, initialTermId);
        final int termCount = termId - initialTermId;
        activeTermCount(metadataBuffer, termCount);
        rawTail(metadataBuffer, indexByTermCount(termCount), packTail(termId, termOffset));
        mtuLength(metadataBuffer, MTU_LENGTH);
        isConnected(metadataBuffer, true);

        final long limit =
            computeTermBeginPosition(termId, positionBitsToShift(TERM_MIN_LENGTH), initialTermId) + TERM_MIN_LENGTH;
        when(positionLimit.getVolatile()).thenReturn(limit);

        defaultDataHeader
            .sessionId(SESSION_ID)
            .streamId(STREAM_ID)
            .termId(initialTermId)
            .termOffset(0);
        storeDefaultFrameHeader(metadataBuffer, defaultDataHeader);

        return new ExclusivePublication(
            clientConductor,
            "aeron:ipc",
            STREAM_ID,
            SESSION_ID,
            positionLimit,
            CHANNEL_STATUS_ID,
            logBuffers,
            REGISTRATION_ID,
            REGISTRATION_ID);
    }

    private static long offer(
        final ExclusivePublication publication, final DirectBuffer buffer, final int offset, final int length)
    {
        return publication.offer(buffer, offset, length);
    }

    private static long offerReservedValue(
        final ExclusivePublication publication, final DirectBuffer buffer, final int offset, final int length)
    {
        return publication.offer(buffer, offset, length, null);
    }

    private static long offerTwoBuffers(
        final ExclusivePublication publication, final DirectBuffer buffer, final int offset, final int length)
    {
        return publication.offer(buffer, offset, length, buffer, 0, 0, null);
    }

    private static long offerVector(
        final ExclusivePublication publication, final DirectBuffer buffer, final int offset, final int length)
    {
        return publication.offer(new DirectBufferVector[]{ new DirectBufferVector(buffer, offset, length) });
    }

    private static long offerVectorReservedValue(
        final ExclusivePublication publication, final DirectBuffer buffer, final int offset, final int length)
    {
        return publication.offer(new DirectBufferVector[]{ new DirectBufferVector(buffer, offset, length) }, null);
    }

    private static long tryClaim(
        final ExclusivePublication publication, final DirectBuffer buffer, final int offset, final int length)
    {
        final BufferClaim bufferClaim = new BufferClaim();
        final long result = publication.tryClaim(length, bufferClaim);
        if (result > 0)
        {
            bufferClaim.buffer().putBytes(bufferClaim.offset(), buffer, offset, length);
            bufferClaim.commit();
        }
        return result;
    }

    private static List<OfferMethod> unfragmentedMethods()
    {
        return List.of(
            ExclusivePublicationUnitTest::offer,
            ExclusivePublicationUnitTest::offerReservedValue,
            ExclusivePublicationUnitTest::offerTwoBuffers,
            ExclusivePublicationUnitTest::offerVector,
            ExclusivePublicationUnitTest::offerVectorReservedValue,
            ExclusivePublicationUnitTest::tryClaim);
    }

    private static List<OfferMethod> fragmentedMethods()
    {
        return List.of(
            ExclusivePublicationUnitTest::offer,
            ExclusivePublicationUnitTest::offerReservedValue,
            ExclusivePublicationUnitTest::offerTwoBuffers,
            ExclusivePublicationUnitTest::offerVector,
            ExclusivePublicationUnitTest::offerVectorReservedValue);
    }

    private static List<Integer> paddingLengths()
    {
        return List.of(
            100,
            256,
            computeFragmentedFrameLength(TERM_MIN_LENGTH >> 3, MTU_LENGTH - HEADER_LENGTH) - HEADER_LENGTH);
    }

    @FunctionalInterface
    private interface OfferMethod
    {
        long execute(ExclusivePublication publication, DirectBuffer buffer, int offset, int length);
    }
}
