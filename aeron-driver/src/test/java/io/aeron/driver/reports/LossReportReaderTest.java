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
package io.aeron.driver.reports;

import org.agrona.BitUtil;
import org.agrona.concurrent.AtomicBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;

import java.nio.ByteBuffer;

import static io.aeron.driver.reports.LossReport.CHANNEL_OFFSET;
import static io.aeron.driver.reports.LossReport.FIRST_OBSERVATION_OFFSET;
import static io.aeron.driver.reports.LossReport.LAST_OBSERVATION_OFFSET;
import static io.aeron.driver.reports.LossReport.OBSERVATION_COUNT_OFFSET;
import static io.aeron.driver.reports.LossReport.SESSION_ID_OFFSET;
import static io.aeron.driver.reports.LossReport.STREAM_ID_OFFSET;
import static io.aeron.driver.reports.LossReport.TOTAL_BYTES_LOST_OFFSET;
import static org.agrona.BitUtil.SIZE_OF_INT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

class LossReportReaderTest
{
    private static final int CAPACITY = 1024;
    private final AtomicBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(CAPACITY));
    private final LossReport lossReport = new LossReport(buffer);
    private final LossReportReader.EntryConsumer entryConsumer = mock(LossReportReader.EntryConsumer.class);

    @Test
    void shouldReadNoEntriesInEmptyReport()
    {
        assertEquals(0, LossReportReader.read(buffer, entryConsumer));

        verifyNoInteractions(entryConsumer);
    }

    @Test
    void shouldReadOneEntry()
    {
        final long initialBytesLost = 32;
        final int timestampMs = 7;
        final int sessionId = 3;
        final int streamId = 1;
        final String channel = "aeron:udp://stuff";
        final String source = "127.0.0.1:8888";

        lossReport.createEntry(initialBytesLost, timestampMs, sessionId, streamId, channel, source);

        assertEquals(1, LossReportReader.read(buffer, entryConsumer));

        verify(entryConsumer).accept(
            1L, initialBytesLost, timestampMs, timestampMs, sessionId, streamId, channel, source);

        verifyNoMoreInteractions(entryConsumer);
    }

    @Test
    void shouldReadTwoEntries()
    {
        final long initialBytesLostOne = 32;
        final int timestampMsOne = 7;
        final int sessionIdOne = 3;
        final int streamIdOne = 1;
        final String channelOne = "aeron:udp://stuffOne";
        final String sourceOne = "127.0.0.1:8888";

        final long initialBytesLostTwo = 48;
        final int timestampMsTwo = 17;
        final int sessionIdTwo = 13;
        final int streamIdTwo = 11;
        final String channelTwo = "aeron:udp://stuffTwo";
        final String sourceTwo = "127.0.0.1:9999";

        lossReport.createEntry(initialBytesLostOne, timestampMsOne, sessionIdOne, streamIdOne, channelOne, sourceOne);
        lossReport.createEntry(initialBytesLostTwo, timestampMsTwo, sessionIdTwo, streamIdTwo, channelTwo, sourceTwo);

        assertEquals(2, LossReportReader.read(buffer, entryConsumer));

        final InOrder inOrder = inOrder(entryConsumer);
        inOrder.verify(entryConsumer).accept(
            1L, initialBytesLostOne, timestampMsOne, timestampMsOne, sessionIdOne, streamIdOne, channelOne, sourceOne);
        inOrder.verify(entryConsumer).accept(
            1L, initialBytesLostTwo, timestampMsTwo, timestampMsTwo, sessionIdTwo, streamIdTwo, channelTwo, sourceTwo);

        verifyNoMoreInteractions(entryConsumer);
    }

    @Test
    void shouldNotReadLossStatIfBufferIsLessThanBlockLengthBeforeChannel()
    {
        final UnsafeBuffer unsafeBuffer = new UnsafeBuffer(new byte[CHANNEL_OFFSET - 2]);
        unsafeBuffer.putLong(OBSERVATION_COUNT_OFFSET, 1);
        unsafeBuffer.putLong(TOTAL_BYTES_LOST_OFFSET, 128);
        unsafeBuffer.putLong(FIRST_OBSERVATION_OFFSET, 1797464071000L);
        unsafeBuffer.putLong(LAST_OBSERVATION_OFFSET, 1797464071000L);
        unsafeBuffer.putInt(SESSION_ID_OFFSET, 4217021);

        assertEquals(0, LossReportReader.read(unsafeBuffer, entryConsumer));

        verifyNoInteractions(entryConsumer);
    }

    @Test
    void shouldNotReadIfRemainingSpaceIsLessThanOneEntry()
    {
        final long observationCount = 231;
        final long totalBytesLost = 897123;
        final long firstObservation = 1797464071000L;
        final long lastObservation = 1797464071000L;
        final int streamId = 80312;
        final int sessionId = 4217021;
        final String channel = "aeron:udp//regular-channel";
        final String source = "127.0.0.1:8888";
        final int entryOneCapacity = CHANNEL_OFFSET +
            BitUtil.align(SIZE_OF_INT + channel.length(), SIZE_OF_INT) + (SIZE_OF_INT + source.length());
        final int entryOneAlignedCapacity = BitUtil.align(entryOneCapacity, LossReport.ENTRY_ALIGNMENT);

        final UnsafeBuffer unsafeBuffer = new UnsafeBuffer(new byte[entryOneAlignedCapacity + (CHANNEL_OFFSET - 1)]);
        unsafeBuffer.putLong(OBSERVATION_COUNT_OFFSET, observationCount);
        unsafeBuffer.putLong(TOTAL_BYTES_LOST_OFFSET, totalBytesLost);
        unsafeBuffer.putLong(FIRST_OBSERVATION_OFFSET, firstObservation);
        unsafeBuffer.putLong(LAST_OBSERVATION_OFFSET, lastObservation);
        unsafeBuffer.putInt(SESSION_ID_OFFSET, sessionId);
        unsafeBuffer.putInt(STREAM_ID_OFFSET, streamId);
        final int encodedChannelLength = unsafeBuffer.putStringAscii(CHANNEL_OFFSET, channel);
        unsafeBuffer.putStringAscii(CHANNEL_OFFSET + BitUtil.align(encodedChannelLength, SIZE_OF_INT), source);

        unsafeBuffer.putLong(entryOneAlignedCapacity + OBSERVATION_COUNT_OFFSET, 2);

        assertEquals(1, LossReportReader.read(unsafeBuffer, entryConsumer));

        final InOrder inOrder = inOrder(entryConsumer);
        inOrder.verify(entryConsumer).accept(
            observationCount, totalBytesLost, firstObservation, lastObservation, sessionId, streamId, channel, source);
        verifyNoMoreInteractions(entryConsumer);
    }


    @ParameterizedTest
    @ValueSource(ints = { Integer.MIN_VALUE, Integer.MAX_VALUE })
    void shouldNotExceedEndOfBufferWhenReadingChannelLength(final int badLength)
    {
        buffer.putLong(OBSERVATION_COUNT_OFFSET, 1);
        buffer.putLong(TOTAL_BYTES_LOST_OFFSET, 128);
        buffer.putLong(FIRST_OBSERVATION_OFFSET, 1797464071000L);
        buffer.putLong(LAST_OBSERVATION_OFFSET, 1797464071000L);
        buffer.putInt(SESSION_ID_OFFSET, 13297);
        buffer.putInt(STREAM_ID_OFFSET, 2139712);
        buffer.putInt(CHANNEL_OFFSET, badLength);

        assertEquals(0, LossReportReader.read(buffer, entryConsumer));

        verifyNoInteractions(entryConsumer);
    }

    @ParameterizedTest
    @ValueSource(ints = { Integer.MIN_VALUE, Integer.MAX_VALUE })
    void shouldNotExceedEndOfBufferWhenReadingSourceLength(final int badLength)
    {
        buffer.putLong(OBSERVATION_COUNT_OFFSET, 1);
        buffer.putLong(TOTAL_BYTES_LOST_OFFSET, 256);
        buffer.putLong(FIRST_OBSERVATION_OFFSET, 1797464071000L);
        buffer.putLong(LAST_OBSERVATION_OFFSET, 1797464071000L);
        buffer.putInt(SESSION_ID_OFFSET, 97421);
        buffer.putInt(STREAM_ID_OFFSET, 56821497);
        final int encodedChannelLength = buffer.putStringAscii(CHANNEL_OFFSET, "aeron:udp//regular-channel");
        buffer.putInt(CHANNEL_OFFSET + BitUtil.align(encodedChannelLength, SIZE_OF_INT), badLength);

        assertEquals(0, LossReportReader.read(buffer, entryConsumer));

        verifyNoInteractions(entryConsumer);
    }
}
