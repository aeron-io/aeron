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
package io.aeron.archive;

import io.aeron.Image;
import io.aeron.archive.checksum.Checksum;
import io.aeron.archive.client.ArchiveEvent;
import io.aeron.archive.client.ArchiveException;
import io.aeron.exceptions.StorageSpaceException;
import io.aeron.logbuffer.BlockHandler;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.LangUtil;
import org.agrona.concurrent.CountedErrorHandler;
import org.agrona.concurrent.NanoClock;
import org.agrona.concurrent.UnsafeBuffer;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.aeron.archive.client.AeronArchive.segmentFileBasePosition;
import static io.aeron.logbuffer.FrameDescriptor.*;
import static io.aeron.protocol.DataHeaderFlyweight.HEADER_LENGTH;
import static org.agrona.BitUtil.align;

/**
 * Responsible for writing out a recording into the file system. A recording has descriptor file and a set of data files
 * written into the archive folder.
 * <p>
 * <b>Design note:</b> While this class is notionally closely related to the {@link RecordingSession} it is separated
 * from it for the following reasons:
 * <ul>
 * <li>Easier testing and in particular simplified re-use in testing.</li>
 * <li>Isolation of an external relationship, namely the file system.</li>
 * </ul>
 * <p>
 * <b>Segment files:</b> creating a segment file and closing one are file system metadata operations which can take
 * tens of microseconds each. To keep them off the recorder thread the conductor calls {@link #manageSegmentFiles()}
 * on its duty cycle: it creates the next segment file once the recorder has moved into a new segment, and it closes
 * the segment file the recorder has left. At a roll-over the recorder takes the prepared file when there is one, and
 * otherwise closes and creates the files itself as before.
 */
final class RecordingWriter implements BlockHandler, AutoCloseable
{
    // The states of the hand-over of the next segment file between the recorder and the conductor. Only the
    // conductor moves IDLE -> PREPARING -> READY or SKIPPED, and only the recorder moves to ROLLING or CLOSED.
    private static final int NEXT_SEGMENT_NOT_STARTED = 0; // init() has not run: nothing is prepared
    private static final int NEXT_SEGMENT_IDLE = 1;        // nothing is prepared: the conductor may prepare it
    private static final int NEXT_SEGMENT_PREPARING = 2;   // the conductor is creating the next segment file
    private static final int NEXT_SEGMENT_READY = 3;       // nextSegmentFileChannel is the next segment file
    private static final int NEXT_SEGMENT_SKIPPED = 4;     // the conductor did not prepare it: the recorder will
    private static final int NEXT_SEGMENT_ROLLING = 5;     // the recorder is rolling over to the next segment
    private static final int NEXT_SEGMENT_CLOSED = 6;      // the writer is closed: nothing more is prepared

    private final long recordingId;
    private final int segmentLength;
    private final boolean forceWrites;
    private final boolean forceMetadata;
    private final UnsafeBuffer checksumBuffer;
    private final Checksum checksum;
    private final FileChannel archiveDirChannel;
    private final File archiveDir;
    private final CountedErrorHandler countedErrorHandler;
    private final NanoClock nanoClock;
    private final Archive.Context ctx;

    private final ArchiveConductor.Recorder recorder;

    private final AtomicInteger nextSegmentState = new AtomicInteger(NEXT_SEGMENT_NOT_STARTED);
    private final AtomicReference<FileChannel> retiredSegmentFileChannel = new AtomicReference<>();

    // Written by the recorder before it moves nextSegmentState to IDLE; read by the conductor while PREPARING.
    private long segmentBasePosition;
    private int segmentOffset;
    private FileChannel recordingFileChannel;

    // Written by the conductor before it moves nextSegmentState to READY; read by the recorder after that.
    private File nextSegmentFile;
    private FileChannel nextSegmentFileChannel;

    private boolean isClosed = false;

    RecordingWriter(
        final long recordingId,
        final long startPosition,
        final int segmentLength,
        final Image image,
        final Archive.Context ctx,
        final ArchiveConductor.Recorder recorder)
    {
        this.recordingId = recordingId;
        this.archiveDirChannel = ctx.archiveDirChannel();
        this.segmentLength = segmentLength;

        archiveDir = ctx.archiveDir();
        forceWrites = ctx.fileSyncLevel() > 0;
        forceMetadata = ctx.fileSyncLevel() > 1;

        countedErrorHandler = ctx.countedErrorHandler();
        checksumBuffer = ctx.recordChecksumBuffer();
        checksum = ctx.recordChecksum();
        nanoClock = ctx.nanoClock();
        this.ctx = ctx;
        this.recorder = recorder;

        final int termLength = image.termBufferLength();
        final long joinPosition = image.joinPosition();
        segmentBasePosition = segmentFileBasePosition(startPosition, joinPosition, termLength, segmentLength);
        segmentOffset = (int)(joinPosition - segmentBasePosition);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void onBlock(
        final DirectBuffer termBuffer, final int termOffset, final int length, final int sessionId, final int termId)
    {
        try
        {
            final boolean isPaddingFrame = termBuffer.getShort(typeOffset(termOffset)) == PADDING_FRAME_TYPE;
            final int dataLength = isPaddingFrame ? HEADER_LENGTH : length;
            final ByteBuffer byteBuffer;

            final long startNs = nanoClock.nanoTime();
            if (null == checksum || isPaddingFrame)
            {
                byteBuffer = termBuffer.byteBuffer();
                byteBuffer.limit(termOffset + dataLength).position(termOffset);
            }
            else
            {
                checksumBuffer.putBytes(0, termBuffer, termOffset, dataLength);
                computeChecksum(checksum, checksumBuffer, dataLength);
                byteBuffer = checksumBuffer.byteBuffer();
                byteBuffer.limit(dataLength).position(0);
            }

            int fileOffset = segmentOffset;
            do
            {
                fileOffset += recordingFileChannel.write(byteBuffer, fileOffset);
            }
            while (byteBuffer.remaining() > 0);

            if (forceWrites)
            {
                recordingFileChannel.force(forceMetadata);
            }

            final long writeTimeNs = nanoClock.nanoTime() - startNs;
            recorder.bytesWritten(dataLength);
            recorder.writeTimeNs(writeTimeNs);

            segmentOffset += length;
            if (segmentOffset >= segmentLength)
            {
                onFileRollOver();
            }
        }
        catch (final ClosedByInterruptException ex)
        {
            close();
            throw new ArchiveException("file closed by interrupt, recording aborted", ex, ArchiveException.GENERIC);
        }
        catch (final IOException ex)
        {
            close();
            checkErrorType(ex, length);
        }
        catch (final Exception ex)
        {
            close();
            LangUtil.rethrowUnchecked(ex);
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void close()
    {
        if (!isClosed)
        {
            isClosed = true;
            discardNextSegmentFile();
            CloseHelper.close(countedErrorHandler, recordingFileChannel);
            CloseHelper.close(countedErrorHandler, retiredSegmentFileChannel.getAndSet(null));
        }
    }

    long position()
    {
        return segmentBasePosition + segmentOffset;
    }

    void init() throws IOException
    {
        openRecordingSegmentFile(new File(archiveDir, Archive.segmentFileName(recordingId, segmentBasePosition)));

        if (segmentOffset != 0)
        {
            recordingFileChannel.position(segmentOffset);
        }

        nextSegmentState.compareAndSet(NEXT_SEGMENT_NOT_STARTED, NEXT_SEGMENT_IDLE);
    }

    /**
     * Close the segment file the recorder has left, and create the next segment file ahead of the recorder. Called by
     * the conductor, which can be on another thread than the recorder.
     * <p>
     * A next segment file which already exists is not touched: the recorder will find it at the roll-over and fail
     * the recording, as it did before the conductor prepared segment files.
     *
     * @return the amount of work done.
     */
    int manageSegmentFiles()
    {
        int workCount = 0;

        if (null != retiredSegmentFileChannel.get())
        {
            CloseHelper.close(countedErrorHandler, retiredSegmentFileChannel.getAndSet(null));
            workCount++;
        }

        if (NEXT_SEGMENT_IDLE == nextSegmentState.get() &&
            nextSegmentState.compareAndSet(NEXT_SEGMENT_IDLE, NEXT_SEGMENT_PREPARING))
        {
            int state = NEXT_SEGMENT_SKIPPED;
            try
            {
                final File file = new File(
                    archiveDir, Archive.segmentFileName(recordingId, segmentBasePosition + segmentLength));
                if (!file.exists())
                {
                    final FileChannel channel = createNextSegmentFile(file);
                    if (null != channel)
                    {
                        nextSegmentFile = file;
                        nextSegmentFileChannel = channel;
                        state = NEXT_SEGMENT_READY;
                    }
                }
            }
            finally
            {
                nextSegmentState.set(state);
            }

            workCount++;
        }

        return workCount;
    }

    private void computeChecksum(final Checksum checksum, final UnsafeBuffer buffer, final int length)
    {
        final long address = buffer.addressOffset();
        int frameOffset = 0;

        while (frameOffset < length)
        {
            final int alignedLength = align(frameLength(buffer, frameOffset), FRAME_ALIGNMENT);
            final int computedChecksum = checksum.compute(
                address, frameOffset + HEADER_LENGTH, alignedLength - HEADER_LENGTH);
            frameSessionId(buffer, frameOffset, computedChecksum);
            frameOffset += alignedLength;
        }
    }

    private void openRecordingSegmentFile(final File segmentFile)
    {
        RandomAccessFile recordingFile = null;
        try
        {
            recordingFile = new RandomAccessFile(segmentFile, "rw");
            recordingFile.setLength(segmentLength);
            recordingFileChannel = recordingFile.getChannel();
            if (forceWrites && null != archiveDirChannel)
            {
                archiveDirChannel.force(forceMetadata);
            }
        }
        catch (final IOException ex)
        {
            CloseHelper.close(recordingFile);
            close();
            LangUtil.rethrowUnchecked(ex);
        }
    }

    private FileChannel createNextSegmentFile(final File segmentFile)
    {
        RandomAccessFile recordingFile = null;
        try
        {
            recordingFile = new RandomAccessFile(segmentFile, "rw");
            recordingFile.setLength(segmentLength);
            if (forceWrites && null != archiveDirChannel)
            {
                archiveDirChannel.force(forceMetadata);
            }

            return recordingFile.getChannel();
        }
        catch (final IOException ex)
        {
            // leave no file behind, so that the recorder can create it at the roll-over
            CloseHelper.quietClose(recordingFile);
            //noinspection ResultOfMethodCallIgnored
            segmentFile.delete();
            reportWarning("failed to create next segment file ahead of the recorder: " + segmentFile + " - " + ex);

            return null;
        }
    }

    private void onFileRollOver()
    {
        final int state = acquireNextSegmentFile();
        try
        {
            final long nextSegmentBasePosition = segmentBasePosition + segmentLength;
            if (NEXT_SEGMENT_READY == state)
            {
                final FileChannel previousSegmentFileChannel = recordingFileChannel;
                recordingFileChannel = nextSegmentFileChannel;
                nextSegmentFileChannel = null;
                nextSegmentFile = null;
                segmentOffset = 0;
                segmentBasePosition = nextSegmentBasePosition;

                if (!retiredSegmentFileChannel.compareAndSet(null, previousSegmentFileChannel))
                {
                    // the conductor has not closed the previous one yet
                    CloseHelper.close(previousSegmentFileChannel);
                }
            }
            else
            {
                CloseHelper.close(recordingFileChannel);
                segmentOffset = 0;
                segmentBasePosition = nextSegmentBasePosition;

                final File file = new File(archiveDir, Archive.segmentFileName(recordingId, segmentBasePosition));
                if (file.exists())
                {
                    throw new ArchiveException("segment file already exists: " + file);
                }

                openRecordingSegmentFile(file);
            }
        }
        finally
        {
            // a failed roll-over closes the writer, which has moved the state to CLOSED
            nextSegmentState.compareAndSet(NEXT_SEGMENT_ROLLING, NEXT_SEGMENT_IDLE);
        }
    }

    /**
     * Take the next segment file for a roll-over: wait while the conductor is creating it, which takes as long as the
     * recorder creating it would.
     *
     * @return the state taken: READY when the conductor prepared the next segment file.
     */
    private int acquireNextSegmentFile()
    {
        while (true)
        {
            final int state = nextSegmentState.get();
            if (NEXT_SEGMENT_PREPARING == state)
            {
                Thread.onSpinWait();
            }
            else if (NEXT_SEGMENT_READY == state || NEXT_SEGMENT_IDLE == state || NEXT_SEGMENT_SKIPPED == state)
            {
                if (nextSegmentState.compareAndSet(state, NEXT_SEGMENT_ROLLING))
                {
                    return state;
                }
            }
            else
            {
                throw new IllegalStateException("unexpected next segment state at roll-over: " + state);
            }
        }
    }

    /**
     * Stop the conductor preparing segment files, and delete a prepared one: the recording never reached it.
     */
    private void discardNextSegmentFile()
    {
        while (true)
        {
            final int state = nextSegmentState.get();
            if (NEXT_SEGMENT_PREPARING == state)
            {
                Thread.onSpinWait();
            }
            else if (NEXT_SEGMENT_CLOSED == state)
            {
                return;
            }
            else if (nextSegmentState.compareAndSet(state, NEXT_SEGMENT_CLOSED))
            {
                if (NEXT_SEGMENT_READY == state)
                {
                    final File file = nextSegmentFile;
                    CloseHelper.close(countedErrorHandler, nextSegmentFileChannel);
                    nextSegmentFileChannel = null;
                    nextSegmentFile = null;

                    if (!file.delete() && file.exists())
                    {
                        reportWarning("failed to delete unused next segment file: " + file);
                    }
                }

                return;
            }
        }
    }

    private void reportWarning(final String message)
    {
        if (null != countedErrorHandler)
        {
            countedErrorHandler.onError(new ArchiveEvent(message));
        }
    }

    private void checkErrorType(final IOException ex, final int writeLength)
    {
        boolean isLowStorageSpace = false;
        IOException suppressed = null;

        try
        {
            isLowStorageSpace = StorageSpaceException.isStorageSpaceError(ex) ||
                ctx.archiveFileStore().getUsableSpace() < writeLength;
        }
        catch (final IOException ex2)
        {
            suppressed = ex2;
        }

        final int errorCode = isLowStorageSpace ? ArchiveException.STORAGE_SPACE : ArchiveException.GENERIC;
        final ArchiveException error = new ArchiveException("java.io.IOException - " + ex.getMessage(), ex, errorCode);

        if (null != suppressed)
        {
            error.addSuppressed(suppressed);
        }

        throw error;
    }
}
