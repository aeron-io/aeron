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

import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.client.PersistentSubscription;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.cpu.topology.AffinityRegistry;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.FragmentHandler;
import io.aeron.logbuffer.Header;
import io.aeron.test.InterruptAfter;
import io.aeron.test.InterruptingTestCallback;
import io.aeron.test.Tests;
import io.aeron.test.cluster.StubClusteredService;
import org.agrona.CloseHelper;
import org.agrona.DirectBuffer;
import org.agrona.collections.MutableInteger;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static io.aeron.CommonContext.AERON_DIR_PROP_NAME;
import static io.aeron.driver.Configuration.DIR_DELETE_ON_START_PROP_NAME;
import static io.aeron.driver.Configuration.IPC_MTU_LENGTH_PROP_NAME;
import static io.aeron.driver.Configuration.IPC_TERM_BUFFER_LENGTH_PROP_NAME;
import static io.aeron.driver.Configuration.THREADING_MODE_PROP_NAME;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * Two fully isolated Aeron stacks configured from two {@link Properties} instances in a single JVM, with no
 * system properties involved. This is the scenario system property based configuration cannot express.
 */
@ExtendWith(InterruptingTestCallback.class)
class MultiStackPropertiesTest
{
    private static final int STREAM_ID = 1001;
    private static final String CHANNEL = "aeron:ipc";
    private static final String EVENT_LOGGING_PREFIX = "aeron.event.";
    private static final String RECORDED_CHANNEL = "aeron:ipc?term-length=64k";
    private static final int RECORDED_STREAM_ID = 2001;

    private MediaDriver driverA;
    private MediaDriver driverB;
    private Aeron clientA;
    private Aeron clientB;

    @AfterEach
    void tearDown()
    {
        CloseHelper.quietCloseAll(clientA, clientB, driverA, driverB);
    }

    @Test
    @InterruptAfter(20)
    void twoStacksConfiguredFromPropertiesAreIsolated(@TempDir final Path dirA, @TempDir final Path dirB)
    {
        final Properties propertiesA = stackProperties(dirA, "64k", "2k", "stack-a");
        final Properties propertiesB = stackProperties(dirB, "128k", "4k", "stack-b");

        driverA = MediaDriver.launch(new MediaDriver.Context(propertiesA));
        driverB = MediaDriver.launch(new MediaDriver.Context(propertiesB));

        assertEquals(dirA.toString(), driverA.context().aeronDirectoryName());
        assertEquals(dirB.toString(), driverB.context().aeronDirectoryName());
        assertEquals(64 * 1024, driverA.context().ipcTermBufferLength());
        assertEquals(128 * 1024, driverB.context().ipcTermBufferLength());
        assertEquals(2 * 1024, driverA.context().ipcMtuLength());
        assertEquals(4 * 1024, driverB.context().ipcMtuLength());
        assertNotEquals(driverA.context().aeronDirectory(), driverB.context().aeronDirectory());

        clientA = Aeron.connect(new Aeron.Context(propertiesA));
        clientB = Aeron.connect(new Aeron.Context(propertiesB));

        assertEquals("stack-a", clientA.context().clientName());
        assertEquals("stack-b", clientB.context().clientName());
        assertEquals(dirA.toString(), clientA.context().aeronDirectoryName());
        assertEquals(dirB.toString(), clientB.context().aeronDirectoryName());

        assertEquals("message-a", roundTrip(clientA, "message-a"));
        assertEquals("message-b", roundTrip(clientB, "message-b"));

        assertNull(System.getProperty(AERON_DIR_PROP_NAME));
        assertNull(System.getProperty(IPC_TERM_BUFFER_LENGTH_PROP_NAME));
    }

    @Test
    @InterruptAfter(60)
    void aStackCreatedFromPropertiesReadsNoSettingFromSystemProperties(@TempDir final Path tempDir)
    {
        final Properties properties = new Properties();
        properties.setProperty(AERON_DIR_PROP_NAME, tempDir.resolve("aeron").toString());

        final Properties systemProperties = System.getProperties();
        final RecordingProperties recordingProperties = new RecordingProperties(systemProperties);
        final List<AutoCloseable> closeables = new ArrayList<>();
        System.setProperties(recordingProperties);
        try
        {
            runStack(properties, tempDir.toFile(), closeables);
        }
        finally
        {
            try
            {
                Collections.reverse(closeables);
                CloseHelper.closeAll(closeables);
            }
            finally
            {
                System.setProperties(systemProperties);
            }
        }

        assertEquals(Map.of(), recordingProperties.unexpectedReads(), "read from the system properties");
    }

    private static Properties stackProperties(
        final Path aeronDir, final String termLength, final String mtuLength, final String clientName)
    {
        final Properties properties = new Properties();
        properties.setProperty(AERON_DIR_PROP_NAME, aeronDir.toString());
        properties.setProperty(DIR_DELETE_ON_START_PROP_NAME, "true");
        properties.setProperty(THREADING_MODE_PROP_NAME, ThreadingMode.SHARED.name());
        properties.setProperty(IPC_TERM_BUFFER_LENGTH_PROP_NAME, termLength);
        properties.setProperty(IPC_MTU_LENGTH_PROP_NAME, mtuLength);
        properties.setProperty(Aeron.Configuration.CLIENT_NAME_PROP_NAME, clientName);

        return properties;
    }

    private static String roundTrip(final Aeron aeron, final String message)
    {
        try (Subscription subscription = aeron.addSubscription(CHANNEL, STREAM_ID);
            Publication publication = aeron.addPublication(CHANNEL, STREAM_ID))
        {
            Tests.awaitConnected(publication);

            final UnsafeBuffer buffer = new UnsafeBuffer(message.getBytes(US_ASCII));
            while (publication.offer(buffer, 0, buffer.capacity()) < 0)
            {
                Tests.yield();
            }

            final AtomicReference<String> received = new AtomicReference<>();
            final FragmentHandler handler =
                (buf, offset, length, header) -> received.set(buf.getStringWithoutLengthAscii(offset, length));

            while (null == received.get())
            {
                if (0 == subscription.poll(handler, 1))
                {
                    Tests.yield();
                }
            }

            return received.get();
        }
    }

    private static void runStack(final Properties properties, final File dir, final List<AutoCloseable> closeables)
    {
        closeables.add(MediaDriver.launch(new MediaDriver.Context(properties)
            .threadingMode(ThreadingMode.SHARED)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true)));

        closeables.add(Archive.launch(new Archive.Context(properties)
            .threadingMode(ArchiveThreadingMode.SHARED)
            .archiveDir(new File(dir, "archive"))
            .deleteArchiveOnStart(true)
            .controlChannel("aeron:udp?endpoint=localhost:8010")
            .replicationChannel("aeron:udp?endpoint=localhost:0")
            .recordingEventsEnabled(false)));

        final AeronArchive archive = AeronArchive.connect(new AeronArchive.Context(properties)
            .controlRequestChannel("aeron:ipc")
            .controlResponseChannel("aeron:ipc"));
        closeables.add(archive);
        final long recordingId = recordMessage(archive);

        closeables.add(Aeron.connect(new Aeron.Context(properties)));
        replayRecording(properties, recordingId, closeables);

        final ConsensusModule.Context consensusModuleContext = new ConsensusModule.Context(properties)
            .clusterMembers("0,localhost:20000,localhost:20001,localhost:20002,localhost:0,localhost:8010")
            .clusterDir(new File(dir, "cluster"))
            .deleteDirOnStart(true)
            .logChannel("aeron:ipc?term-length=64k")
            .ingressChannel("aeron:udp?endpoint=localhost:9020")
            .replicationChannel("aeron:udp?endpoint=localhost:0");
        closeables.add(ConsensusModule.launch(consensusModuleContext));

        closeables.add(ClusteredServiceContainer.launch(new ClusteredServiceContainer.Context(properties)
            .clusteredService(new EchoService())
            .clusterDir(consensusModuleContext.clusterDir())));

        final AtomicReference<String> egress = new AtomicReference<>();
        final AeronCluster cluster = AeronCluster.connect(new AeronCluster.Context(properties)
            .egressListener((clusterSessionId, timestamp, buffer, offset, length, header) ->
                egress.set(buffer.getStringWithoutLengthAscii(offset, length)))
            .ingressChannel("aeron:udp?endpoint=localhost:9020")
            .egressChannel("aeron:udp?endpoint=localhost:0"));
        closeables.add(cluster);
        echo(cluster, egress);
    }

    private static long recordMessage(final AeronArchive archive)
    {
        try (Publication publication = archive.addRecordedPublication(RECORDED_CHANNEL, RECORDED_STREAM_ID))
        {
            final UnsafeBuffer buffer = new UnsafeBuffer("recorded".getBytes(US_ASCII));
            while (publication.offer(buffer, 0, buffer.capacity()) < 0)
            {
                Tests.yield();
            }

            long recordingId;
            while (Aeron.NULL_VALUE == (recordingId = archive.findLastMatchingRecording(
                0, "aeron:ipc", RECORDED_STREAM_ID, publication.sessionId())))
            {
                Tests.yield();
            }

            while (archive.getRecordingPosition(recordingId) < publication.position())
            {
                Tests.yield();
            }

            archive.stopRecording(publication);

            return recordingId;
        }
    }

    private static void replayRecording(
        final Properties properties, final long recordingId, final List<AutoCloseable> closeables)
    {
        final PersistentSubscription subscription = PersistentSubscription.create(
            new PersistentSubscription.Context(properties)
                .recordingId(recordingId)
                .startPosition(0)
                .liveChannel(RECORDED_CHANNEL)
                .liveStreamId(RECORDED_STREAM_ID)
                .replayChannel("aeron:ipc")
                .replayStreamId(RECORDED_STREAM_ID + 1)
                .aeronArchiveContext(new AeronArchive.Context(properties)
                    .controlRequestChannel("aeron:ipc")
                    .controlResponseChannel("aeron:ipc")));
        closeables.add(subscription);

        final MutableInteger fragments = new MutableInteger();
        while (0 == fragments.get())
        {
            assertFalse(subscription.hasFailed());
            if (0 == subscription.poll((buffer, offset, length, header) -> fragments.increment(), 10))
            {
                Tests.yield();
            }
        }
    }

    private static void echo(final AeronCluster cluster, final AtomicReference<String> egress)
    {
        final UnsafeBuffer buffer = new UnsafeBuffer("echo".getBytes(US_ASCII));
        while (cluster.offer(buffer, 0, buffer.capacity()) < 0)
        {
            cluster.pollEgress();
            Tests.yield();
        }

        while (null == egress.get())
        {
            if (0 == cluster.pollEgress())
            {
                Tests.yield();
            }
        }
    }

    static final class EchoService extends StubClusteredService
    {
        @Override
        public void onSessionMessage(
            final ClientSession session,
            final long timestamp,
            final DirectBuffer buffer,
            final int offset,
            final int length,
            final Header header)
        {
            echoMessage(session, buffer, offset, length);
        }
    }

    static final class RecordingProperties extends Properties
    {
        private static final long serialVersionUID = 1L;

        private final transient Map<String, Set<String>> unexpectedReads = new ConcurrentSkipListMap<>();

        RecordingProperties(final Properties source)
        {
            for (final String name : source.stringPropertyNames())
            {
                super.setProperty(name, source.getProperty(name));
            }
        }

        Map<String, Set<String>> unexpectedReads()
        {
            return unexpectedReads;
        }

        @Override
        public String getProperty(final String key)
        {
            if (key.startsWith("aeron.") && !key.startsWith(EVENT_LOGGING_PREFIX))
            {
                final List<StackWalker.StackFrame> readers = aeronFrames();
                if (!readers.isEmpty() &&
                    readers.stream().noneMatch((frame) -> "<clinit>".equals(frame.getMethodName())) &&
                    !isAffinityRegistryWarningStream(key, readers))
                {
                    unexpectedReads.computeIfAbsent(key, (k) -> new ConcurrentSkipListSet<>()).add(describe(readers));
                }
            }

            return super.getProperty(key);
        }

        @Override
        public String getProperty(final String key, final String defaultValue)
        {
            final String value = getProperty(key);

            return null == value ? defaultValue : value;
        }

        @Override
        public synchronized RecordingProperties clone()
        {
            return (RecordingProperties)super.clone();
        }

        private static boolean isAffinityRegistryWarningStream(
            final String key, final List<StackWalker.StackFrame> readers)
        {
            return CommonContext.FALLBACK_LOGGER_PROP_NAME.equals(key) &&
                readers.stream().anyMatch((frame) -> AffinityRegistry.class.getName().equals(frame.getClassName()));
        }

        private static List<StackWalker.StackFrame> aeronFrames()
        {
            return StackWalker.getInstance().walk((frames) -> frames
                .filter((frame) -> isAeronCode(frame.getClassName()))
                .collect(Collectors.toList()));
        }

        private static boolean isAeronCode(final String className)
        {
            return className.startsWith("io.aeron.") &&
                !className.startsWith("io.aeron.test.") &&
                !className.startsWith(MultiStackPropertiesTest.class.getName()) &&
                !className.equals(PropertiesUtil.class.getName());
        }

        private static String describe(final List<StackWalker.StackFrame> frames)
        {
            return frames.stream()
                .limit(3)
                .map((frame) -> frame.getClassName().substring(frame.getClassName().lastIndexOf('.') + 1) + "." +
                    frame.getMethodName())
                .collect(Collectors.joining(" <- "));
        }
    }
}
