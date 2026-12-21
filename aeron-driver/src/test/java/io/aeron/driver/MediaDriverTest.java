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
import io.aeron.CncFileDescriptor;
import io.aeron.Image;
import io.aeron.Publication;
import io.aeron.Subscription;
import io.aeron.driver.permissions.FilePermissions;
import io.aeron.driver.reports.LossReportUtil;
import io.aeron.driver.status.DutyCycleStallTracker;
import io.aeron.driver.status.SystemCounterDescriptor;
import io.aeron.test.InterruptAfter;
import io.aeron.test.InterruptingTestCallback;
import io.aeron.test.SystemTestWatcher;
import io.aeron.test.Tests;
import io.aeron.test.driver.TestMediaDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static io.aeron.driver.status.SystemCounterDescriptor.CONDUCTOR_CYCLE_TIME_THRESHOLD_EXCEEDED;
import static io.aeron.driver.status.SystemCounterDescriptor.CONDUCTOR_MAX_CYCLE_TIME;
import static io.aeron.driver.status.SystemCounterDescriptor.NAME_RESOLVER_MAX_TIME;
import static io.aeron.driver.status.SystemCounterDescriptor.NAME_RESOLVER_TIME_THRESHOLD_EXCEEDED;
import static io.aeron.driver.status.SystemCounterDescriptor.RECEIVER_CYCLE_TIME_THRESHOLD_EXCEEDED;
import static io.aeron.driver.status.SystemCounterDescriptor.RECEIVER_MAX_CYCLE_TIME;
import static io.aeron.driver.status.SystemCounterDescriptor.SENDER_CYCLE_TIME_THRESHOLD_EXCEEDED;
import static io.aeron.driver.status.SystemCounterDescriptor.SENDER_MAX_CYCLE_TIME;
import static io.aeron.test.driver.TestMediaDriver.shouldRunJavaMediaDriver;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@ExtendWith(InterruptingTestCallback.class)
class MediaDriverTest
{
    @RegisterExtension
    final SystemTestWatcher systemTestWatcher = new SystemTestWatcher();

    @Test
    void shouldPrintConfigOnStart()
    {
        final MediaDriver.Context context = new MediaDriver.Context()
            .threadingMode(ThreadingMode.SHARED)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true)
            .printConfigurationOnStart(true);

        final ByteArrayOutputStream os = new ByteArrayOutputStream();
        final PrintStream printStream = new PrintStream(os);
        final PrintStream out = System.out;
        System.setOut(printStream);

        try (MediaDriver mediaDriver = MediaDriver.launch(context))
        {
            assertTrue(mediaDriver.context().printConfigurationOnStart());
            assertThat(os.toString(), containsString("printConfigurationOnStart=true"));
        }
        finally
        {
            System.setOut(out);
        }
    }

    @ParameterizedTest
    @EnumSource(ThreadingMode.class)
    void shouldInitializeDutyCycleTrackersWhenNotSet(
        final ThreadingMode threadingMode, final @TempDir Path tempDir) throws IOException
    {
        final Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        final MediaDriver.Context context = new MediaDriver.Context()
            .aeronDirectoryName(aeronDir.toString())
            .threadingMode(threadingMode)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true)
            .conductorCycleThresholdNs(TimeUnit.SECONDS.toNanos(1))
            .senderCycleThresholdNs(TimeUnit.MILLISECONDS.toNanos(50))
            .receiverCycleThresholdNs(TimeUnit.MICROSECONDS.toNanos(3))
            .nameResolverThresholdNs(101010);

        assertNull(context.countersManager());
        assertNull(context.systemCounters());
        assertNull(context.conductorDutyCycleTracker());
        assertNull(context.senderDutyCycleTracker());
        assertNull(context.receiverDutyCycleTracker());
        assertNull(context.nameResolverTimeTracker());

        try
        {
            context.concludeFilePermissions();
            context.conclude();

            verifyStallTracker(
                context.conductorDutyCycleTracker(),
                CONDUCTOR_MAX_CYCLE_TIME,
                CONDUCTOR_CYCLE_TIME_THRESHOLD_EXCEEDED,
                context.conductorCycleThresholdNs(),
                ": " + threadingMode,
                ": threshold=1s " + threadingMode);
            verifyStallTracker(
                context.senderDutyCycleTracker(),
                SENDER_MAX_CYCLE_TIME,
                SENDER_CYCLE_TIME_THRESHOLD_EXCEEDED,
                context.senderCycleThresholdNs(),
                ": " + threadingMode,
                ": threshold=50ms " + threadingMode);
            verifyStallTracker(
                context.receiverDutyCycleTracker(),
                RECEIVER_MAX_CYCLE_TIME,
                RECEIVER_CYCLE_TIME_THRESHOLD_EXCEEDED,
                context.receiverCycleThresholdNs(),
                ": " + threadingMode,
                ": threshold=3us " + threadingMode);
            verifyStallTracker(
                context.nameResolverTimeTracker(),
                NAME_RESOLVER_MAX_TIME,
                NAME_RESOLVER_TIME_THRESHOLD_EXCEEDED,
                context.nameResolverThresholdNs(),
                NAME_RESOLVER_MAX_TIME.label(),
                ": threshold=101010ns");
        }
        finally
        {
            context.close();
        }
    }

    @Test
    void shouldUseProvidedDutyCycleTrackers(final @TempDir Path tempDir) throws IOException
    {
        final Path aeronDir = tempDir.resolve("aeron");
        Files.createDirectories(aeronDir);
        final DutyCycleTracker conductorDutyCycleTracker = new DutyCycleTracker();
        final DutyCycleTracker senderDutyCycleTracker = new DutyCycleTracker();
        final DutyCycleTracker receiverDutyCycleTracker = new DutyCycleTracker();
        final DutyCycleTracker nameResolverTimeTracker = new DutyCycleTracker();
        final MediaDriver.Context context = new MediaDriver.Context()
            .aeronDirectoryName(aeronDir.toString())
            .threadingMode(ThreadingMode.SHARED)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true)
            .conductorDutyCycleTracker(conductorDutyCycleTracker)
            .senderDutyCycleTracker(senderDutyCycleTracker)
            .receiverDutyCycleTracker(receiverDutyCycleTracker)
            .nameResolverTimeTracker(nameResolverTimeTracker);

        assertSame(conductorDutyCycleTracker, context.conductorDutyCycleTracker());
        assertSame(senderDutyCycleTracker, context.senderDutyCycleTracker());
        assertSame(receiverDutyCycleTracker, context.receiverDutyCycleTracker());
        assertSame(nameResolverTimeTracker, context.nameResolverTimeTracker());

        try
        {
            context.concludeFilePermissions();
            context.conclude();

            assertSame(conductorDutyCycleTracker, context.conductorDutyCycleTracker());
            assertSame(senderDutyCycleTracker, context.senderDutyCycleTracker());
            assertSame(receiverDutyCycleTracker, context.receiverDutyCycleTracker());
            assertSame(nameResolverTimeTracker, context.nameResolverTimeTracker());
        }
        finally
        {
            context.close();
        }
    }

    @Test
    @InterruptAfter(10)
    void shouldExecuteAsyncCommandsInOrder(final @TempDir Path tempDir)
    {
        final Path aeronDir = tempDir.resolve("aeron");
        final MediaDriver.Context context = new MediaDriver.Context()
            .aeronDirectoryName(aeronDir.toString())
            .threadingMode(ThreadingMode.DEDICATED);
        try (TestMediaDriver mediaDriver = TestMediaDriver.launch(context, systemTestWatcher))
        {
            systemTestWatcher.dataCollector().add(mediaDriver.context().aeronDirectory());
            try (Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir.toString())))
            {
                final String channel = "aeron:udp?endpoint=localhost:5050";
                final int streamId = 1111;
                final long pubId1 = aeron.asyncAddExclusivePublication(channel, streamId);
                aeron.asyncRemovePublication(pubId1);

                final long pubId2 = aeron.asyncAddExclusivePublication(channel, streamId);

                Tests.await(() -> null != aeron.getExclusivePublication(pubId2));

                assertNull(aeron.getExclusivePublication(pubId1));
                assertNotNull(aeron.getExclusivePublication(pubId2));
            }
        }
    }

    @Test
    void shouldSaveErrorLogAtSameLevelAsAeronDirectory(@TempDir final Path tempDir) throws IOException
    {
        assumeTrue(shouldRunJavaMediaDriver());

        final Path driverPath = tempDir.resolve("aeron-driver");

        final MediaDriver.Context context = new MediaDriver.Context()
            .dirDeleteOnStart(false)
            .aeronDirectoryName(driverPath.toString());

        try (TestMediaDriver mediaDriver = TestMediaDriver.launch(context, systemTestWatcher))
        {
            Objects.requireNonNull(mediaDriver);
            assertTrue(context.errorLog().record(new RuntimeException("error")));
        }

        final MediaDriver.Context context2 = new MediaDriver.Context()
            .dirDeleteOnStart(false)
            .aeronDirectoryName(driverPath.toString());

        try (TestMediaDriver mediaDriver = TestMediaDriver.launch(context2, systemTestWatcher);
             Stream<Path> filesInAeronDirectoryParent = Files.list(tempDir))
        {
            Objects.requireNonNull(mediaDriver);
            assertEquals(1, filesInAeronDirectoryParent
                .filter(path ->
                {
                    final String fileName = path.getFileName().toString();
                    return fileName.startsWith("aeron-driver-") && fileName.endsWith("-error.log");
                })
                .count());
        }
    }

    private Set<PosixFilePermission> adjustForUmask(final Set<PosixFilePermission> posixFilePermissions)
    {
        try
        {
            final Set<PosixFilePermission> posixFilePermissionsCopy = EnumSet.copyOf(posixFilePermissions);
            final Process process = new ProcessBuilder("/bin/sh", "-c", "umask").start();
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream())))
            {
                final int umaskOutput = Integer.parseInt(reader.readLine().trim(), 8);
                final Set<PosixFilePermission> umask = FilePermissions.translateToPermissions(umaskOutput);

                for (final PosixFilePermission permission : umask)
                {
                    posixFilePermissionsCopy.remove(permission);
                }
            }
            return posixFilePermissionsCopy;
        }
        catch (final IOException ioException)
        {
            return posixFilePermissions;
        }
    }

    @EnabledOnOs(value = {OS.LINUX, OS.MAC})
    @ParameterizedTest
    @CsvSource({
        "0777, 0666, rwxrwxrwx, rw-rw-rw-",
        "0770, 0660, rwxrwx---, rw-rw----",
        "0700, 0600, rwx------, rw-------"
    })
    void shouldVerifyFilePermissions(
        final int directoryPermissionMode,
        final int filePermissionMode,
        final String expectedDirectoryPosixFilePermissions,
        final String expectedFilePosixFilePermissions,
        @TempDir final Path tempDir) throws IOException
    {
        final Set<PosixFilePermission> expectedDirectoryPermissions =
            adjustForUmask(PosixFilePermissions.fromString(expectedDirectoryPosixFilePermissions));
        final Set<PosixFilePermission> expectedFilePermissions =
            adjustForUmask(PosixFilePermissions.fromString(expectedFilePosixFilePermissions));

        final Path driverPath = tempDir.resolve("aeron-driver");

        final MediaDriver.Context context = new MediaDriver.Context()
            .dirDeleteOnStart(false)
            .aeronDirectoryName(driverPath.toString())
            .directoryPermissionMode(directoryPermissionMode)
            .filePermissionMode(filePermissionMode);

        try (TestMediaDriver mediaDriver = TestMediaDriver.launch(context, systemTestWatcher))
        {
            final String networkChannel = "aeron:udp?endpoint=localhost:29371|sparse=true|term-length=64k";
            final String ipcChannel = "aeron:ipc?sparse=true|term-length=64k";
            final int stream = 7021;

            try (Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(mediaDriver.aeronDirectoryName()));
                 Publication networkPub = aeron.addExclusivePublication(networkChannel, stream);
                 Subscription networkSub = aeron.addSubscription(networkChannel, stream);
                 Publication ipcPub = aeron.addPublication(ipcChannel, stream);
                 Subscription ipcSub = aeron.addSubscription(ipcChannel, stream))
            {
                Tests.awaitConnected(networkPub);
                Tests.awaitConnected(networkSub);
                Tests.awaitConnected(ipcPub);
                Tests.awaitConnected(ipcSub);

                final Set<PosixFilePermission> aeronDirPermissions = Files.getPosixFilePermissions(driverPath);
                final Set<PosixFilePermission> publicationDirPermissions =
                    Files.getPosixFilePermissions(driverPath.resolve("publications"));
                final Set<PosixFilePermission> imagesDirPermissions =
                    Files.getPosixFilePermissions(driverPath.resolve("images"));
                assertEquals(expectedDirectoryPermissions, aeronDirPermissions);
                assertEquals(expectedDirectoryPermissions, publicationDirPermissions);
                assertEquals(expectedDirectoryPermissions, imagesDirPermissions);

                final Set<PosixFilePermission> cncPermissions =
                    Files.getPosixFilePermissions(driverPath.resolve(CncFileDescriptor.CNC_FILE));
                final Set<PosixFilePermission> lossReportPermissions =
                    Files.getPosixFilePermissions(driverPath.resolve(LossReportUtil.LOSS_REPORT_FILE_NAME));
                assertEquals(expectedFilePermissions, cncPermissions);
                assertEquals(expectedFilePermissions, lossReportPermissions);

                final Path networkPubLogbufferName = driverPath.resolve("publications")
                    .resolve(String.format("%d.logbuffer", networkPub.registrationId()));
                final Image image = networkSub.imageAtIndex(0);
                final Path networkSubLogbufferName = driverPath.resolve("images")
                    .resolve(String.format("%d.logbuffer", image.correlationId()));
                final Path ipcPubLogbufferName = driverPath.resolve("publications")
                    .resolve(String.format("%d.logbuffer", ipcPub.registrationId()));
                final Set<PosixFilePermission> networkPubLogbufferPermissions =
                    Files.getPosixFilePermissions(networkPubLogbufferName);
                final Set<PosixFilePermission> networkSubLogbufferPermissions =
                    Files.getPosixFilePermissions(networkSubLogbufferName);
                final Set<PosixFilePermission> ipcPubLogbufferPermissions =
                    Files.getPosixFilePermissions(ipcPubLogbufferName);
                assertEquals(expectedFilePermissions, networkPubLogbufferPermissions);
                assertEquals(expectedFilePermissions, networkSubLogbufferPermissions);
                assertEquals(expectedFilePermissions, ipcPubLogbufferPermissions);
            }
        }
    }

    private static void verifyStallTracker(
        final DutyCycleTracker dutyCycleTracker,
        final SystemCounterDescriptor maxCycleTimeCounter,
        final SystemCounterDescriptor cycleTimeThresholdExceededCounter,
        final long cycleTimeThresholdNs,
        final String maxCycleLabelSuffix,
        final String thresholdLabelSuffix)
    {
        final DutyCycleStallTracker stallTracker = assertInstanceOf(DutyCycleStallTracker.class, dutyCycleTracker);
        assertEquals(maxCycleTimeCounter.id(), stallTracker.maxCycleTime().id());
        assertEquals(cycleTimeThresholdExceededCounter.id(), stallTracker.cycleTimeThresholdExceededCount().id());
        assertEquals(cycleTimeThresholdNs, stallTracker.cycleTimeThresholdNs());
        assertThat(stallTracker.maxCycleTime().label(), endsWith(maxCycleLabelSuffix));
        assertThat(stallTracker.cycleTimeThresholdExceededCount().label(), endsWith(thresholdLabelSuffix));
    }
}
