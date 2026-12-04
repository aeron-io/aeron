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
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import io.aeron.test.EventLogExtension;
import io.aeron.test.InterruptingTestCallback;
import io.aeron.test.SystemTestWatcher;
import io.aeron.test.Tests;
import io.aeron.test.driver.TestMediaDriver;
import org.agrona.CloseHelper;
import org.agrona.collections.MutableInteger;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.ThreadLocalRandom;

import static io.aeron.AeronCounters.SYSTEM_COUNTER_ID_FLOW_CONTROL_OVER_RUNS;
import static io.aeron.CommonContext.generateRandomDirName;
import static org.junit.jupiter.api.Assertions.assertEquals;

@ExtendWith({ InterruptingTestCallback.class, EventLogExtension.class })
public class NetworkPublicationFlowControlTrailingFramesTest
{
    @RegisterExtension
    final SystemTestWatcher systemTestWatcher = new SystemTestWatcher();

    private TestMediaDriver driver;
    private Aeron aeron;

    @BeforeEach
    void before()
    {
        driver = TestMediaDriver.launch(new MediaDriver.Context()
            .threadingMode(ThreadingMode.DEDICATED)
            .aeronDirectoryName(generateRandomDirName()), systemTestWatcher);

        aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(driver.aeronDirectoryName()));

        systemTestWatcher.dataCollector().add(driver.context().aeronDirectory());
    }

    @AfterEach
    void after()
    {
        CloseHelper.closeAll(aeron, driver);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void shouldReceiveAllFrames(final boolean reliable)
    {
        final String channel = "aeron:udp?endpoint=localhost:5050|term-length=64k|reliable=" + reliable;
        final int streamId = 43;
        final int msgLength = 500;
        final UnsafeBuffer data = new UnsafeBuffer(new byte[msgLength]);
        ThreadLocalRandom.current().nextBytes(data.byteArray());

        try (ExclusivePublication publication = aeron.addExclusivePublication(channel, streamId);
            Subscription subscription = aeron.addSubscription(channel, streamId))
        {
            Tests.awaitConnected(publication);
            Tests.awaitConnected(subscription);
            Tests.awaitAvailableWindow(publication);
            assertEquals(publication.termBufferLength() >> 1, publication.positionLimit());
            assertEquals(0, publication.position());

            int count = 0;
            final long availableWindow = publication.availableWindow();
            while (publication.position() < availableWindow)
            {
                if (publication.offer(data, 0, msgLength) < 0)
                {
                    Tests.yield();
                }
                else
                {
                    count++;
                }
            }

            final CountersReader countersReader = aeron.countersReader();
            final MutableInteger msgCount = new MutableInteger();
            final FragmentHandler fragmentHandler = (buffer, offset, length, header) ->
            {
                assertEquals(msgLength, length);
                msgCount.increment();
            };

            // receive what was sent thus far
            final Image image = subscription.imageBySessionId(publication.sessionId());
            while (image.position() < publication.position())
            {
                if (0 == image.poll(fragmentHandler, 100))
                {
                    Tests.yield();
                }
            }

            // wait for pub-lmt to advance
            Tests.await(() -> publication.positionLimit() > publication.termBufferLength());

            // publish more message to fill the available window
            final long endPosition = publication.position() + publication.availableWindow();
            while (publication.position() < endPosition)
            {
                if (publication.offer(data, 0, msgLength) < 0)
                {
                    Tests.yield();
                }
                else
                {
                    count++;
                }
            }

            while (image.position() < publication.position())
            {
                if (0 == image.poll(fragmentHandler, 100))
                {
                    Tests.yield();
                }
            }

            assertEquals(count, msgCount.intValue());
            assertEquals(0, countersReader.getCounterValue(SYSTEM_COUNTER_ID_FLOW_CONTROL_OVER_RUNS));
        }
    }
}
