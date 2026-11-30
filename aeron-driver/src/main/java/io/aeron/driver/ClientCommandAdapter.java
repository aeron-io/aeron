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

import io.aeron.ErrorCode;
import io.aeron.command.CorrelatedMessageFlyweight;
import io.aeron.command.CounterMessageFlyweight;
import io.aeron.command.DestinationByIdMessageFlyweight;
import io.aeron.command.DestinationMessageFlyweight;
import io.aeron.command.GetNextAvailableSessionIdMessageFlyweight;
import io.aeron.command.PublicationMessageFlyweight;
import io.aeron.command.RejectImageFlyweight;
import io.aeron.command.RemoveCounterFlyweight;
import io.aeron.command.RemovePublicationFlyweight;
import io.aeron.command.RemoveSubscriptionFlyweight;
import io.aeron.command.StaticCounterMessageFlyweight;
import io.aeron.command.SubscriptionMessageFlyweight;
import io.aeron.command.TerminateDriverFlyweight;
import io.aeron.driver.logging.DriverTracing;
import io.aeron.exceptions.ControlProtocolException;
import io.aeron.exceptions.StorageSpaceException;
import org.agrona.ErrorHandler;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.ControlledMessageHandler;
import org.agrona.concurrent.ringbuffer.RingBuffer;

import static io.aeron.ChannelUri.SPY_QUALIFIER;
import static io.aeron.CommonContext.IPC_CHANNEL;
import static io.aeron.ErrorCode.GENERIC_ERROR;
import static io.aeron.ErrorCode.STORAGE_SPACE;
import static io.aeron.command.ControlProtocolEvents.ADD_COUNTER;
import static io.aeron.command.ControlProtocolEvents.ADD_DESTINATION;
import static io.aeron.command.ControlProtocolEvents.ADD_EXCLUSIVE_PUBLICATION;
import static io.aeron.command.ControlProtocolEvents.ADD_EXCLUSIVE_PUBLICATION_NO_BUFFER_CLEANUP;
import static io.aeron.command.ControlProtocolEvents.ADD_PUBLICATION;
import static io.aeron.command.ControlProtocolEvents.ADD_RCV_DESTINATION;
import static io.aeron.command.ControlProtocolEvents.ADD_STATIC_COUNTER;
import static io.aeron.command.ControlProtocolEvents.ADD_SUBSCRIPTION;
import static io.aeron.command.ControlProtocolEvents.CLIENT_CLOSE;
import static io.aeron.command.ControlProtocolEvents.CLIENT_KEEPALIVE;
import static io.aeron.command.ControlProtocolEvents.GET_NEXT_AVAILABLE_SESSION_ID;
import static io.aeron.command.ControlProtocolEvents.REJECT_IMAGE;
import static io.aeron.command.ControlProtocolEvents.REMOVE_COUNTER;
import static io.aeron.command.ControlProtocolEvents.REMOVE_DESTINATION;
import static io.aeron.command.ControlProtocolEvents.REMOVE_DESTINATION_BY_ID;
import static io.aeron.command.ControlProtocolEvents.REMOVE_PUBLICATION;
import static io.aeron.command.ControlProtocolEvents.REMOVE_RCV_DESTINATION;
import static io.aeron.command.ControlProtocolEvents.REMOVE_SUBSCRIPTION;
import static io.aeron.command.ControlProtocolEvents.TERMINATE_DRIVER;

/**
 * Receives commands from Aeron clients and dispatches them to the {@link DriverConductor} for processing.
 */
final class ClientCommandAdapter implements ControlledMessageHandler
{
    private final PublicationMessageFlyweight publicationMsgFlyweight = new PublicationMessageFlyweight();
    private final SubscriptionMessageFlyweight subscriptionMsgFlyweight = new SubscriptionMessageFlyweight();
    private final CorrelatedMessageFlyweight correlatedMsgFlyweight = new CorrelatedMessageFlyweight();
    private final RemoveCounterFlyweight removeCounterFlyweight = new RemoveCounterFlyweight();
    private final RemovePublicationFlyweight removePublicationFlyweight = new RemovePublicationFlyweight();
    private final RemoveSubscriptionFlyweight removeSubscriptionFlyweight = new RemoveSubscriptionFlyweight();
    private final DestinationMessageFlyweight destinationMsgFlyweight = new DestinationMessageFlyweight();
    private final CounterMessageFlyweight counterMsgFlyweight = new CounterMessageFlyweight();
    private final StaticCounterMessageFlyweight staticCounterMessageFlyweight = new StaticCounterMessageFlyweight();
    private final TerminateDriverFlyweight terminateDriverFlyweight = new TerminateDriverFlyweight();
    private final RejectImageFlyweight rejectImageFlyweight = new RejectImageFlyweight();
    private final DestinationByIdMessageFlyweight destinationByIdMessageFlyweight =
        new DestinationByIdMessageFlyweight();
    private final GetNextAvailableSessionIdMessageFlyweight getNextAvailableSessionIdMessageFlyweight =
        new GetNextAvailableSessionIdMessageFlyweight();
    private final DriverConductor conductor;
    private final RingBuffer toDriverCommands;
    private final ClientProxy clientProxy;
    private final ErrorHandler errorHandler;

    ClientCommandAdapter(
        final ErrorHandler errorHandler,
        final RingBuffer toDriverCommands,
        final ClientProxy clientProxy,
        final DriverConductor driverConductor)
    {
        this.errorHandler = errorHandler;
        this.toDriverCommands = toDriverCommands;
        this.clientProxy = clientProxy;
        this.conductor = driverConductor;
    }

    int receive()
    {
        return toDriverCommands.controlledRead(this, Configuration.COMMAND_DRAIN_LIMIT);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    @SuppressWarnings("MethodLength")
    public ControlledMessageHandler.Action onMessage(
        final int msgTypeId, final MutableDirectBuffer buffer, final int index, final int length)
    {
        DriverTracing.traceCmd(msgTypeId, buffer, index, length);

        long correlationId = 0;

        if (conductor.notAcceptingClientCommands())
        {
            return Action.ABORT;
        }

        try
        {
            switch (msgTypeId)
            {
                case ADD_PUBLICATION:
                {
                    publicationMsgFlyweight.wrap(buffer, index);
                    publicationMsgFlyweight.validateLength(msgTypeId, length);

                    correlationId = publicationMsgFlyweight.correlationId();
                    addPublication(correlationId, false, false);
                    break;
                }

                case REMOVE_PUBLICATION:
                {
                    removePublicationFlyweight.wrap(buffer, index);

                    correlationId = removePublicationFlyweight.correlationId();
                    conductor.onRemovePublication(
                        removePublicationFlyweight.registrationId(),
                        correlationId,
                        removePublicationFlyweight.revoke(length));
                    break;
                }

                case ADD_EXCLUSIVE_PUBLICATION:
                {
                    publicationMsgFlyweight.wrap(buffer, index);
                    publicationMsgFlyweight.validateLength(msgTypeId, length);

                    correlationId = publicationMsgFlyweight.correlationId();
                    addPublication(correlationId, true, false);
                    break;
                }

                case ADD_SUBSCRIPTION:
                {
                    subscriptionMsgFlyweight.wrap(buffer, index);
                    subscriptionMsgFlyweight.validateLength(msgTypeId, length);

                    correlationId = subscriptionMsgFlyweight.correlationId();
                    final long clientId = subscriptionMsgFlyweight.clientId();
                    final int streamId = subscriptionMsgFlyweight.streamId();
                    final String channel = subscriptionMsgFlyweight.channel();

                    if (channel.startsWith(IPC_CHANNEL))
                    {
                        conductor.onAddIpcSubscription(channel, streamId, correlationId, clientId);
                    }
                    else if (channel.startsWith(SPY_QUALIFIER))
                    {
                        conductor.onAddSpySubscription(channel, streamId, correlationId, clientId);
                    }
                    else
                    {
                        conductor.onAddNetworkSubscription(channel, streamId, correlationId, clientId);
                    }
                    break;
                }

                case REMOVE_SUBSCRIPTION:
                {
                    removeSubscriptionFlyweight.wrap(buffer, index);
                    removeSubscriptionFlyweight.validateLength(msgTypeId, length);

                    correlationId = removeSubscriptionFlyweight.correlationId();
                    conductor.onRemoveSubscription(removeSubscriptionFlyweight.registrationId(), correlationId);
                    break;
                }

                case ADD_DESTINATION:
                {
                    destinationMsgFlyweight.wrap(buffer, index);
                    destinationMsgFlyweight.validateLength(msgTypeId, length);

                    correlationId = destinationMsgFlyweight.correlationId();
                    final long channelRegistrationId = destinationMsgFlyweight.registrationCorrelationId();
                    final String channel = destinationMsgFlyweight.channel();

                    conductor.onAddSendDestination(channelRegistrationId, channel, correlationId);
                    break;
                }

                case REMOVE_DESTINATION:
                {
                    destinationMsgFlyweight.wrap(buffer, index);
                    destinationMsgFlyweight.validateLength(msgTypeId, length);

                    correlationId = destinationMsgFlyweight.correlationId();
                    final long channelRegistrationId = destinationMsgFlyweight.registrationCorrelationId();
                    final String channel = destinationMsgFlyweight.channel();

                    conductor.onRemoveSendDestination(channelRegistrationId, channel, correlationId);
                    break;
                }

                case CLIENT_KEEPALIVE:
                {
                    correlatedMsgFlyweight.wrap(buffer, index);
                    correlatedMsgFlyweight.validateLength(msgTypeId, length);

                    conductor.onClientKeepalive(correlatedMsgFlyweight.clientId());
                    break;
                }

                case ADD_COUNTER:
                {
                    counterMsgFlyweight.wrap(buffer, index);
                    counterMsgFlyweight.validateLength(msgTypeId, length);

                    correlationId = counterMsgFlyweight.correlationId();
                    final long clientId = counterMsgFlyweight.clientId();
                    conductor.onAddCounter(
                        counterMsgFlyweight.typeId(),
                        buffer,
                        index + counterMsgFlyweight.keyBufferOffset(),
                        counterMsgFlyweight.keyBufferLength(),
                        buffer,
                        index + counterMsgFlyweight.labelBufferOffset(),
                        counterMsgFlyweight.labelBufferLength(),
                        correlationId,
                        clientId);
                    break;
                }

                case REMOVE_COUNTER:
                {
                    removeCounterFlyweight.wrap(buffer, index);
                    removeCounterFlyweight.validateLength(msgTypeId, length);

                    correlationId = removeCounterFlyweight.correlationId();
                    conductor.onRemoveCounter(removeCounterFlyweight.registrationId(), correlationId);
                    break;
                }

                case CLIENT_CLOSE:
                {
                    correlatedMsgFlyweight.wrap(buffer, index);
                    correlatedMsgFlyweight.validateLength(msgTypeId, length);

                    conductor.onClientClose(correlatedMsgFlyweight.clientId());
                    break;
                }

                case ADD_RCV_DESTINATION:
                {
                    destinationMsgFlyweight.wrap(buffer, index);
                    destinationMsgFlyweight.validateLength(msgTypeId, length);

                    correlationId = destinationMsgFlyweight.correlationId();
                    final long channelRegistrationId = destinationMsgFlyweight.registrationCorrelationId();
                    final String channel = destinationMsgFlyweight.channel();

                    conductor.onAddRcvDestination(channelRegistrationId, channel, correlationId);
                    break;
                }

                case REMOVE_RCV_DESTINATION:
                {
                    destinationMsgFlyweight.wrap(buffer, index);
                    destinationMsgFlyweight.validateLength(msgTypeId, length);

                    correlationId = destinationMsgFlyweight.correlationId();
                    final long channelRegistrationId = destinationMsgFlyweight.registrationCorrelationId();
                    final String channel = destinationMsgFlyweight.channel();

                    conductor.onRemoveRcvDestination(channelRegistrationId, channel, correlationId);
                    break;
                }

                case TERMINATE_DRIVER:
                {
                    terminateDriverFlyweight.wrap(buffer, index);
                    terminateDriverFlyweight.validateLength(msgTypeId, length);

                    conductor.onTerminateDriver(
                        buffer,
                        terminateDriverFlyweight.tokenBufferOffset(),
                        terminateDriverFlyweight.tokenBufferLength());
                    break;
                }

                case ADD_STATIC_COUNTER:
                {
                    staticCounterMessageFlyweight.wrap(buffer, index);
                    staticCounterMessageFlyweight.validateLength(msgTypeId, length);

                    correlationId = staticCounterMessageFlyweight.correlationId();
                    final long clientId = staticCounterMessageFlyweight.clientId();
                    conductor.onAddStaticCounter(
                        staticCounterMessageFlyweight.typeId(),
                        buffer,
                        index + staticCounterMessageFlyweight.keyBufferOffset(),
                        staticCounterMessageFlyweight.keyBufferLength(),
                        buffer,
                        index + staticCounterMessageFlyweight.labelBufferOffset(),
                        staticCounterMessageFlyweight.labelBufferLength(),
                        staticCounterMessageFlyweight.registrationId(),
                        correlationId,
                        clientId);
                    break;
                }

                case REJECT_IMAGE:
                {
                    rejectImageFlyweight.wrap(buffer, index);
                    rejectImageFlyweight.validateLength(msgTypeId, length);
                    correlationId = rejectImageFlyweight.correlationId();

                    conductor.onRejectImage(
                        correlationId,
                        rejectImageFlyweight.imageCorrelationId(),
                        rejectImageFlyweight.position(),
                        rejectImageFlyweight.reason());
                    break;
                }

                case REMOVE_DESTINATION_BY_ID:
                {
                    destinationByIdMessageFlyweight.wrap(buffer, index);
                    destinationByIdMessageFlyweight.validateLength(msgTypeId, length);

                    correlationId = destinationByIdMessageFlyweight.correlationId();
                    conductor.onRemoveSendDestination(
                        destinationByIdMessageFlyweight.resourceRegistrationId(),
                        destinationByIdMessageFlyweight.destinationRegistrationId(),
                        correlationId);

                    break;
                }

                case GET_NEXT_AVAILABLE_SESSION_ID:
                {
                    getNextAvailableSessionIdMessageFlyweight.wrap(buffer, index);
                    getNextAvailableSessionIdMessageFlyweight.validateLength(msgTypeId, length);

                    correlationId = getNextAvailableSessionIdMessageFlyweight.correlationId();
                    conductor.onNextAvailableSessionId(
                        correlationId, getNextAvailableSessionIdMessageFlyweight.streamId());

                    break;
                }

                case ADD_EXCLUSIVE_PUBLICATION_NO_BUFFER_CLEANUP:
                {
                    publicationMsgFlyweight.wrap(buffer, index);
                    publicationMsgFlyweight.validateLength(msgTypeId, length);

                    correlationId = publicationMsgFlyweight.correlationId();
                    addPublication(correlationId, true, true);
                    break;
                }

                default:
                {
                    final ControlProtocolException ex = new ControlProtocolException(
                        ErrorCode.UNKNOWN_COMMAND_TYPE_ID, "command typeId=" + msgTypeId);

                    onError(correlationId, ex);
                }
            }
        }
        catch (final Exception ex)
        {
            onError(correlationId, ex);
        }

        return Action.CONTINUE;
    }

    private void addPublication(final long correlationId, final boolean isExclusive, final boolean noBufferCleanup)
    {
        final long clientId = publicationMsgFlyweight.clientId();
        final int streamId = publicationMsgFlyweight.streamId();
        final String channel = publicationMsgFlyweight.channel();

        if (channel.startsWith(IPC_CHANNEL))
        {
            conductor.onAddIpcPublication(channel, streamId, correlationId, clientId, isExclusive, noBufferCleanup);
        }
        else
        {
            conductor.onAddNetworkPublication(
                channel, streamId, correlationId, clientId, isExclusive, noBufferCleanup);
        }
    }

    void onError(final long correlationId, final Exception error)
    {
        if (error instanceof ControlProtocolException cpe)
        {
            if (ErrorCode.RESOURCE_TEMPORARILY_UNAVAILABLE != cpe.errorCode())
            {
                errorHandler.onError(error);
            }
            clientProxy.onError(correlationId, cpe.errorCode(), error.getMessage());
        }
        else
        {
            errorHandler.onError(error);
            if (StorageSpaceException.isStorageSpaceError(error))
            {
                clientProxy.onError(correlationId, STORAGE_SPACE, error.getMessage());
            }
            else
            {
                final String errorMessage = error.getClass().getName() + " : " + error.getMessage();
                clientProxy.onError(correlationId, GENERIC_ERROR, errorMessage);
            }
        }
    }
}
