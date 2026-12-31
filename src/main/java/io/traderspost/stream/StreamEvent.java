package io.traderspost.stream;

import io.traderspost.model.Order;
import io.traderspost.model.Quote;
import io.traderspost.model.StreamChannel;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Something a stream tells your program: a message of the API (a quote, a bar, an order, a position, a snapshot, an app event, a status...) or something
 * the client itself tells ({@link Reconnecting}, {@link Ended}). Check {@link #getType()} or use {@code instanceof}:
 *
 * <pre>{@code
 * for (StreamEvent event : stream) {
 *     if (event instanceof StreamEvent.QuoteUpdate) {
 *         System.out.println(((StreamEvent.QuoteUpdate) event).getQuote().getSymbol());
 *     }
 * }
 * }</pre>
 *
 * <p>A message of a type this version of the SDK does not know arrives as {@link Unknown} with its raw JSON, never as a failure, and
 * fields it does not know are ignored. Decimals are strings, as everywhere in the API. {@link #getRaw()} is the JSON of the message.
 *
 * <p><b>What is never null.</b> A message that lacks a field the protocol guarantees for its type is not delivered as that type: it
 * arrives as {@link Unknown} with its raw JSON, so the accessors below that say "never null" can be used without a check.
 * <ul>
 * <li>{@link Hello}: session id and expiry.</li>
 * <li>Every {@link DataMessage}: subscriptions, context and channel (an {@link AccessChanged} is about the whole connection: its subscriptions are empty, and
 * its context and channel are null); {@link DataMessage#getOccurredAt()} is null when the source gives no time,
 * and {@link DataMessage#getEvent()} is null when it does not name what happened. {@link QuoteUpdate}: the quote. {@link BarUpdate}: the bar; only its volume
 * may be null. {@link OrderUpdate}: context (a connection account), sequence number, event and a non-empty order;
 * {@link OrderUpdate#getFill()} may be null. {@link PositionUpdate}: context (a connection account) and the position with its symbol, side and
 * quantity; its asset class and average entry price may be null. {@link AppEvent}: context (your TradersPost account), event, event id and data; of its signal, trade and
 * analytics only the one its type names is not null. {@link Snapshot}: context (a connection account), sequence, time, reason, chunk
 * numbers and both lists (one of them empty, never null). {@link Status}: state; the reason is null while it is open and when none is known.
 * {@link AccessChanged}: both lists.</li>
 * <li>{@link ErrorMessage}: code and message, the id is null when no command caused it. {@link Goodbye}: the reason; the delay is null
 * when none was asked for.</li>
 * <li>{@link Acknowledgement}: the type; the id, subscription id and expiry depend on the type and are null when the server sends none.</li>
 * <li>Of every event, {@link #getEndpoint()} and {@link #getType()} are never null; {@link #getTs()} is null when the server omits
 * it and for events the client makes; {@link #getRaw()} is null only for those.</li>
 * <li>{@link Unknown}: only those. Each part of its envelope is null when the message does not have it.</li>
 * </ul>
 * Fields of the models ({@code Order}, {@code Quote}) are nullable exactly as in REST: see the API reference.
 */
public abstract class StreamEvent {
    private final StreamEndpoint endpoint;
    private final StreamMessageType type;
    private final String raw;
    private final OffsetDateTime ts;

    StreamEvent(StreamEndpoint endpoint, StreamMessageType type, String raw, OffsetDateTime ts) {
        this.endpoint = endpoint;
        this.type = type;
        this.raw = raw;
        this.ts = ts;
    }

    /**
     * The endpoint (socket) the event came on.
     *
     * @return the endpoint
     */
    public StreamEndpoint getEndpoint() {
        return endpoint;
    }

    /**
     * The type of the message; for an {@link Unknown} the text the server sent.
     *
     * @return the type
     */
    public StreamMessageType getType() {
        return type;
    }

    /**
     * The JSON of the message as it arrived (null for an event the client made).
     *
     * @return the JSON
     */
    public String getRaw() {
        return raw;
    }

    /**
     * When the server sent the message (null when it does not say, and for an event the client made).
     *
     * @return the time
     */
    public OffsetDateTime getTs() {
        return ts;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "(" + endpoint.getName() + ", " + type + ")";
    }

    /** The first message of a socket. After it the client subscribes; on every new socket it subscribes again. */
    public static final class Hello extends StreamEvent {
        private final String sessionId;
        private final OffsetDateTime expiresAt;
        private final long heartbeatIntervalMs;

        Hello(StreamEndpoint endpoint, String raw, OffsetDateTime ts, String sessionId, OffsetDateTime expiresAt, long heartbeatIntervalMs) {
            super(endpoint, StreamMessageType.HELLO, raw, ts);
            this.sessionId = sessionId;
            this.expiresAt = expiresAt;
            this.heartbeatIntervalMs = heartbeatIntervalMs;
        }

        /**
         * The id of the session of this socket: quote it to support.
         *
         * @return the id
         */
        public String getSessionId() {
            return sessionId;
        }

        /**
         * When the session ends unless it is renewed (the client renews it by itself).
         *
         * @return the time
         */
        public OffsetDateTime getExpiresAt() {
            return expiresAt;
        }

        /**
         * The pace of the heartbeat the server expects.
         *
         * @return milliseconds
         */
        public long getHeartbeatIntervalMs() {
            return heartbeatIntervalMs;
        }
    }

    /**
     * An event of the API: a quote, a bar, an order, a position, a snapshot, a status, an app event or a change of access. They all have the same envelope,
     * which says whose they are, on which channel and when it happened.
     */
    public abstract static class DataMessage extends StreamEvent {
        private final List<String> subscriptions;
        private final StreamContext context;
        private final StreamChannel channel;
        private final String event;
        private final OffsetDateTime occurredAt;

        DataMessage(StreamEndpoint endpoint, StreamMessageType type, String raw, OffsetDateTime ts, Envelope envelope) {
            super(endpoint, type, raw, ts);
            this.subscriptions = envelope.subscriptions == null ? Collections.emptyList() : Collections.unmodifiableList(envelope.subscriptions);
            this.context = envelope.context;
            this.channel = envelope.channel;
            this.event = envelope.event;
            this.occurredAt = envelope.occurredAt;
        }

        /**
         * The subscriptions this message is for.
         *
         * @return the ids, empty when it is about the whole connection
         */
        public List<String> getSubscriptions() {
            return subscriptions;
        }

        /**
         * Whose the message is: a connection account or a market data feed for a quote or a bar, a connection account for an order, a
         * position or a snapshot, your TradersPost account for an app event, any of the three for a status.
         *
         * @return the context, null only for an {@link AccessChanged}
         */
        public StreamContext getContext() {
            return context;
        }

        /**
         * The channel it came on, such as {@code quotes}, {@code orders} or {@code signals}.
         *
         * @return the channel, null only for an {@link AccessChanged}
         */
        public StreamChannel getChannel() {
            return channel;
        }

        /**
         * What happened. For an order {@code created}, {@code updated}, {@code partially_filled}, {@code filled}, {@code canceled}, {@code rejected},
         * {@code expired} or {@code replaced}; for an app event such as {@code created} or {@code submitted} (more may come).
         *
         * @return the event, never null for an order or an app event, null when the source does not name it
         */
        public String getEvent() {
            return event;
        }

        /**
         * When it happened, as the source says. It is never the time of the server, which is {@link #getTs()}.
         *
         * @return the time, or null when the source does not say
         */
        public OffsetDateTime getOccurredAt() {
            return occurredAt;
        }
    }

    /** What every {@link DataMessage} has besides its data, and what an {@link Unknown} has of it. */
    static final class Envelope {
        private final List<String> subscriptions;
        private final StreamContext context;
        private final StreamChannel channel;
        private final String event;
        private final OffsetDateTime occurredAt;

        Envelope(List<String> subscriptions, StreamContext context, StreamChannel channel, String event, OffsetDateTime occurredAt) {
            this.subscriptions = subscriptions;
            this.context = context;
            this.channel = channel;
            this.event = event;
            this.occurredAt = occurredAt;
        }
    }

    /** The latest quote of a symbol (conflated: the latest value, not every tick). */
    public static final class QuoteUpdate extends DataMessage {
        private final Quote quote;

        QuoteUpdate(StreamEndpoint endpoint, String raw, OffsetDateTime ts, Envelope envelope, Quote quote) {
            super(endpoint, StreamMessageType.QUOTE, raw, ts, envelope);
            this.quote = quote;
        }

        /**
         * The quote: decimals are strings; {@code mark} is null when the broker sent none.
         *
         * @return the quote, never null
         */
        public Quote getQuote() {
            return quote;
        }
    }

    /**
     * A candlestick bar, forming or closed. It is the whole bar: replace the one you hold with the same time. A closed bar can be sent
     * again, corrected. Bars missed while disconnected are not sent again: read them with {@code client.bars()} when
     * the subscription is acknowledged again.
     */
    public static final class BarUpdate extends DataMessage {
        private final StreamBar bar;

        BarUpdate(StreamEndpoint endpoint, String raw, OffsetDateTime ts, Envelope envelope, StreamBar bar) {
            super(endpoint, StreamMessageType.BAR, raw, ts, envelope);
            this.bar = bar;
        }

        /**
         * The bar, with its symbol, timeframe and session.
         *
         * @return the bar, never null
         */
        public StreamBar getBar() {
            return bar;
        }

        /** What names the bar: two events with the same one are two states of it. */
        List<Object> identity() {
            return Arrays.asList(getContext().getConnectionAccountId(), getContext().getMode(), getContext().getSource(), bar.getSymbol(), bar.getTimeframe(), bar.getSession(), bar.getTime().toInstant(), getSubscriptions());
        }
    }

    /** An order of an account after a change, complete, as REST has it. */
    public static final class OrderUpdate extends DataMessage {
        private final long seq;
        private final Order order;
        private final StreamFill fill;

        OrderUpdate(StreamEndpoint endpoint, String raw, OffsetDateTime ts, Envelope envelope, long seq, Order order, StreamFill fill) {
            super(endpoint, StreamMessageType.ORDER, raw, ts, envelope);
            this.seq = seq;
            this.order = order;
            this.fill = fill;
        }

        /**
         * Rises by one for each account and channel on a socket: a gap means a missed event, so ask for a resync.
         *
         * @return the sequence number
         */
        public long getSeq() {
            return seq;
        }

        /**
         * The order after the change, complete, as REST has it. Never null: a message without it is an {@link Unknown}.
         *
         * @return the order, never null
         */
        public Order getOrder() {
            return order;
        }

        /**
         * The execution that caused the change. Null when the change did not fill anything.
         *
         * @return the fill, or null
         */
        public StreamFill getFill() {
            return fill;
        }
    }

    /** A change to one position of an account. */
    public static final class PositionUpdate extends DataMessage {
        private final long seq;
        private final PositionChange position;

        PositionUpdate(StreamEndpoint endpoint, String raw, OffsetDateTime ts, Envelope envelope, long seq, PositionChange position) {
            super(endpoint, StreamMessageType.POSITION, raw, ts, envelope);
            this.seq = seq;
            this.position = position;
        }

        /**
         * Rises by one for each account and channel on a socket.
         *
         * @return the sequence number
         */
        public long getSeq() {
            return seq;
        }

        /**
         * The position after the change, with {@code symbol}, {@code side}, {@code quantity} and {@code closed} always set (the asset class
         * and the average entry price may be null).
         *
         * @return the change, never null
         */
        public PositionChange getPosition() {
            return position;
        }
    }

    /**
     * The full state of the orders or the positions of one account. Replace what you hold with it. A large state comes in chunks
     * ({@link #getPart()} of {@link #getParts()}) that share one {@link #getSeq()}; it is whole when all have arrived.
     */
    public static final class Snapshot extends DataMessage {
        private final long seq;
        private final OffsetDateTime asOf;
        private final String reason;
        private final int part;
        private final int parts;
        private final List<Order> orders;
        private final List<StreamPosition> positions;

        Snapshot(StreamEndpoint endpoint, String raw, OffsetDateTime ts, Envelope envelope, long seq, OffsetDateTime asOf, String reason, int part, int parts, List<Order> orders, List<StreamPosition> positions) {
            super(endpoint, StreamMessageType.SNAPSHOT, raw, ts, envelope);
            this.seq = seq;
            this.asOf = asOf;
            this.reason = reason;
            this.part = part;
            this.parts = parts;
            this.orders = Collections.unmodifiableList(orders);
            this.positions = Collections.unmodifiableList(positions);
        }

        /**
         * Events continue from this sequence number.
         *
         * @return the sequence number
         */
        public long getSeq() {
            return seq;
        }

        /**
         * When the state was read.
         *
         * @return the time
         */
        public OffsetDateTime getAsOf() {
            return asOf;
        }

        /**
         * Why it was sent: {@code subscribe}, {@code upstream_reconnected}, {@code client_requested} or {@code access_changed}.
         *
         * @return the reason
         */
        public String getReason() {
            return reason;
        }

        /**
         * Which chunk this is, counting from 1.
         *
         * @return the chunk
         */
        public int getPart() {
            return part;
        }

        /**
         * How many chunks there are.
         *
         * @return the number of chunks
         */
        public int getParts() {
            return parts;
        }

        /**
         * The orders of this chunk (for the {@code orders} channel).
         *
         * @return the orders
         */
        public List<Order> getOrders() {
            return orders;
        }

        /**
         * The positions of this chunk (for the {@code positions} channel).
         *
         * @return the positions
         */
        public List<StreamPosition> getPositions() {
            return positions;
        }
    }

    /**
     * Something that happened on your TradersPost account, such as a signal received or a trade submitted, from the events endpoint.
     * {@link #getType()} names the kind ({@code signal}, {@code trade}); kinds and events are added over time, so ignore what you do
     * not know. There is no replay: read what you missed from REST after connecting. An event can arrive twice: drop a repeat by
     * {@link #getEventId()}.
     */
    public static final class AppEvent extends DataMessage {
        private final String eventId;
        private final StreamSignal signal;
        private final StreamTrade trade;
        private final StreamAnalytics analytics;
        private final Map<String, Object> data;

        AppEvent(StreamEndpoint endpoint, StreamMessageType type, String raw, OffsetDateTime ts, Envelope envelope, String eventId, StreamSignal signal, StreamTrade trade, StreamAnalytics analytics, Map<String, Object> data) {
            super(endpoint, type, raw, ts, envelope);
            this.eventId = eventId;
            this.signal = signal;
            this.trade = trade;
            this.analytics = analytics;
            this.data = Collections.unmodifiableMap(data);
        }

        /**
         * The id of the event, the same when it arrives again.
         *
         * @return the id
         */
        public String getEventId() {
            return eventId;
        }

        /**
         * The signal, of a {@code signal} event.
         *
         * @return the signal, or null for another type
         */
        public StreamSignal getSignal() {
            return signal;
        }

        /**
         * The trade, of a {@code trade} event.
         *
         * @return the trade, or null for another type
         */
        public StreamTrade getTrade() {
            return trade;
        }

        /**
         * The Analytics results, of an {@code analytics} event.
         *
         * @return the results, or null for another type
         */
        public StreamAnalytics getAnalytics() {
            return analytics;
        }

        /**
         * The whole data as the server sends it, unknown keys kept: the object of a type this version does not know is here, under its name.
         *
         * @return the data, not to be changed
         */
        public Map<String, Object> getData() {
            return data;
        }
    }

    /**
     * The health of the upstream of a channel, for whoever {@link #getContext()} names: a connection account, a market data feed, or your TradersPost
     * account for the app events, where those that happen while it is not open are not sent later. A failing broker never closes the socket.
     */
    public static final class Status extends DataMessage {
        private final StreamState state;
        private final String reason;
        private final OffsetDateTime since;

        Status(StreamEndpoint endpoint, String raw, OffsetDateTime ts, Envelope envelope, StreamState state, String reason, OffsetDateTime since) {
            super(endpoint, StreamMessageType.STATUS, raw, ts, envelope);
            this.state = state;
            this.reason = reason;
            this.since = since;
        }

        /**
         * Whether the upstream is open.
         *
         * @return the state, never null
         */
        public StreamState getState() {
            return state;
        }

        /**
         * Why it is not open, such as {@code upstream}.
         *
         * @return the reason, or null while it is open and when none is known
         */
        public String getReason() {
            return reason;
        }

        /**
         * When it entered this state, the same as {@link #getOccurredAt()}.
         *
         * @return the time, or null when the server does not say
         */
        public OffsetDateTime getSince() {
            return since;
        }
    }

    /** The answer to a command: {@code subscribed}, {@code unsubscribed}, {@code modified}, {@code reauthorized} or {@code pong}. */
    public static final class Acknowledgement extends StreamEvent {
        private final String id;
        private final String subscriptionId;
        private final OffsetDateTime expiresAt;
        private final List<RejectedSymbol> rejectedSymbols;

        Acknowledgement(StreamEndpoint endpoint, StreamMessageType type, String raw, OffsetDateTime ts, String id, String subscriptionId, OffsetDateTime expiresAt, List<RejectedSymbol> rejectedSymbols) {
            super(endpoint, type, raw, ts);
            this.rejectedSymbols = Collections.unmodifiableList(rejectedSymbols);
            this.id = id;
            this.subscriptionId = subscriptionId;
            this.expiresAt = expiresAt;
        }

        /**
         * The symbols a {@code subscribed} or {@code modified} answer says it did not subscribe, and why. The others were.
         *
         * @return the symbols, empty when there are none
         */
        public List<RejectedSymbol> getRejectedSymbols() {
            return rejectedSymbols;
        }

        /**
         * When the session now ends, on {@code reauthorized}. The client renews it by itself.
         *
         * @return the time, or null
         */
        public OffsetDateTime getExpiresAt() {
            return expiresAt;
        }

        /**
         * The {@code id} of the command this answers.
         *
         * @return the id, or null
         */
        public String getId() {
            return id;
        }

        /**
         * The id of the subscription (on {@code subscribed}, {@code modified} and {@code unsubscribed}). The stream keeps it for you:
         * stop a subscription with {@link StreamSession#unsubscribe(StreamSubscription)}.
         *
         * @return the id, or null (also on {@code unsubscribed} when its last account went)
         */
        public String getSubscriptionId() {
            return subscriptionId;
        }
    }

    /** A command was refused. The socket stays open. */
    public static final class ErrorMessage extends StreamEvent {
        private final String id;
        private final String code;
        private final String message;
        private final StreamSubscription subscription;

        ErrorMessage(StreamEndpoint endpoint, String raw, OffsetDateTime ts, String id, String code, String message) {
            this(endpoint, raw, ts, id, code, message, null);
        }

        private ErrorMessage(StreamEndpoint endpoint, String raw, OffsetDateTime ts, String id, String code, String message, StreamSubscription subscription) {
            super(endpoint, StreamMessageType.ERROR, raw, ts);
            this.subscription = subscription;
            this.id = id;
            this.code = code;
            this.message = message;
        }

        /**
         * The subscription the server refused, when the refused command was a subscribe.
         *
         * @return the subscription, or null
         */
        public StreamSubscription getSubscription() {
            return subscription;
        }

        ErrorMessage refusing(StreamSubscription refused) {
            return new ErrorMessage(getEndpoint(), getRaw(), getTs(), id, code, message, refused);
        }

        /**
         * The {@code id} of the command that was refused.
         *
         * @return the id, or null
         */
        public String getId() {
            return id;
        }

        /**
         * What went wrong, such as {@code validation_failed} or {@code limit_exceeded}. Branch on it, and ignore one you do not know.
         *
         * @return the code
         */
        public String getCode() {
            return code;
        }

        /**
         * A sentence for a person.
         *
         * @return the message
         */
        public String getMessage() {
            return message;
        }
    }

    /** The server is about to close the socket. The client reconnects by itself where it should. */
    public static final class Goodbye extends StreamEvent {
        private final String reason;
        private final Long reconnectAfterMs;

        Goodbye(StreamEndpoint endpoint, String raw, OffsetDateTime ts, String reason, Long reconnectAfterMs) {
            super(endpoint, StreamMessageType.GOODBYE, raw, ts);
            this.reason = reason;
            this.reconnectAfterMs = reconnectAfterMs;
        }

        /**
         * {@code going_away}, {@code replaced}, {@code session_expired}, {@code access_removed} or {@code idle}.
         *
         * @return the reason
         */
        public String getReason() {
            return reason;
        }

        /**
         * How long the server asks you to wait before reconnecting.
         *
         * @return milliseconds, or null
         */
        public Long getReconnectAfterMs() {
            return reconnectAfterMs;
        }
    }

    /** The accounts the credential may stream changed. It is about the whole connection: its subscriptions are empty, and its context and channel are null. */
    public static final class AccessChanged extends DataMessage {
        private final List<AddedAccount> added;
        private final List<RemovedAccount> removed;
        private final long grantVersion;

        AccessChanged(StreamEndpoint endpoint, String raw, OffsetDateTime ts, Envelope envelope, List<AddedAccount> added, List<RemovedAccount> removed, long grantVersion) {
            super(endpoint, StreamMessageType.ACCESS_CHANGED, raw, ts, envelope);
            this.added = Collections.unmodifiableList(added);
            this.removed = Collections.unmodifiableList(removed);
            this.grantVersion = grantVersion;
        }

        /**
         * The accounts it may stream from here on.
         *
         * @return the accounts, empty when none was added
         */
        public List<AddedAccount> getAdded() {
            return added;
        }

        /**
         * The accounts it may no longer stream.
         *
         * @return the accounts, empty when none was removed
         */
        public List<RemovedAccount> getRemoved() {
            return removed;
        }

        /**
         * A hash of what the credential may stream: compare it for equality only.
         *
         * @return the version
         */
        public long getGrantVersion() {
            return grantVersion;
        }
    }

    /**
     * A message of a type this version of the SDK does not know. It is kept, never a failure. An event of a new type can be read by its envelope, the same for
     * every event; each getter answers null when the message does not have that part.
     */
    public static final class Unknown extends StreamEvent {
        private final Envelope envelope;
        private final Map<String, Object> data;

        Unknown(StreamEndpoint endpoint, String type, String raw, OffsetDateTime ts, Envelope envelope, Map<String, Object> data) {
            super(endpoint, StreamMessageType.fromValue(type == null ? "" : type), raw, ts);
            this.envelope = envelope;
            this.data = data == null ? null : Collections.unmodifiableMap(data);
        }

        /**
         * The subscriptions this message is for.
         *
         * @return the ids, empty when it is about the whole connection, or null
         */
        public List<String> getSubscriptions() {
            return envelope.subscriptions == null ? null : Collections.unmodifiableList(envelope.subscriptions);
        }

        /**
         * Whose the message is.
         *
         * @return the context, or null
         */
        public StreamContext getContext() {
            return envelope.context;
        }

        /**
         * The channel it came on.
         *
         * @return the channel, or null
         */
        public StreamChannel getChannel() {
            return envelope.channel;
        }

        /**
         * What happened.
         *
         * @return the event, or null
         */
        public String getEvent() {
            return envelope.event;
        }

        /**
         * When it happened, as the source says.
         *
         * @return the time, or null
         */
        public OffsetDateTime getOccurredAt() {
            return envelope.occurredAt;
        }

        /**
         * What the message is about, as the server sends it.
         *
         * @return the data, not to be changed, or null
         */
        public Map<String, Object> getData() {
            return data;
        }
    }

    /** The client's: the socket of an endpoint dropped and the client will connect again, after the delay, with a new session. */
    public static final class Reconnecting extends StreamEvent {
        private final int attempt;
        private final Duration delay;
        private final int code;
        private final String reason;
        private final Throwable cause;

        Reconnecting(StreamEndpoint endpoint, int attempt, Duration delay, int code, String reason, Throwable cause) {
            super(endpoint, StreamMessageType.RECONNECTING, null, null);
            this.cause = cause;
            this.attempt = attempt;
            this.delay = delay;
            this.code = code;
            this.reason = reason;
        }

        /**
         * Which reconnect this is, counting from 1: 1 is the first reconnect after a connection that stayed up, and the number rises by one for each
         * attempt that failed in a row.
         *
         * @return the attempt
         */
        public int getAttempt() {
            return attempt;
        }

        /**
         * How long the client waits before it connects.
         *
         * @return the delay
         */
        public Duration getDelay() {
            return delay;
        }

        /**
         * The WebSocket close code that ended the socket, or 1006 for a socket that dropped or went silent, or 0 when it never opened.
         *
         * @return the code
         */
        public int getCode() {
            return code;
        }

        /**
         * A short, safe description of why (never a ticket or a token).
         *
         * @return the reason
         */
        public String getReason() {
            return reason;
        }

        /**
         * What was thrown when the session or the connection could not be opened, with its own cause (what a token provider threw is the
         * cause of a {@code TradersPostConfigurationException}); null for a socket that was closed.
         *
         * @return the failure, or null
         */
        public Throwable getCause() {
            return cause;
        }
    }

    /**
     * The client's: the endpoint is over and will not be reconnected: you closed the stream, access was removed ({@code 4403}), the
     * client sent something wrong ({@code 4400}), the connection was idle ({@code 4410}), a newer connection replaced it ({@code 4409},
     * unless you asked to reconnect), or the session or the handshake was refused (a bad token, no scope, streaming not enabled). When every
     * endpoint has ended, the iteration of the stream ends.
     */
    public static final class Ended extends StreamEvent {
        private final int code;
        private final String reason;
        private final RuntimeException cause;

        Ended(StreamEndpoint endpoint, int code, String reason, RuntimeException cause) {
            super(endpoint, StreamMessageType.ENDED, null, null);
            this.code = code;
            this.reason = reason;
            this.cause = cause;
        }

        /**
         * The close code that ended it, or 0 when there was none.
         *
         * @return the code
         */
        public int getCode() {
            return code;
        }

        /**
         * Why it ended.
         *
         * @return the reason
         */
        public String getReason() {
            return reason;
        }

        /**
         * The error the stream throws next: the API's exception for a refused session, such as a
         * {@code TradersPostAuthenticationException}, else a {@code TradersPostStreamException}. Null for an idle close
         * ({@code 4410}), which does not end the stream with an error.
         *
         * @return the cause, or null
         */
        public RuntimeException getCause() {
            return cause;
        }
    }
}
