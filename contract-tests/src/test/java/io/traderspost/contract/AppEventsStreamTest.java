package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.TradersPostStreamException;
import io.traderspost.model.StreamingEndpoint;
import io.traderspost.model.StreamingEndpoints;
import io.traderspost.model.StreamingSession;
import io.traderspost.stream.StreamBuilder;
import io.traderspost.stream.StreamEndpoint;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamMessageType;
import io.traderspost.stream.StreamSession;
import io.traderspost.stream.StreamSubscription;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

/** The app events of the events endpoint, against the gateway that lives in memory. */
@ResourceLock("stream-threads")
class AppEventsStreamTest {
    private static final String HELLO = "{\"type\":\"hello\",\"session_id\":\"ses_1\",\"expires_at\":\"2026-01-02T15:15:00Z\",\"accounts\":[],\"sources\":[]}";
    private static final String TRADE = "{\"type\":\"trade\",\"ts\":\"2026-01-02T15:04:05.482Z\",\"subscriptions\":[\"s1\"],\"channel\":\"trades\",\"event\":\"submitted\","
        + "\"event_id\":\"01948a2e-7c31-7d5a-9b64-2f1e8c0a9d37\",\"context\":{\"account_id\":\"0b9f3c1e-2a54-4c6d-8f10-7a3e5d9c4b21\"},\"occurred_at\":\"2026-01-02T15:04:05Z\","
        + "\"data\":{\"trade\":{\"id\":\"8c2f1f4e-6a1d-4b7a-9a43-0f6b9d2c7e15\",\"subscription_id\":\"5d1a7c93-0b8e-4a26-b7f4-6e3c9d02a148\",\"strategy_id\":\"2e7b4a90-1c35-4f82-9d6a-b08c5e13f7a2\",\"status\":\"submitted\"}}}";
    private static final String SIGNAL = "{\"type\":\"signal\",\"ts\":\"2026-01-02T15:04:05.482Z\",\"subscriptions\":[\"s1\"],\"channel\":\"signals\",\"event\":\"created\","
        + "\"event_id\":\"evt_2\",\"context\":{\"account_id\":\"acc\"},\"occurred_at\":\"2026-01-02T15:04:05Z\",\"data\":{\"signal\":{\"id\":\"sig\",\"webhook_id\":\"hook\"}}}";
    private static final String NEW_KIND = "{\"type\":\"strategy\",\"channel\":\"strategies\",\"event\":\"paused\",\"event_id\":\"evt_3\",\"context\":{\"account_id\":\"acc\"},"
        + "\"occurred_at\":\"2026-01-02T15:04:05Z\",\"data\":{\"strategy\":{\"id\":\"str\",\"added_later\":true}}}";

    private final FakeStreamConnector connector = new FakeStreamConnector();
    private final FakeStreamConnector.Clock clock = new FakeStreamConnector.Clock();
    private final List<StreamSession> open = new CopyOnWriteArrayList<>();

    AppEventsStreamTest() {
        connector.hello = HELLO;
    }

    @AfterEach
    void closeEverything() {
        open.forEach(StreamSession::close);
    }

    private StreamBuilder builder(StreamingEndpoints endpoints) {
        return new StreamBuilder(() -> new StreamingSession().endpoints(endpoints), null).connector(connector).clock(clock).random(() -> 0.0);
    }

    private static StreamingEndpoints events() {
        return new StreamingEndpoints().events(new StreamingEndpoint().url("wss://stream.test/stream/events").ticket("events-ticket"));
    }

    private StreamSession start(StreamBuilder builder) {
        StreamSession session = builder.open();
        open.add(session);
        return session;
    }

    private static <T extends StreamEvent> T await(StreamSession session, Class<T> type) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < until) {
            StreamEvent event = session.poll(Duration.ofMillis(50));
            if (type.isInstance(event)) {
                return type.cast(event);
            }
        }
        throw new AssertionError("no " + type.getSimpleName() + " came");
    }

    @Test
    void theEventsEndpointIsConnectedWithItsTicketAndDeliversTheEvents() throws Exception {
        StreamSession stream = start(builder(events()).appEvents());
        FakeStreamConnector.Conn conn = connector.awaitConnection(0);
        assertEquals("wss://stream.test/stream/events", conn.url.toString());
        assertEquals("events-ticket", conn.ticket);
        await(stream, StreamEvent.Hello.class);

        conn.server(TRADE);
        StreamEvent.AppEvent trade = await(stream, StreamEvent.AppEvent.class);
        assertEquals("{\"op\":\"subscribe\",\"id\":\"s1\",\"channels\":[\"signals\",\"trades\"]}", conn.sent.get(0));
        assertEquals(StreamEndpoint.EVENTS, trade.getEndpoint());
        assertEquals("trade", trade.getType().getValue());
        assertEquals("trades", trade.getChannel().getValue());
        assertEquals("submitted", trade.getEvent());
        assertEquals("01948a2e-7c31-7d5a-9b64-2f1e8c0a9d37", trade.getEventId());
        assertEquals("0b9f3c1e-2a54-4c6d-8f10-7a3e5d9c4b21", trade.getContext().getAccountId());
        assertEquals(OffsetDateTime.parse("2026-01-02T15:04:05Z"), trade.getOccurredAt());
        assertEquals(OffsetDateTime.parse("2026-01-02T15:04:05.482Z"), trade.getTs());
        assertEquals("8c2f1f4e-6a1d-4b7a-9a43-0f6b9d2c7e15", trade.getTrade().getId());
        assertEquals("5d1a7c93-0b8e-4a26-b7f4-6e3c9d02a148", trade.getTrade().getSubscriptionId());
        assertEquals("submitted", trade.getTrade().getStatus());
        assertNull(trade.getSignal());
        assertNull(trade.getAnalytics());
        assertEquals("2e7b4a90-1c35-4f82-9d6a-b08c5e13f7a2", trade.getTrade().getStrategyId());
        assertEquals(List.of("s1"), trade.getSubscriptions());
        assertEquals(TRADE, trade.getRaw());

        conn.server(SIGNAL);
        StreamEvent.AppEvent signal = await(stream, StreamEvent.AppEvent.class);
        assertEquals("signals", signal.getChannel().getValue());
        assertEquals("created", signal.getEvent());
        assertEquals("sig", signal.getSignal().getId());
        assertEquals("hook", signal.getSignal().getWebhookId());

        conn.server("{\"type\":\"analytics\",\"ts\":\"2026-01-02T15:04:05.482Z\",\"subscriptions\":[\"s1\"],\"context\":{\"account_id\":\"acc\"},\"channel\":\"analytics\",\"event\":\"updated\","
            + "\"occurred_at\":null,\"event_id\":\"evt_4\",\"data\":{\"analytics\":{\"id\":\"acc\"}}}");
        assertEquals("acc", await(stream, StreamEvent.AppEvent.class).getAnalytics().getId());
    }

    @Test
    void aKindAddedLaterIsAskedForByNameAndReadByItsShape() throws Exception {
        StreamSession stream = start(builder(events()).subscribe(StreamSubscription.appEvents("strategies")));
        FakeStreamConnector.Conn conn = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);

        conn.server(NEW_KIND);
        StreamEvent.AppEvent event = await(stream, StreamEvent.AppEvent.class);
        assertEquals("{\"op\":\"subscribe\",\"id\":\"s1\",\"channels\":[\"strategies\"]}", conn.sent.get(0));
        assertEquals("strategy", event.getType().getValue());
        assertEquals("strategies", event.getChannel().getValue());
        assertEquals(java.util.Map.of("strategy", java.util.Map.of("id", "str", "added_later", true)), event.getData());

        conn.server(NEW_KIND.replace("\"event_id\":\"evt_3\",", ""));
        assertEquals(StreamMessageType.fromValue("strategy"), await(stream, StreamEvent.Unknown.class).getType());
    }

    @Test
    void anAppEventWithoutATimeIsStillOneAndItsTimeIsNull() throws Exception {
        StreamSession stream = start(builder(events()).appEvents());
        FakeStreamConnector.Conn conn = connector.awaitConnection(0);

        conn.server(SIGNAL.replace("\"occurred_at\":\"2026-01-02T15:04:05Z\"", "\"occurred_at\":null"));

        StreamEvent.AppEvent signal = await(stream, StreamEvent.AppEvent.class);
        assertEquals("evt_2", signal.getEventId());
        assertNull(signal.getOccurredAt());
    }

    @Test
    void theStateOfTheAppEventsIsAStatusOfTheTradersPostAccount() throws Exception {
        StreamSession stream = start(builder(events()).appEvents());
        FakeStreamConnector.Conn conn = connector.awaitConnection(0);

        conn.server("{\"type\":\"status\",\"ts\":\"2026-01-02T15:04:05Z\",\"subscriptions\":[\"s1\"],\"context\":{\"account_id\":\"acc\"},\"channel\":\"signals\",\"event\":null,\"occurred_at\":\"2026-01-02T15:04:05Z\",\"data\":{\"status\":{\"state\":\"reconnecting\",\"reason\":null,\"since\":\"2026-01-02T15:04:05Z\"}}}");

        StreamEvent.Status status = await(stream, StreamEvent.Status.class);
        assertEquals("acc", status.getContext().getAccountId());
        assertNull(status.getContext().getConnectionAccountId());
        assertEquals("signals", status.getChannel().getValue());
        assertEquals("reconnecting", status.getState().getValue());
    }

    @Test
    void aSessionWithoutTheEventsEndpointSaysWhichScopeIsMissing() throws Exception {
        StreamSession stream = start(builder(new StreamingEndpoints()).appEvents());

        await(stream, StreamEvent.Ended.class);
        TradersPostStreamException raised = assertThrows(TradersPostStreamException.class, stream::next);
        assertTrue(raised.getMessage().contains("stream:events"), raised.getMessage());
    }
}
