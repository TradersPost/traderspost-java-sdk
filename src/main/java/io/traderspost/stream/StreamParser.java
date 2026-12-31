package io.traderspost.stream;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.MissingNode;
import io.traderspost.internal.ApiClient;
import io.traderspost.model.Bar;
import io.traderspost.model.BarList;
import io.traderspost.model.BarTimeframe;
import io.traderspost.model.Order;
import io.traderspost.model.Quote;
import io.traderspost.model.StreamChannel;
import io.traderspost.model.TradingMode;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** Reads one JSON message of the stream into an event. It never throws: what it cannot read is an {@link StreamEvent.Unknown}. */
final class StreamParser {
    private static final ObjectMapper MAPPER = ApiClient.createDefaultObjectMapper();

    private StreamParser() {
    }

    static StreamEvent parse(StreamEndpoint endpoint, String text) {
        JsonNode json;
        try {
            json = MAPPER.readTree(text);
        } catch (java.io.IOException | RuntimeException notJson) {
            return unknown(endpoint, "", text, MissingNode.getInstance(), null);
        }
        String type = json.path("type").asText("");
        OffsetDateTime ts = time(json, "ts");
        try {
            StreamEvent event = known(endpoint, type, text, json, ts);
            return event != null ? event : unknown(endpoint, type, text, json, ts);
        } catch (java.io.IOException | RuntimeException unreadable) {
            return unknown(endpoint, type, text, json, ts);
        }
    }

    private static StreamEvent unknown(StreamEndpoint endpoint, String type, String raw, JsonNode json, OffsetDateTime ts) {
        return new StreamEvent.Unknown(endpoint, type, raw, ts, envelope(json), json.path("data").isObject() ? map(json.get("data")) : null);
    }

    private static Map<String, Object> map(JsonNode object) {
        return MAPPER.convertValue(object, new TypeReference<Map<String, Object>>() { });
    }

    private static StreamEvent known(StreamEndpoint endpoint, String type, String raw, JsonNode json, OffsetDateTime ts) throws java.io.IOException {
        if (!complete(type, json)) {
            return null;
        }
        JsonNode data = json.path("data");
        switch (type) {
            case "hello":
                return new StreamEvent.Hello(endpoint, raw, ts, json.path("session_id").asText(null), time(json, "expires_at"), json.path("heartbeat_interval_ms").asLong(25000));
            case "quote":
                return new StreamEvent.QuoteUpdate(endpoint, raw, ts, envelope(json), MAPPER.treeToValue(data.path("quote"), Quote.class));
            case "bar":
                return new StreamEvent.BarUpdate(endpoint, raw, ts, envelope(json), bar(data.path("bar")));
            case "order":
                JsonNode fill = data.path("fill");
                return new StreamEvent.OrderUpdate(endpoint, raw, ts, envelope(json), json.path("seq").asLong(),
                    MAPPER.treeToValue(data.path("order"), Order.class), fill.isObject() ? new StreamFill(text(fill, "execution_id"), text(fill, "quantity"), text(fill, "price")) : null);
            case "position":
                return new StreamEvent.PositionUpdate(endpoint, raw, ts, envelope(json), json.path("seq").asLong(), change(data.path("position")));
            case "snapshot":
                return snapshot(endpoint, raw, json, ts);
            case "status":
                JsonNode status = data.path("status");
                return new StreamEvent.Status(endpoint, raw, ts, envelope(json), StreamState.fromValue(text(status, "state")), text(status, "reason"), time(status, "since"));
            case "subscribed":
            case "unsubscribed":
            case "modified":
            case "reauthorized":
            case "pong":
                return new StreamEvent.Acknowledgement(endpoint, StreamMessageType.fromValue(type), raw, ts, text(json, "id"), text(json, "subscription_id"), time(json, "expires_at"), rejected(json.path("rejected_symbols")));
            case "error":
                return new StreamEvent.ErrorMessage(endpoint, raw, ts, text(json, "id"), text(json, "code"), text(json, "message"));
            case "goodbye":
                return new StreamEvent.Goodbye(endpoint, raw, ts, text(json, "reason"), json.hasNonNull("reconnect_after_ms") ? json.get("reconnect_after_ms").asLong() : null);
            case "access.changed":
                return accessChanged(endpoint, raw, json, ts);
            default:
                return appEvent(endpoint, type, raw, json, ts);
        }
    }

    /**
     * An app event is told by its shape and not by its type, so a new kind of event is read without a new version of the SDK. Null for
     * a message that is not one.
     */
    private static StreamEvent appEvent(StreamEndpoint endpoint, String type, String raw, JsonNode json, OffsetDateTime ts) {
        if (!json.hasNonNull("event_id") || !json.hasNonNull("channel") || !json.hasNonNull("event") || !json.path("context").hasNonNull("account_id")
            || !json.path("data").isObject()) {
            return null;
        }
        JsonNode data = json.get("data");
        JsonNode signal = data.path("signal");
        JsonNode trade = data.path("trade");
        JsonNode analytics = data.path("analytics");
        return new StreamEvent.AppEvent(endpoint, StreamMessageType.fromValue(type), raw, ts, envelope(json), text(json, "event_id"),
            signal.isObject() ? new StreamSignal(text(signal, "id"), text(signal, "webhook_id")) : null,
            trade.isObject() ? new StreamTrade(text(trade, "id"), text(trade, "subscription_id"), text(trade, "strategy_id"), text(trade, "status")) : null,
            analytics.isObject() ? new StreamAnalytics(text(analytics, "id")) : null, map(data));
    }

    /**
     * Whether the message has what the protocol guarantees of its type. One that lacks it is kept as an {@link StreamEvent.Unknown}
     * with its raw JSON, so the accessors documented as never null never answer null.
     */
    private static boolean complete(String type, JsonNode json) {
        JsonNode context = json.path("context");
        JsonNode data = json.path("data");
        boolean ofAccount = context.hasNonNull("connection_account_id") && json.hasNonNull("channel");
        boolean ofSource = context.hasNonNull("source") && json.hasNonNull("channel");
        switch (type) {
            case "hello":
                return json.hasNonNull("session_id") && json.hasNonNull("expires_at");
            case "quote":
                return data.path("quote").isObject() && (ofAccount || ofSource);
            case "bar":
                JsonNode bar = data.path("bar");
                return (ofAccount || ofSource) && bar.hasNonNull("symbol") && bar.hasNonNull("timeframe") && bar.hasNonNull("session") && bar.hasNonNull("time")
                    && bar.hasNonNull("open") && bar.hasNonNull("high") && bar.hasNonNull("low") && bar.hasNonNull("close") && bar.path("closed").isBoolean();
            case "order":
                return data.path("order").isObject() && !data.path("order").isEmpty() && ofAccount && json.hasNonNull("event");
            case "position":
                JsonNode position = data.path("position");
                return position.hasNonNull("symbol") && position.hasNonNull("side") && position.hasNonNull("quantity") && ofAccount;
            case "snapshot":
                String list = json.path("channel").asText();
                // A list that is missing is not an empty one: the reader replaces what it holds with it.
                return (data.path(list).isArray() || data.isObject() && !list.equals("orders") && !list.equals("positions")) && ofAccount && json.path("subscriptions").isArray() && json.hasNonNull("as_of") && json.hasNonNull("reason");
            case "status":
                return (ofAccount || ofSource || context.hasNonNull("account_id") && json.hasNonNull("channel")) && data.path("status").hasNonNull("state");
            case "access.changed":
                return data.path("access").isObject();
            case "error":
                return json.hasNonNull("code") && json.hasNonNull("message");
            case "goodbye":
                return json.hasNonNull("reason");
            default:
                return true;
        }
    }

    private static StreamEvent snapshot(StreamEndpoint endpoint, String raw, JsonNode json, OffsetDateTime ts) throws java.io.IOException {
        JsonNode data = json.path("data");
        String channel = text(json, "channel");
        List<Order> orders = new ArrayList<>();
        List<StreamPosition> positions = new ArrayList<>();
        if (channel.equals("orders")) {
            for (JsonNode item : data.path("orders")) {
                orders.add(MAPPER.treeToValue(item, Order.class));
            }
        } else if (channel.equals("positions")) {
            for (JsonNode item : data.path("positions")) {
                positions.add(new StreamPosition(text(item, "symbol"), text(item, "asset_class"), text(item, "side"), text(item, "quantity"), text(item, "average_entry_price"), text(item, "unrealized_pl"), text(item, "market_value"), text(item, "current_price"), text(item, "underlying_symbol"), text(item, "strike_price"), text(item, "option_type"), text(item, "expiration_date"), text(item, "cost_basis"), text(item, "lastday_price"), text(item, "unrealized_intraday_pl"), text(item, "value_currency"), text(item, "point_value"), text(item, "min_move"), text(item, "asset_id"), text(item, "ticker_id")));
            }
        }
        return new StreamEvent.Snapshot(endpoint, raw, ts, envelope(json), json.path("seq").asLong(), time(json, "as_of"), text(json, "reason"), json.path("part").asInt(1), json.path("parts").asInt(1), orders, positions);
    }

    /** An entry that names no account is left out, so one bad entry does not hide the rest. */
    private static StreamEvent accessChanged(StreamEndpoint endpoint, String raw, JsonNode json, OffsetDateTime ts) {
        JsonNode access = json.path("data").path("access");
        List<AddedAccount> added = new ArrayList<>();
        for (JsonNode account : access.path("added")) {
            if (account.hasNonNull("connection_account_id")) {
                List<StreamChannel> channels = new ArrayList<>();
                strings(account.path("channels")).forEach(channel -> channels.add(StreamChannel.fromValue(channel)));
                added.add(new AddedAccount(text(account, "connection_account_id"), TradingMode.fromValue(text(account, "mode")), text(account, "broker_slug"), text(account, "platform_broker_slug"), Collections.unmodifiableList(channels)));
            }
        }
        List<RemovedAccount> removed = new ArrayList<>();
        for (JsonNode account : access.path("removed")) {
            if (account.hasNonNull("connection_account_id")) {
                removed.add(new RemovedAccount(text(account, "connection_account_id"), TradingMode.fromValue(text(account, "mode")), text(account, "reason")));
            }
        }
        return new StreamEvent.AccessChanged(endpoint, raw, ts, envelope(json), added, removed, access.path("grant_version").asLong());
    }

    private static StreamBar bar(JsonNode data) throws java.io.IOException {
        return new StreamBar(MAPPER.treeToValue(data, Bar.class), text(data, "symbol"), BarTimeframe.fromValue(text(data, "timeframe")), BarList.SessionEnum.fromValue(text(data, "session")), data.path("closed").asBoolean());
    }

    private static PositionChange change(JsonNode data) {
        return new PositionChange(text(data, "symbol"), text(data, "asset_class"), text(data, "side"), text(data, "quantity"), data.path("closed").asBoolean(false), text(data, "average_entry_price"));
    }

    private static StreamEvent.Envelope envelope(JsonNode json) {
        JsonNode subscriptions = json.path("subscriptions");
        return new StreamEvent.Envelope(subscriptions.isArray() ? strings(subscriptions) : null, context(json), channel(json), text(json, "event"), time(json, "occurred_at"));
    }

    private static StreamChannel channel(JsonNode json) {
        return StreamChannel.fromValue(text(json, "channel"));
    }

    private static StreamContext context(JsonNode json) {
        JsonNode context = json.path("context");
        if (!context.isObject()) {
            return null;
        }
        return new StreamContext(text(context, "connection_account_id"), context.hasNonNull("mode") ? TradingMode.fromValue(context.get("mode").asText()) : null, text(context, "broker_slug"), text(context, "platform_broker_slug"), text(context, "source"), text(context, "account_id"));
    }

    private static List<RejectedSymbol> rejected(JsonNode array) {
        List<RejectedSymbol> symbols = new ArrayList<>();
        for (JsonNode entry : array) {
            symbols.add(new RejectedSymbol(text(entry, "symbol"), text(entry, "code")));
        }
        return symbols;
    }

    private static String text(JsonNode node, String name) {
        return node.hasNonNull(name) ? node.get(name).asText() : null;
    }

    private static OffsetDateTime time(JsonNode node, String name) {
        String text = node == null ? null : text(node, name);
        try {
            return text == null ? null : OffsetDateTime.parse(text);
        } catch (RuntimeException notATime) {
            return null;
        }
    }

    private static List<String> strings(JsonNode array) {
        List<String> values = new ArrayList<>();
        for (JsonNode item : array) {
            values.add(item.asText());
        }
        return values;
    }
}
