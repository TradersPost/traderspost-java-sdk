package io.traderspost.stream;

import io.traderspost.TradersPostInvalidArgumentException;
import io.traderspost.model.BarSessionChoice;
import io.traderspost.model.BarTimeframe;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * What a stream asks the API for: the quotes or the bars of some symbols (on the market endpoint), the orders and positions of your accounts
 * (on the trading endpoint), or the app events of your TradersPost account (on the events endpoint). The client sends it after the {@code hello} of every socket, and again after every reconnect.
 */
public final class StreamSubscription {
    private static final ObjectMapper JSON = new ObjectMapper();

    private final StreamEndpoint endpoint;
    private final List<String> channels;
    private final List<String> symbols;
    private final List<String> sources;
    private final List<String> accounts;
    private final List<String> assetClasses;
    private final List<String> events;
    private final Integer minIntervalMs;
    private final BarTimeframe timeframe;
    private final BarSessionChoice session;

    private StreamSubscription(StreamEndpoint endpoint, List<String> channels, List<String> symbols, List<String> sources, List<String> accounts, List<String> assetClasses, List<String> events, Integer minIntervalMs, BarTimeframe timeframe, BarSessionChoice session) {
        this.endpoint = endpoint;
        this.channels = channels;
        this.symbols = symbols;
        this.sources = sources;
        this.accounts = accounts;
        this.assetClasses = assetClasses;
        this.events = events;
        this.minIntervalMs = minIntervalMs;
        this.timeframe = timeframe;
        this.session = session;
    }

    /**
     * The quotes of these symbols, from every account that can stream them (up to the limits of your plan).
     *
     * @param symbols the symbols, in the spellings of the REST routes ({@code AAPL}, {@code BTC-USD}, {@code ESZ2026}); at least one
     * @return the subscription
     * @throws TradersPostInvalidArgumentException when there is no symbol
     */
    public static StreamSubscription quotes(String... symbols) {
        return quotes(Arrays.asList(symbols));
    }

    /**
     * The quotes of these symbols.
     *
     * @param symbols the symbols, at least one
     * @return the subscription
     * @throws TradersPostInvalidArgumentException when there is no symbol
     */
    public static StreamSubscription quotes(Collection<String> symbols) {
        // The gateway refuses it, and naming sources does not replace the symbols.
        if (symbols.isEmpty()) {
            throw new TradersPostInvalidArgumentException("At least one symbol is required.");
        }
        return new StreamSubscription(StreamEndpoint.MARKET, Collections.singletonList("quotes"), new ArrayList<>(symbols), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), null, null, null);
    }

    /**
     * The candlestick bars of these symbols, forming and closed, from the first of your accounts that has them. Subscribe once for each
     * chart, and name the account or the source its history is read from: the bars of two sources differ.
     *
     * @param timeframe how long each bar is ({@code BarTimeframe._5M})
     * @param symbols the symbols, in the spellings of the REST routes ({@code AAPL}, {@code BTC-USD}, {@code ESZ2026}); at least one
     * @return the subscription
     * @throws TradersPostInvalidArgumentException when there is no timeframe or no symbol
     */
    public static StreamSubscription bars(BarTimeframe timeframe, String... symbols) {
        return bars(timeframe, Arrays.asList(symbols));
    }

    /**
     * The candlestick bars of these symbols.
     *
     * @param timeframe how long each bar is
     * @param symbols the symbols, at least one
     * @return the subscription
     * @throws TradersPostInvalidArgumentException when there is no timeframe or no symbol
     */
    public static StreamSubscription bars(BarTimeframe timeframe, Collection<String> symbols) {
        if (timeframe == null) {
            throw new TradersPostInvalidArgumentException("A timeframe is required.");
        }
        if (symbols.isEmpty()) {
            throw new TradersPostInvalidArgumentException("At least one symbol is required.");
        }
        return new StreamSubscription(StreamEndpoint.MARKET, Collections.singletonList("bars"), new ArrayList<>(symbols), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), null, timeframe, null);
    }

    /**
     * The orders and the positions of all your accounts, including accounts connected later.
     *
     * @return the subscription
     */
    public static StreamSubscription ordersAndPositions() {
        return new StreamSubscription(StreamEndpoint.TRADING, Arrays.asList("orders", "positions"), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), null, null, null);
    }

    /**
     * The orders of all your accounts.
     *
     * @return the subscription
     */
    public static StreamSubscription orders() {
        return new StreamSubscription(StreamEndpoint.TRADING, Collections.singletonList("orders"), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), null, null, null);
    }

    /**
     * The positions of all your accounts.
     *
     * @return the subscription
     */
    public static StreamSubscription positions() {
        return new StreamSubscription(StreamEndpoint.TRADING, Collections.singletonList("positions"), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), null, null, null);
    }

    /**
     * The app events of your TradersPost account, such as signals and trades (scope {@code stream:events}). They belong to the account
     * and not to a broker connection, so there are no accounts, symbols or sources to name. Events that happen while you are not
     * connected are not sent later. Not to be confused with {@link #events(String...)}, which narrows the events of orders.
     *
     * @param channels the channels ({@code signals}, {@code trades}, or one added later: the server refuses one it does not know);
     *     none for {@code signals} and {@code trades}
     * @return the subscription
     */
    public static StreamSubscription appEvents(String... channels) {
        List<String> named = channels.length == 0 ? Arrays.asList("signals", "trades") : new ArrayList<>(Arrays.asList(channels));
        return new StreamSubscription(StreamEndpoint.EVENTS, named, Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), Collections.<String>emptyList(), null, null, null);
    }

    /**
     * Takes the quotes or the bars from these market data feeds of TradersPost ({@code massive}, {@code traderspost}; the {@code hello} of the market
     * socket lists them) too, or instead of an account's. Naming only sources leaves the accounts empty, so this works with no account
     * at all: they arrive with {@link StreamContext#getSource()} set and no account. (A TradersPost Paper account streams quotes itself, tagged
     * with its own id, so it needs no source.)
     *
     * @param sources the ids of the feeds
     * @return a copy of this subscription that also names them
     * @throws TradersPostInvalidArgumentException when the list is empty
     */
    public StreamSubscription sources(String... sources) {
        requireSome(sources, "sources");
        return new StreamSubscription(endpoint, channels, symbols, new ArrayList<>(Arrays.asList(sources)), accounts, assetClasses, events, minIntervalMs, timeframe, session);
    }

    /**
     * Narrows the subscription to some connection accounts (by their ids) instead of all of them.
     *
     * @param connectionAccountIds the ids
     * @return a copy of this subscription that names them
     * @throws TradersPostInvalidArgumentException when the list is empty
     */
    public StreamSubscription accounts(String... connectionAccountIds) {
        requireSome(connectionAccountIds, "accounts");
        // The API takes an id in any case, the gateway compares it as it is written: in lower case.
        List<String> ids = new ArrayList<>();
        for (String id : connectionAccountIds) {
            ids.add(id == null ? null : id.toLowerCase(Locale.ROOT));
        }
        return new StreamSubscription(endpoint, channels, symbols, sources, ids, assetClasses, events, minIntervalMs, timeframe, session);
    }

    /**
     * Narrows the orders and positions to some asset classes ({@code us_equity}, {@code option}, {@code crypto}...: the values of {@code AssetClass}).
     *
     * @param classes the asset classes
     * @return a copy of this subscription that names them
     * @throws TradersPostInvalidArgumentException when the list is empty
     */
    public StreamSubscription assetClasses(String... classes) {
        requireSome(classes, "assetClasses");
        return new StreamSubscription(endpoint, channels, symbols, sources, accounts, new ArrayList<>(Arrays.asList(classes)), events, minIntervalMs, timeframe, session);
    }

    /**
     * Narrows the orders to some events ({@code filled}, {@code canceled}...); positions are not narrowed by it.
     *
     * @param orderEvents the events
     * @return a copy of this subscription that names them
     * @throws TradersPostInvalidArgumentException when the list is empty
     */
    public StreamSubscription events(String... orderEvents) {
        requireSome(orderEvents, "events");
        return new StreamSubscription(endpoint, channels, symbols, sources, accounts, assetClasses, new ArrayList<>(Arrays.asList(orderEvents)), minIntervalMs, timeframe, session);
    }

    /**
     * Asks for at most one quote per symbol in this many milliseconds (0 to 60000), so a slow consumer is not flooded.
     *
     * @param milliseconds the interval
     * @return a copy of this subscription that asks for it
     */
    public StreamSubscription minIntervalMs(int milliseconds) {
        return new StreamSubscription(endpoint, channels, symbols, sources, accounts, assetClasses, events, milliseconds, timeframe, session);
    }

    /**
     * The hours the bars of a stock cover: {@code REGULAR} (what the API sends when this is left out) or {@code EXTENDED}. Other markets
     * have one session. Only bars have it: it changes nothing for other subscriptions.
     *
     * @param hours the session
     * @return a copy of this subscription that asks for it
     */
    public StreamSubscription session(BarSessionChoice hours) {
        return new StreamSubscription(endpoint, channels, symbols, sources, accounts, assetClasses, events, minIntervalMs, timeframe, hours);
    }

    // An empty list is left out of the command, which the gateway reads as no filter: every account, live ones included (and for sources, no feed).
    private static void requireSome(String[] values, String what) {
        if (values.length == 0) {
            throw new TradersPostInvalidArgumentException("An empty " + what + " list is refused: name at least one, or leave " + what + "(...) out.");
        }
    }

    /**
     * The endpoint that carries what this asks for.
     *
     * @return the endpoint
     */
    public StreamEndpoint getEndpoint() {
        return endpoint;
    }

    /** What it asks for, to name it in a message. */
    String describe() {
        return String.join(" and ", channels) + (symbols.isEmpty() ? "" : " " + String.join(", ", symbols));
    }

    /** The ids of the accounts it is narrowed to; empty for all. */
    List<String> accountFilter() {
        return accounts;
    }

    boolean namesSources() {
        return !sources.isEmpty();
    }

    /** The JSON of the subscribe command with this id, for these of its accounts. */
    String command(String id, List<String> accounts) {
        ObjectNode command = JSON.createObjectNode();
        command.put("op", "subscribe");
        command.put("id", id);
        array(command.putArray("channels"), channels);
        if (!symbols.isEmpty()) {
            array(command.putArray("symbols"), symbols);
        }
        if (!sources.isEmpty()) {
            array(command.putArray("sources"), sources);
        }
        if (!accounts.isEmpty()) {
            ArrayNode list = command.putArray("accounts");
            for (String account : accounts) {
                list.addObject().put("connection_account_id", account);
            }
        }
        if (!assetClasses.isEmpty()) {
            array(command.putArray("asset_classes"), assetClasses);
        }
        if (!events.isEmpty()) {
            array(command.putArray("events"), events);
        }
        if (minIntervalMs != null) {
            command.put("min_interval_ms", minIntervalMs);
        }
        if (timeframe != null) {
            command.put("timeframe", timeframe.getValue());
            if (session != null) {
                command.put("session", session.getValue());
            }
        }
        return command.toString();
    }

    private static void array(ArrayNode into, List<String> values) {
        for (String value : values) {
            into.add(value);
        }
    }
}
