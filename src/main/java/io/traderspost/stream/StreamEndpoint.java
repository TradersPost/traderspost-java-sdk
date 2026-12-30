package io.traderspost.stream;

/** One of the WebSocket endpoints of the streaming API. */
public enum StreamEndpoint {
    /** Quotes and bars: the {@code /stream/market} endpoint, which needs the {@code stream:market} scope. */
    MARKET("market"),
    /** Orders and positions: the {@code /stream/trading} endpoint, which needs the {@code stream:trading} scope. */
    TRADING("trading"),
    /** App events such as signals and trades: the {@code /stream/events} endpoint, which needs the {@code stream:events} scope. */
    EVENTS("events");

    private final String path;

    StreamEndpoint(String path) {
        this.path = path;
    }

    /**
     * The name the API uses ({@code market}, {@code trading} or {@code events}).
     *
     * @return the name
     */
    public String getName() {
        return path;
    }
}
