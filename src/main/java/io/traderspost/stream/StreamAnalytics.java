package io.traderspost.stream;

/** The saved Analytics results of your TradersPost account, as an app event names them. */
public final class StreamAnalytics {
    private final String id;

    StreamAnalytics(String id) {
        this.id = id;
    }

    /**
     * The id of the account.
     *
     * @return the id
     */
    public String getId() {
        return id;
    }

    @Override
    public String toString() {
        return "StreamAnalytics(id=" + id + ")";
    }
}
