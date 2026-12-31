package io.traderspost.stream;

import io.traderspost.model.TradingMode;

/**
 * Whose a message is: a connection account (with its mode and broker), a market data feed of TradersPost, or your TradersPost account. Only
 * the getters of that one answer something.
 */
public final class StreamContext {
    private final String connectionAccountId;
    private final TradingMode mode;
    private final String brokerSlug;
    private final String platformBrokerSlug;
    private final String source;
    private final String accountId;

    StreamContext(String connectionAccountId, TradingMode mode, String brokerSlug, String platformBrokerSlug, String source, String accountId) {
        this.connectionAccountId = connectionAccountId;
        this.mode = mode;
        this.brokerSlug = brokerSlug;
        this.platformBrokerSlug = platformBrokerSlug;
        this.source = source;
        this.accountId = accountId;
    }

    /**
     * The connection account, for a message of an account.
     *
     * @return the id, or null when it is not of a connection account
     */
    public String getConnectionAccountId() {
        return connectionAccountId;
    }

    /**
     * Paper or live.
     *
     * @return the mode, or null when it is not of a connection account
     */
    public TradingMode getMode() {
        return mode;
    }

    /**
     * The broker the user sees, such as {@code topstep}.
     *
     * @return the slug, or null when it is not of a connection account
     */
    public String getBrokerSlug() {
        return brokerSlug;
    }

    /**
     * The platform that carries the account's streams, such as {@code projectx} for {@code topstep}.
     *
     * @return the slug, or null when it is not of a connection account
     */
    public String getPlatformBrokerSlug() {
        return platformBrokerSlug;
    }

    /**
     * The id of the market data feed, such as {@code massive}.
     *
     * @return the id, or null when it is not of a feed
     */
    public String getSource() {
        return source;
    }

    /**
     * The TradersPost account, for an app event and the state of the app events.
     *
     * @return the id, or null when it is of a connection account or a feed
     */
    public String getAccountId() {
        return accountId;
    }

    @Override
    public String toString() {
        if (source != null) {
            return "StreamContext(source=" + source + ")";
        }
        return accountId != null ? "StreamContext(accountId=" + accountId + ")" : "StreamContext(connectionAccountId=" + connectionAccountId + ", mode=" + mode + ", broker=" + brokerSlug + ")";
    }
}
