package io.traderspost.stream;

import io.traderspost.model.TradingMode;

/** A connection account the credential may no longer stream. */
public final class RemovedAccount {
    private final String connectionAccountId;
    private final TradingMode mode;
    private final String reason;

    RemovedAccount(String connectionAccountId, TradingMode mode, String reason) {
        this.connectionAccountId = connectionAccountId;
        this.mode = mode;
        this.reason = reason;
    }

    /**
     * The id of the connection account.
     *
     * @return the id
     */
    public String getConnectionAccountId() {
        return connectionAccountId;
    }

    /**
     * Paper or live.
     *
     * @return the mode
     */
    public TradingMode getMode() {
        return mode;
    }

    /**
     * Why, such as {@code access_removed}.
     *
     * @return the reason
     */
    public String getReason() {
        return reason;
    }

    @Override
    public String toString() {
        return "RemovedAccount(connectionAccountId=" + connectionAccountId + ", mode=" + mode + ", reason=" + reason + ")";
    }
}
