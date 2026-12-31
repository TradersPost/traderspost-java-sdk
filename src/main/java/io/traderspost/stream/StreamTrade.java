package io.traderspost.stream;

/** A trade of one of your strategy subscriptions, as an app event names it. */
public final class StreamTrade {
    private final String id;
    private final String subscriptionId;
    private final String strategyId;
    private final String status;

    StreamTrade(String id, String subscriptionId, String strategyId, String status) {
        this.id = id;
        this.subscriptionId = subscriptionId;
        this.strategyId = strategyId;
        this.status = status;
    }

    /**
     * The id of the trade.
     *
     * @return the id
     */
    public String getId() {
        return id;
    }

    /**
     * The id of the strategy subscription.
     *
     * @return the id
     */
    public String getSubscriptionId() {
        return subscriptionId;
    }

    /**
     * The id of the strategy.
     *
     * @return the id
     */
    public String getStrategyId() {
        return strategyId;
    }

    /**
     * The status of the trade, such as {@code submitted}.
     *
     * @return the status
     */
    public String getStatus() {
        return status;
    }

    @Override
    public String toString() {
        return "StreamTrade(id=" + id + ", subscriptionId=" + subscriptionId + ", strategyId=" + strategyId + ", status=" + status + ")";
    }
}
