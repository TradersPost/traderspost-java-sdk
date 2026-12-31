package io.traderspost.stream;

import io.traderspost.model.StreamChannel;
import io.traderspost.model.TradingMode;
import java.util.List;

/** A connection account the credential may stream from here on. */
public final class AddedAccount {
    private final String connectionAccountId;
    private final TradingMode mode;
    private final String brokerSlug;
    private final String platformBrokerSlug;
    private final List<StreamChannel> channels;

    AddedAccount(String connectionAccountId, TradingMode mode, String brokerSlug, String platformBrokerSlug, List<StreamChannel> channels) {
        this.connectionAccountId = connectionAccountId;
        this.mode = mode;
        this.brokerSlug = brokerSlug;
        this.platformBrokerSlug = platformBrokerSlug;
        this.channels = channels;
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
     * The broker the user sees, such as {@code topstep}.
     *
     * @return the slug
     */
    public String getBrokerSlug() {
        return brokerSlug;
    }

    /**
     * The platform that carries the account's streams, such as {@code projectx} for {@code topstep}.
     *
     * @return the slug
     */
    public String getPlatformBrokerSlug() {
        return platformBrokerSlug;
    }

    /**
     * The channels this endpoint carries for it.
     *
     * @return the channels, empty when there are none
     */
    public List<StreamChannel> getChannels() {
        return channels;
    }

    @Override
    public String toString() {
        return "AddedAccount(connectionAccountId=" + connectionAccountId + ", mode=" + mode + ", brokerSlug=" + brokerSlug + ", platformBrokerSlug=" + platformBrokerSlug + ", channels=" + channels + ")";
    }
}
