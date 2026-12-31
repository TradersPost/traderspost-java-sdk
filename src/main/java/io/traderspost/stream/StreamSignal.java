package io.traderspost.stream;

/** A signal one of your webhooks received, as an app event names it. */
public final class StreamSignal {
    private final String id;
    private final String webhookId;

    StreamSignal(String id, String webhookId) {
        this.id = id;
        this.webhookId = webhookId;
    }

    /**
     * The id of the signal.
     *
     * @return the id
     */
    public String getId() {
        return id;
    }

    /**
     * The id of the webhook that received it.
     *
     * @return the id
     */
    public String getWebhookId() {
        return webhookId;
    }

    @Override
    public String toString() {
        return "StreamSignal(id=" + id + ", webhookId=" + webhookId + ")";
    }
}
