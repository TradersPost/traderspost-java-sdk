package io.traderspost.stream;

import io.traderspost.model.Bar;
import io.traderspost.model.BarList;
import io.traderspost.model.BarTimeframe;
import java.util.Objects;

/**
 * A bar of the stream: the {@link Bar} that {@code client.bars().list(...)} returns, with the series it belongs to and whether it is
 * over, so the code that draws the history draws the live bars too.
 */
public final class StreamBar extends Bar {
    private final String symbol;
    private final BarTimeframe timeframe;
    private final BarList.SessionEnum session;
    private final boolean closed;

    StreamBar(Bar bar, String symbol, BarTimeframe timeframe, BarList.SessionEnum session, boolean closed) {
        time(bar.getTime()).open(bar.getOpen()).high(bar.getHigh()).low(bar.getLow()).close(bar.getClose()).volume(bar.getVolume());
        this.symbol = symbol;
        this.timeframe = timeframe;
        this.session = session;
        this.closed = closed;
    }

    /**
     * The symbol as TradersPost reads it.
     *
     * @return the symbol, never null
     */
    public String getSymbol() {
        return symbol;
    }

    /**
     * How long the bar is.
     *
     * @return the timeframe, never null
     */
    public BarTimeframe getTimeframe() {
        return timeframe;
    }

    /**
     * The hours the series covers: {@code regular} or {@code extended} for stocks, {@code continuous} for every other market.
     *
     * @return the session, never null
     */
    public BarList.SessionEnum getSession() {
        return session;
    }

    /**
     * Whether the bar is over.
     *
     * @return false while the bar is forming
     */
    public boolean isClosed() {
        return closed;
    }

    @Override
    public boolean equals(Object other) {
        return super.equals(other) && symbol.equals(((StreamBar) other).symbol) && timeframe.equals(((StreamBar) other).timeframe)
            && session.equals(((StreamBar) other).session) && closed == ((StreamBar) other).closed;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), symbol, timeframe, session, closed);
    }

    @Override
    public String toString() {
        return "StreamBar(symbol=" + symbol + ", timeframe=" + timeframe + ", session=" + session + ", closed=" + closed + ", " + super.toString() + ")";
    }
}
