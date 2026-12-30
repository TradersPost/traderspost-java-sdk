package io.traderspost.stream;

/** A position as a snapshot of the stream carries it. Decimals are strings, as everywhere in the API. */
public final class StreamPosition {
    private final String symbol;
    private final String assetClass;
    private final String side;
    private final String quantity;
    private final String averageEntryPrice;
    private final String unrealizedPl;
    private final String marketValue;
    private final String currentPrice;
    private final String underlyingSymbol;
    private final String strikePrice;
    private final String optionType;
    private final String expirationDate;
    private final String costBasis;
    private final String lastdayPrice;
    private final String unrealizedIntradayPl;
    private final String valueCurrency;
    private final String pointValue;
    private final String minMove;
    private final String assetId;
    private final String tickerId;

    StreamPosition(String symbol, String assetClass, String side, String quantity, String averageEntryPrice, String unrealizedPl, String marketValue,
            String currentPrice, String underlyingSymbol, String strikePrice, String optionType, String expirationDate,
            String costBasis, String lastdayPrice, String unrealizedIntradayPl, String valueCurrency, String pointValue, String minMove, String assetId, String tickerId) {
        this.symbol = symbol;
        this.assetClass = assetClass;
        this.side = side;
        this.quantity = quantity;
        this.averageEntryPrice = averageEntryPrice;
        this.unrealizedPl = unrealizedPl;
        this.marketValue = marketValue;
        this.currentPrice = currentPrice;
        this.underlyingSymbol = underlyingSymbol;
        this.strikePrice = strikePrice;
        this.optionType = optionType;
        this.expirationDate = expirationDate;
        this.costBasis = costBasis;
        this.lastdayPrice = lastdayPrice;
        this.unrealizedIntradayPl = unrealizedIntradayPl;
        this.valueCurrency = valueCurrency;
        this.pointValue = pointValue;
        this.minMove = minMove;
        this.assetId = assetId;
        this.tickerId = tickerId;
    }

    /**
     * The symbol as TradersPost reads it.
     *
     * @return the symbol
     */
    public String getSymbol() {
        return symbol;
    }

    /**
     * The asset class, such as {@code us_equity}.
     *
     * @return the asset class
     */
    public String getAssetClass() {
        return assetClass;
    }

    /**
     * {@code long} or {@code short}.
     *
     * @return the side
     */
    public String getSide() {
        return side;
    }

    /**
     * The size, negative for a short.
     *
     * @return a decimal string
     */
    public String getQuantity() {
        return quantity;
    }

    /**
     * The average price the position was entered at.
     *
     * @return a decimal string
     */
    public String getAverageEntryPrice() {
        return averageEntryPrice;
    }

    /**
     * The profit or loss at the price the broker's positions carry; keep it live from the quotes.
     *
     * @return a decimal string
     */
    public String getUnrealizedPl() {
        return unrealizedPl;
    }

    /**
     * What the position is worth at that price.
     *
     * @return a decimal string
     */
    public String getMarketValue() {
        return marketValue;
    }

    /**
     * The price of one unit at the broker, null when the broker gives none.
     *
     * @return a decimal string
     */
    public String getCurrentPrice() {
        return currentPrice;
    }

    /**
     * The symbol an option is on, null when the position is not an option.
     *
     * @return the symbol
     */
    public String getUnderlyingSymbol() {
        return underlyingSymbol;
    }

    /**
     * The strike price of an option, null when the position is not an option.
     *
     * @return a decimal string
     */
    public String getStrikePrice() {
        return strikePrice;
    }

    /**
     * {@code call} or {@code put}, null when the position is not an option.
     *
     * @return the option type
     */
    public String getOptionType() {
        return optionType;
    }

    /**
     * The expiration day of an option, null when the position is not an option.
     *
     * @return a YYYY-MM-DD day
     */
    public String getExpirationDate() {
        return expirationDate;
    }

    /**
     * What the position cost, null when not known.
     *
     * @return a decimal string
     */
    public String getCostBasis() {
        return costBasis;
    }

    /**
     * The price of one unit at the previous close, null when not known.
     *
     * @return a decimal string
     */
    public String getLastdayPrice() {
        return lastdayPrice;
    }

    /**
     * The profit or loss today, null when not known.
     *
     * @return a decimal string
     */
    public String getUnrealizedIntradayPl() {
        return unrealizedIntradayPl;
    }

    /**
     * The currency the value, cost and profit or loss are in, null when not known.
     *
     * @return a currency code
     */
    public String getValueCurrency() {
        return valueCurrency;
    }

    /**
     * The value of a price move of 1 for one unit, null when not known.
     *
     * @return a decimal string
     */
    public String getPointValue() {
        return pointValue;
    }

    /**
     * The smallest price increment of the symbol, null when not known.
     *
     * @return a decimal string
     */
    public String getMinMove() {
        return minMove;
    }

    /**
     * The broker's id of the instrument, null when not known.
     *
     * @return the id
     */
    public String getAssetId() {
        return assetId;
    }

    /**
     * The id of the ticker of the symbol, null when not known.
     *
     * @return the id
     */
    public String getTickerId() {
        return tickerId;
    }

    @Override
    public String toString() {
        return "StreamPosition(symbol=" + symbol + ", side=" + side + ", quantity=" + quantity + ")";
    }
}
