-- 1. Portfolios ($100,000 starter cash)

CREATE TABLE dbo.latest_prices (
    ticker      VARCHAR(16)   PRIMARY KEY,
    close_price DECIMAL(18,4) NOT NULL CHECK (close_price > 0),
    price_date  DATE          NOT NULL
);
GO

CREATE TABLE dbo.portfolio (
    cash_balance DECIMAL(18,2) NOT NULL CHECK (cash_balance >= 0)
);
GO

CREATE TABLE dbo.holdings (
    ticker   VARCHAR(16)   PRIMARY KEY,
    shares   DECIMAL(18,6) NOT NULL CHECK (shares >= 0),
    avg_cost DECIMAL(18,4) NOT NULL DEFAULT 0
);
GO

CREATE TABLE dbo.transactions (
    transaction_id INT IDENTITY(1,1) PRIMARY KEY,
    ticker         VARCHAR(16)   NOT NULL,
    side           VARCHAR(4)    NOT NULL CHECK (side IN ('BUY', 'SELL')),
    shares         DECIMAL(18,6) NOT NULL CHECK (shares > 0),
    price          DECIMAL(18,4) NOT NULL CHECK (price > 0),
    trade_date     DATE          NOT NULL
);
GO

CREATE OR ALTER PROCEDURE dbo.sp_trade
    @ticker VARCHAR(16),
    @side   VARCHAR(4),
    @shares DECIMAL(18,6)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    SET @ticker = UPPER(@ticker);
    SET @side   = UPPER(@side);

    DECLARE @price DECIMAL(18,4), @dt DATE;
    SELECT @price = close_price, @dt = price_date FROM dbo.latest_prices WHERE ticker = @ticker;
    IF @price IS NULL THROW 50000, 'Ticker not found in latest_prices.', 1;

    DECLARE @total DECIMAL(18,2) = ROUND(@shares * @price, 2);
    DECLARE @cash  DECIMAL(18,2) = (SELECT TOP 1 cash_balance FROM dbo.portfolio);
    DECLARE @held  DECIMAL(18,6) = ISNULL((SELECT shares FROM dbo.holdings WHERE ticker = @ticker), 0);

    IF @side = 'BUY'  AND @cash < @total  THROW 50001, 'Not enough cash.', 1;
    IF @side = 'SELL' AND @held < @shares THROW 50002, 'Not enough shares.', 1;

    BEGIN TRAN;
        IF @side = 'BUY'
        BEGIN
            UPDATE dbo.portfolio SET cash_balance = cash_balance - @total;
            MERGE dbo.holdings AS h
            USING (SELECT @ticker AS ticker) AS s
            ON h.ticker = s.ticker
            WHEN MATCHED THEN UPDATE SET
                avg_cost = (h.shares * h.avg_cost + @total) / (h.shares + @shares),
                shares   = h.shares + @shares
            WHEN NOT MATCHED THEN INSERT (ticker, shares, avg_cost)
                VALUES (@ticker, @shares, @price);
        END
        ELSE
        BEGIN
            UPDATE dbo.portfolio SET cash_balance = cash_balance + @total;
            UPDATE dbo.holdings SET shares = shares - @shares WHERE ticker = @ticker;
        END

        INSERT INTO dbo.transactions (ticker, side, shares, price, trade_date)
        VALUES (@ticker, @side, @shares, @price, @dt);
    COMMIT;
END;
GO
