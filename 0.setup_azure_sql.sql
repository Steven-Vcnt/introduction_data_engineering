CREATE TABLE dbo.transactions (
    trade_id   INT           IDENTITY(1,1) PRIMARY KEY,
    trade_date DATE          NOT NULL DEFAULT CAST(SYSUTCDATETIME() AS DATE),
    ticker     VARCHAR(10)   NOT NULL,
    side       VARCHAR(4)    NOT NULL CHECK (side IN ('BUY', 'SELL')),
    shares     DECIMAL(18,4) NOT NULL CHECK (shares > 0)
);
GO