-- Migration 0036: Preserve volume_currency in quote tables
--
-- Volume semantics are provider-dependent:
-- - CoinGecko: monetary volume in USD
-- - TwelveData, Finnhub, AlphaVantage, Massive/Polygon: share/base-unit count (no currency)
--
-- Previously `volume` was stored alongside monetary `currency`/`unit` fields,
-- causing share-count volume to be displayed as if it were in the quote's
-- source currency. This migration adds a nullable `volume_currency` column
-- to both quote tables so consumers can distinguish monetary volume (e.g. USD)
-- from share/base-unit volume (NULL).

ALTER TABLE latest_quotes ADD COLUMN volume_currency TEXT;
ALTER TABLE market_quotes_cache ADD COLUMN volume_currency TEXT;
