-- Migration 0037: Preserve market_cap_currency in quote tables
--
-- Market cap currency is provider-dependent:
-- - Finnhub, AlphaVantage, CoinGecko: always USD
-- - TwelveData, Massive: no market cap provided (NULL)
--
-- Previously `market_cap` was stored alongside monetary `currency`/`unit`
-- fields, causing market cap (which is in USD for Finnhub/AlphaVantage/CoinGecko)
-- to be displayed using the instrument/listing currency (e.g., EUR for ASML).
-- This migration adds a nullable `market_cap_currency` column to both
-- quote tables so consumers can distinguish USD market cap from
-- non-USD instrument currency.

ALTER TABLE latest_quotes ADD COLUMN market_cap_currency TEXT;
ALTER TABLE market_quotes_cache ADD COLUMN market_cap_currency TEXT;
