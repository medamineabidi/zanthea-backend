-- ============================================================
-- Migration 0011: Repair corrupted provider identity
-- Any asset row where provider = "" OR provider_id = "" must be
-- repaired by inferring the correct provider from symbol/asset_type.
-- ============================================================
-- Step 1: Crypto assets -> CoinGecko (with known coin IDs)
UPDATE assets
SET    provider = 'CoinGecko', provider_id = 'bitcoin'
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  asset_type = 'Crypto' AND symbol = 'BTC';

UPDATE assets
SET    provider = 'CoinGecko', provider_id = 'ethereum'
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  asset_type = 'Crypto' AND symbol = 'ETH';

UPDATE assets
SET    provider = 'CoinGecko', provider_id = 'dogecoin'
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  asset_type = 'Crypto' AND symbol = 'DOGE';

UPDATE assets
SET    provider = 'CoinGecko', provider_id = 'cardano'
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  asset_type = 'Crypto' AND symbol = 'ADA';

UPDATE assets
SET    provider = 'CoinGecko', provider_id = 'solana'
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  asset_type = 'Crypto' AND symbol = 'SOL';

UPDATE assets
SET    provider = 'CoinGecko', provider_id = 'ripple'
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  asset_type = 'Crypto' AND symbol = 'XRP';

UPDATE assets
SET    provider = 'CoinGecko', provider_id = 'litecoin'
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  asset_type = 'Crypto' AND symbol = 'LTC';

-- Step 2: Stocks and ETFs -> TwelveData (provider_id = symbol)
UPDATE assets
SET    provider = 'TwelveData', provider_id = symbol
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  asset_type IN ('Stock', 'ETF')
  AND  provider_id = '';

-- Step 3: Commodities -> TwelveData (provider_id = symbol)
UPDATE assets
SET    provider = 'TwelveData', provider_id = symbol
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  asset_type = 'Commodity';

-- Step 4: Any remaining empty provider rows -> TwelveData as a safe default
UPDATE assets
SET    provider = 'TwelveData', provider_id = symbol
WHERE  (provider = '' OR provider_id = '' OR provider IS NULL OR provider_id IS NULL)
  AND  provider_id = '';

-- Step 5: Log any rows that still have empty provider after the above repairs
-- (These will be visible in backend logs when the route tries to resolve them.)
