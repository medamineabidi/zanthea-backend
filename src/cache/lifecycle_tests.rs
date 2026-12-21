#[cfg(test)]
mod tests {
    use crate::cache::metadata_cache::MetadataCache;
    use crate::cache::quote_cache::QuoteCache;
    use crate::cache::{HistoricalCache, MarketCache};
    use crate::models::{
        AssetMetadata, MarketQuote, asset_metadata::AssetClass,
        asset_price_history::HistoricalCandle,
    };
    use chrono::Utc;

    #[tokio::test]
    async fn range_separation_different_keys() {
        let cache = HistoricalCache::new();
        let ttl = 86400;

        cache
            .put(
                "BTC".into(),
                "CoinGecko".into(),
                "bitcoin".into(),
                "Crypto".into(),
                "2026-07-21".into(),
                "2026-07-21".into(),
                vec![HistoricalCandle {
                    timestamp: "2026-07-21".into(),
                    open: 65000.0,
                    high: 65000.0,
                    low: 65000.0,
                    close: 65000.0,
                    volume: None,
                }],
                ttl,
            )
            .await;
        cache
            .put(
                "BTC".into(),
                "CoinGecko".into(),
                "bitcoin".into(),
                "Crypto".into(),
                "2026-07-14".into(),
                "2026-07-21".into(),
                vec![HistoricalCandle {
                    timestamp: "2026-07-14".into(),
                    open: 66000.0,
                    high: 66000.0,
                    low: 66000.0,
                    close: 66000.0,
                    volume: None,
                }],
                ttl,
            )
            .await;
        cache
            .put(
                "BTC".into(),
                "CoinGecko".into(),
                "bitcoin".into(),
                "Crypto".into(),
                "2026-07-01".into(),
                "2026-07-31".into(),
                vec![HistoricalCandle {
                    timestamp: "2026-07-01".into(),
                    open: 64000.0,
                    high: 64000.0,
                    low: 64000.0,
                    close: 64000.0,
                    volume: None,
                }],
                ttl,
            )
            .await;

        assert!(
            cache
                .get(
                    "BTC",
                    "CoinGecko",
                    "bitcoin",
                    "Crypto",
                    "2026-07-21",
                    "2026-07-21"
                )
                .await
                .is_some()
        );
        assert!(
            cache
                .get(
                    "BTC",
                    "CoinGecko",
                    "bitcoin",
                    "Crypto",
                    "2026-07-14",
                    "2026-07-21"
                )
                .await
                .is_some()
        );
        assert!(
            cache
                .get(
                    "BTC",
                    "CoinGecko",
                    "bitcoin",
                    "Crypto",
                    "2026-07-01",
                    "2026-07-31"
                )
                .await
                .is_some()
        );

        let stats = cache.stats().await;
        assert_eq!(stats.entries, 3, "different ranges are separate keys");
    }

    #[tokio::test]
    async fn ttl_expiration_triggers_refetch() {
        let cache = HistoricalCache::new();

        cache
            .put(
                "BTC".into(),
                "CoinGecko".into(),
                "bitcoin".into(),
                "Crypto".into(),
                "2026-07-21".into(),
                "2026-07-21".into(),
                vec![HistoricalCandle {
                    timestamp: "2026-07-21".into(),
                    open: 65000.0,
                    high: 65000.0,
                    low: 65000.0,
                    close: 65000.0,
                    volume: None,
                }],
                0,
            )
            .await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let result = cache
            .get(
                "BTC",
                "CoinGecko",
                "bitcoin",
                "Crypto",
                "2026-07-21",
                "2026-07-21",
            )
            .await;
        assert!(result.is_none(), "expired entry must not be returned");
    }

    #[tokio::test]
    async fn metadata_cache_hit_after_miss() {
        let cache = MetadataCache::new(86400);

        let meta = AssetMetadata {
            ticker: "BTC".into(),
            name: "Bitcoin".into(),
            provider: "CoinGecko".into(),
            provider_id: "bitcoin".into(),
            asset_class: AssetClass::Crypto,
            exchange: "CCCAGG".into(),
            ath: Some(73800.0),
            atl: Some(67.0),
            ..Default::default()
        };

        assert!(
            cache
                .get("", "CoinGecko", "bitcoin", "Crypto")
                .await
                .is_none(),
            "should miss before put"
        );
        cache.put(meta).await;
        assert!(
            cache
                .get("", "CoinGecko", "bitcoin", "Crypto")
                .await
                .is_some(),
            "should hit after put"
        );
    }

    #[tokio::test]
    async fn quote_cache_hit_after_miss() {
        let cache = QuoteCache::new(86400);

        let quote = MarketQuote {
            ticker: "BTC".into(),
            current_price: 65000.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        assert!(
            cache.get("BTC", "", "", "").await.is_none(),
            "should miss before put"
        );
        cache.put(quote.clone(), "", "", "").await;
        assert!(
            cache.get("BTC", "", "", "").await.is_some(),
            "should hit after put"
        );
    }

    #[tokio::test]
    async fn stale_app_reopening_expires_entries() {
        let cache = HistoricalCache::new();

        cache
            .put(
                "BTC".into(),
                "CoinGecko".into(),
                "bitcoin".into(),
                "Crypto".into(),
                "2026-07-01".into(),
                "2026-07-01".into(),
                vec![HistoricalCandle {
                    timestamp: "2026-07-01".into(),
                    open: 65000.0,
                    high: 65000.0,
                    low: 65000.0,
                    close: 65000.0,
                    volume: None,
                }],
                0,
            )
            .await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        assert!(
            cache
                .get(
                    "BTC",
                    "CoinGecko",
                    "bitcoin",
                    "Crypto",
                    "2026-07-01",
                    "2026-07-01"
                )
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn memory_growth_tracking() {
        let cache = MarketCache::new();

        for i in 0..10u64 {
            let ticker = format!("COIN{}", i);
            let meta = AssetMetadata {
                ticker: ticker.clone(),
                name: format!("Coin {}", i),
                provider: "CoinGecko".into(),
                provider_id: format!("coin-{}", i),
                asset_class: AssetClass::Crypto,
                exchange: "CCCAGG".into(),
                ath: None,
                atl: None,
                ..Default::default()
            };
            cache.metadata.put(meta).await;

            let quote = MarketQuote {
                ticker: ticker.clone(),
                current_price: 1000.0 + i as f64,
                previous_close: None,
                market_cap: None,
                volume_24h: None,
                change_percent_24h: None,
                retrieved_at: Utc::now(),
                currency: None,
                unit: crate::models::money_value::MoneyUnit::Standard,
                volume_currency: None,
                market_cap_currency: None,
                provider: String::new(),
                provider_id: String::new(),
            };
            cache
                .quotes
                .put(quote, "CoinGecko", &format!("coin-{}", i), "Crypto")
                .await;

            cache
                .historical
                .put(
                    ticker,
                    "CoinGecko".into(),
                    format!("coin-{}", i),
                    "Crypto".into(),
                    "2026-07-01".into(),
                    "2026-07-30".into(),
                    vec![HistoricalCandle {
                        timestamp: "2026-07-01".into(),
                        open: 1000.0 + i as f64,
                        high: 1000.0 + i as f64,
                        low: 1000.0 + i as f64,
                        close: 1000.0 + i as f64,
                        volume: None,
                    }],
                    86400,
                )
                .await;
        }

        let stats = cache.stats().await;
        assert_eq!(stats.metadata.entries, 10);
        assert_eq!(stats.quotes.entries, 10);
        assert_eq!(stats.historical.entries, 10);
    }

    #[tokio::test]
    async fn historical_coalescing_only_one_fetch() {
        let cache = HistoricalCache::new();
        let ttl = 86400;

        let fetch_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch_count_clone = fetch_count.clone();

        let fut1 = cache.get_or_insert(
            "BTC",
            "CoinGecko",
            "bitcoin",
            "Crypto",
            "2026-07-01",
            "2026-07-01",
            ttl,
            {
                let fetch_count = fetch_count_clone.clone();
                move || {
                    let fetch_count = fetch_count.clone();
                    async move {
                        fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        Ok(vec![HistoricalCandle {
                            timestamp: "2026-07-01".into(),
                            open: 65000.0,
                            high: 65000.0,
                            low: 65000.0,
                            close: 65000.0,
                            volume: None,
                        }])
                    }
                }
            },
        );

        let fut2 = cache.get_or_insert(
            "BTC",
            "CoinGecko",
            "bitcoin",
            "Crypto",
            "2026-07-01",
            "2026-07-01",
            ttl,
            {
                let fetch_count = fetch_count_clone.clone();
                move || {
                    let fetch_count = fetch_count.clone();
                    async move {
                        fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        panic!("second fetch should not run");
                    }
                }
            },
        );

        let (r1, r2) = tokio::join!(fut1, fut2);
        assert!(r1.is_ok());
        assert!(r2.is_ok());
        assert_eq!(fetch_count.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn quote_coalescing_only_one_fetch() {
        let cache = QuoteCache::new(86400);

        let fetch_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch_count_clone = fetch_count.clone();

        let fut1 = cache.get_or_insert("BTC", "", "", "Crypto", {
            let fetch_count = fetch_count_clone.clone();
            move || {
                let fetch_count = fetch_count.clone();
                async move {
                    fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    Ok(MarketQuote {
                        ticker: "BTC".into(),
                        current_price: 65000.0,
                        previous_close: None,
                        market_cap: None,
                        volume_24h: None,
                        change_percent_24h: None,
                        retrieved_at: Utc::now(),
                        currency: None,
                        unit: crate::models::money_value::MoneyUnit::Standard,
                        volume_currency: None,
                        market_cap_currency: None,
                    
                        provider: String::new(),
                        provider_id: String::new(),})
                }
            }
        });

        let fut2 = cache.get_or_insert("BTC", "", "", "Crypto", {
            let fetch_count = fetch_count_clone.clone();
            move || {
                let fetch_count = fetch_count.clone();
                async move {
                    fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    panic!("second fetch should not run");
                }
            }
        });

        let (r1, r2) = tokio::join!(fut1, fut2);
        assert!(r1.is_ok());
        assert!(r2.is_ok());
        assert_eq!(fetch_count.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn error_cache_prevents_immediate_retry() {
        let cache = HistoricalCache::new();

        let result = cache
            .get_or_insert(
                "BTC",
                "CoinGecko",
                "bitcoin",
                "Crypto",
                "2026-07-01",
                "2026-07-01",
                86400,
                || async move { Err("rate limited".to_string()) },
            )
            .await;
        assert!(result.is_err());

        let cached_err = cache
            .get_error(&HistoricalCache::make_key(
                "BTC",
                "CoinGecko",
                "bitcoin",
                "Crypto",
                "2026-07-01",
                "2026-07-01",
            ))
            .await;
        assert_eq!(cached_err, Some("rate limited".to_string()));

        let result2 = cache
            .get_or_insert(
                "BTC",
                "CoinGecko",
                "bitcoin",
                "Crypto",
                "2026-07-01",
                "2026-07-01",
                86400,
                || async move { panic!("should not retry immediately") },
            )
            .await;
        assert!(result2.is_err());
    }
}

