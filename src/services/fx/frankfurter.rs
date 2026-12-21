use serde::Deserialize;

/// Response from Frankfurter current rate endpoint.
///
/// GET https://api.frankfurter.app/latest?from=USD&to=NOK
/// Response: {"amount":1.0,"base":"USD","date":"2026-09-11","rates":{"NOK":9.2999}}
#[derive(Debug, Deserialize)]
pub struct FrankfurterCurrentResponse {
    pub amount: f64,
    pub base: String,
    pub date: String,
    pub rates: std::collections::HashMap<String, f64>,
}

/// Response from Frankfurter historical rate endpoint.
///
/// GET https://api.frankfurter.app/2024-01-15?from=USD&to=NOK
/// Response: {"amount":1.0,"base":"USD","date":"2024-01-15","rates":{"NOK":10.5}}
#[derive(Debug, Deserialize)]
pub struct FrankfurterHistoricalResponse {
    pub amount: f64,
    pub base: String,
    pub date: String,
    pub rates: std::collections::HashMap<String, f64>,
}

/// Response from Frankfurter symbols endpoint.
///
/// GET https://api.frankfurter.app/symbols
/// Response: {"symbols":{"USD":null,"EUR":null,...}}
#[derive(Debug, Deserialize)]
pub struct FrankfurterSymbolsResponse {
    pub symbols: std::collections::HashMap<String, Option<String>>,
}
