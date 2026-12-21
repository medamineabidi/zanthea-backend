use serde::{Deserialize, Serialize};

/// ISO-4217-style currency code.
///
/// Used to represent the *source/listing* currency of a monetary value.
/// This is NOT the accounting currency — Zanthea's accounting currency
/// is separately USD.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CurrencyCode {
    USD,
    EUR,
    GBP,
    NOK,
    JPY,
    CHF,
    CAD,
    AUD,
    SEK,
    DKK,
    CNY,
    KRW,
    INR,
    BRL,
    MXN,
    NZD,
    SGD,
    HKD,
    ZAR,
    TRY,
    RUB,
    PLN,
    CZK,
    HUF,
    NIS,
    THB,
    MYR,
    IDR,
    PHP,
    VND,
    ILS,
    AED,
    SAR,
    QAR,
    KWD,
    BHD,
    OMR,
    JOD,
    LBP,
    EGP,
    /// Minor unit (pence).
    GBX,
    /// Unknown or undetermined currency.
    ///
    /// When a provider gives a monetary number but we genuinely cannot
    /// establish its currency, this is used rather than silently
    /// assuming USD.
    Unknown,
}

impl CurrencyCode {
    /// Returns the ISO 4217 three-letter code.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::USD => "USD",
            Self::EUR => "EUR",
            Self::GBP => "GBP",
            Self::NOK => "NOK",
            Self::JPY => "JPY",
            Self::CHF => "CHF",
            Self::CAD => "CAD",
            Self::AUD => "AUD",
            Self::SEK => "SEK",
            Self::DKK => "DKK",
            Self::CNY => "CNY",
            Self::KRW => "KRW",
            Self::INR => "INR",
            Self::BRL => "BRL",
            Self::MXN => "MXN",
            Self::NZD => "NZD",
            Self::SGD => "SGD",
            Self::HKD => "HKD",
            Self::ZAR => "ZAR",
            Self::TRY => "TRY",
            Self::RUB => "RUB",
            Self::PLN => "PLN",
            Self::CZK => "CZK",
            Self::HUF => "HUF",
            Self::NIS => "NIS",
            Self::THB => "THB",
            Self::MYR => "MYR",
            Self::IDR => "IDR",
            Self::PHP => "PHP",
            Self::VND => "VND",
            Self::ILS => "ILS",
            Self::AED => "AED",
            Self::SAR => "SAR",
            Self::QAR => "QAR",
            Self::KWD => "KWD",
            Self::BHD => "BHD",
            Self::OMR => "OMR",
            Self::JOD => "JOD",
            Self::LBP => "LBP",
            Self::EGP => "EGP",
            Self::GBX => "GBX",
            Self::Unknown => "Unknown",
        }
    }

    /// Returns true when the currency is a real ISO-4217 code, not `Unknown`.
    pub fn is_known(&self) -> bool {
        *self != Self::Unknown
    }

    /// Parse a currency code from an ISO 4217 string (case-insensitive).
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_uppercase().as_str() {
            "USD" => Some(Self::USD),
            "EUR" => Some(Self::EUR),
            "GBP" => Some(Self::GBP),
            "NOK" => Some(Self::NOK),
            "JPY" => Some(Self::JPY),
            "CHF" => Some(Self::CHF),
            "CAD" => Some(Self::CAD),
            "AUD" => Some(Self::AUD),
            "SEK" => Some(Self::SEK),
            "DKK" => Some(Self::DKK),
            "CNY" => Some(Self::CNY),
            "KRW" => Some(Self::KRW),
            "INR" => Some(Self::INR),
            "BRL" => Some(Self::BRL),
            "MXN" => Some(Self::MXN),
            "NZD" => Some(Self::NZD),
            "SGD" => Some(Self::SGD),
            "HKD" => Some(Self::HKD),
            "ZAR" => Some(Self::ZAR),
            "TRY" => Some(Self::TRY),
            "RUB" => Some(Self::RUB),
            "PLN" => Some(Self::PLN),
            "CZK" => Some(Self::CZK),
            "HUF" => Some(Self::HUF),
            "NIS" => Some(Self::NIS),
            "THB" => Some(Self::THB),
            "MYR" => Some(Self::MYR),
            "IDR" => Some(Self::IDR),
            "PHP" => Some(Self::PHP),
            "VND" => Some(Self::VND),
            "ILS" => Some(Self::ILS),
            "AED" => Some(Self::AED),
            "SAR" => Some(Self::SAR),
            "QAR" => Some(Self::QAR),
            "KWD" => Some(Self::KWD),
            "BHD" => Some(Self::BHD),
            "OMR" => Some(Self::OMR),
            "JOD" => Some(Self::JOD),
            "LBP" => Some(Self::LBP),
            "EGP" => Some(Self::EGP),
            "GBX" => Some(Self::GBX),
            _ => Some(Self::Unknown),
        }
    }
}

impl Default for CurrencyCode {
    fn default() -> Self {
        Self::Unknown
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn usd_roundtrip() {
        assert_eq!(CurrencyCode::USD.as_str(), "USD");
        assert_eq!(CurrencyCode::from_str("usd"), Some(CurrencyCode::USD));
        assert_eq!(CurrencyCode::from_str("USD"), Some(CurrencyCode::USD));
    }

    #[test]
    fn nok_roundtrip() {
        assert_eq!(CurrencyCode::NOK.as_str(), "NOK");
        assert_eq!(CurrencyCode::from_str("nok"), Some(CurrencyCode::NOK));
    }

    #[test]
    fn GBX_roundtrip() {
        assert_eq!(CurrencyCode::GBX.as_str(), "GBX");
        assert_eq!(CurrencyCode::from_str("gbx"), Some(CurrencyCode::GBX));
        assert_eq!(CurrencyCode::from_str("GBX"), Some(CurrencyCode::GBX));
    }

    #[test]
    fn unknown_for_unrecognized() {
        assert_eq!(CurrencyCode::from_str("BOGUS"), Some(CurrencyCode::Unknown));
    }
}
