use serde::{Deserialize, Serialize};

use crate::models::currency::CurrencyCode;

/// A monetary value with its source currency and unit.
///
/// This is the foundational type for Phase 1 — it captures
/// *what the number actually is* without performing any FX conversion.
///
/// Example: `MoneyValue { value: 425.5, currency: Some(CurrencyCode::NOK), unit: MoneyUnit::Standard }`
/// represents 425.5 NOK — a Norwegian krone amount.
///
/// Example: `MoneyValue { value: 3591.0, currency: Some(CurrencyCode::GBP), unit: MoneyUnit::Minor }`
/// represents 3591 pence (= £35.91) — a London-quoted price in pence.
///
/// Phase 1 does NOT perform FX conversion. Phase 2 will add a
/// `convert_to(CurrencyCode::USD)` method.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MoneyValue {
    /// The raw numeric value as returned by the provider.
    pub value: f64,
    /// The source/listing currency of this value.
    ///
    /// `None` when the provider does not disclose the currency.
    /// `Some(CurrencyCode::Unknown)` when we cannot determine it.
    /// This is NEVER silently assumed to be USD.
    pub currency: Option<CurrencyCode>,
    /// The unit of the value.
    pub unit: MoneyUnit,
}

/// The unit scale of a monetary value.
///
/// `Standard` = the primary/major unit (e.g., GBP, NOK, USD).
/// `Minor` = the minor/subunit (e.g., pence, øre, cents).
///
/// This distinction is critical: 3591 GBX (pence) is NOT the same
/// as 3591 GBP. They differ by a factor of 100.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MoneyUnit {
    /// Standard (major) unit. Most prices are in this unit.
    Standard,
    /// Minor (subunit) unit. E.g., pence for GBP, øre for NOK/DKK,
    /// cents for USD/EUR (though prices are usually in the major unit).
    Minor,
}

impl Default for MoneyUnit {
    fn default() -> Self {
        Self::Standard
    }
}

impl MoneyUnit {
    /// Returns the string representation used for SQLite persistence.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Minor => "minor",
        }
    }

    /// Parse a `MoneyUnit` from its SQLite representation.
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "standard" => Some(Self::Standard),
            "minor" => Some(Self::Minor),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn money_value_with_currency() {
        let mv = MoneyValue {
            value: 425.5,
            currency: Some(CurrencyCode::NOK),
            unit: MoneyUnit::Standard,
        };
        assert_eq!(mv.value, 425.5);
        assert_eq!(mv.currency, Some(CurrencyCode::NOK));
        assert_eq!(mv.unit, MoneyUnit::Standard);
    }

    #[test]
    fn money_value_unknown_currency() {
        let mv = MoneyValue {
            value: 100.0,
            currency: None,
            unit: MoneyUnit::Standard,
        };
        assert_eq!(mv.currency, None);
    }

    #[test]
    fn money_value_roundtrip_serde() {
        let mv = MoneyValue {
            value: 3591.0,
            currency: Some(CurrencyCode::GBP),
            unit: MoneyUnit::Minor,
        };
        let json = serde_json::to_string(&mv).unwrap();
        let decoded: MoneyValue = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.value, 3591.0);
        assert_eq!(decoded.currency, Some(CurrencyCode::GBP));
        assert_eq!(decoded.unit, MoneyUnit::Minor);
    }

    #[test]
    fn money_value_distinguishes_currency() {
        let nok = MoneyValue {
            value: 425.5,
            currency: Some(CurrencyCode::NOK),
            unit: MoneyUnit::Standard,
        };
        let usd = MoneyValue {
            value: 425.5,
            currency: Some(CurrencyCode::USD),
            unit: MoneyUnit::Standard,
        };
        assert_ne!(nok.currency, usd.currency);
    }

    #[test]
    fn money_value_distinguishes_unit() {
        let standard = MoneyValue {
            value: 3591.0,
            currency: Some(CurrencyCode::GBP),
            unit: MoneyUnit::Standard,
        };
        let minor = MoneyValue {
            value: 3591.0,
            currency: Some(CurrencyCode::GBP),
            unit: MoneyUnit::Minor,
        };
        assert_ne!(standard.unit, minor.unit);
    }
}
