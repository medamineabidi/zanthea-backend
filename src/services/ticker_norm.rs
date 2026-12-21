/// Uppercase and trim a ticker. This is the only generic normalization the
/// application performs. Provider-specific canonicalization lives in the
/// provider adapters themselves.
pub fn normalize(ticker: &str) -> String {
    ticker.trim().to_uppercase()
}

/// Canonical display names for well-known tickers. When a provider returns a
/// misleading or incorrect name for these symbols, the canonical name wins.
pub fn canonical_name(ticker: &str) -> Option<String> {
    match ticker.trim().to_uppercase().as_str() {
        "SPY" => Some("SPDR S&P 500 ETF Trust".to_string()),
        "GLD" => Some("SPDR Gold Trust".to_string()),
        "USO" => Some("United States Oil Fund LP".to_string()),
        "XAU" => Some("Gold".to_string()),
        "XAG" => Some("Silver".to_string()),
        "WTI" => Some("Crude Oil WTI".to_string()),
        "BRENT" => Some("Crude Oil Brent".to_string()),
        "NATGAS" => Some("Natural Gas".to_string()),
        _ => None,
    }
}

/// Normalize a raw provider asset name into a clean display name.
///
/// This is intentionally conservative: it fixes common all-caps provider
/// artifacts and removes known suffixes without trying to reconstruct
/// canonical names from scratch.
///
/// Examples:
///   `APPLE INC` → `Apple Inc.`
///   `MICROSOFT CORP` → `Microsoft Corp.`
///   `SPACE EXPLORATION TECHN-CL A` → `Space Exploration Technologies Class A`
pub fn normalize_display_name(name: &str) -> String {
    let mut s = name.trim().to_string();

    // Remove known suffixes first (before any casing logic)
    s = s
        .replace(" -CDR", "")
        .replace("-CDR", "")
        .replace(" ORD", "")
        .replace(" -ORD", "")
        .replace(" OR", "")
        .replace(" -CL A", " Class A")
        .replace(" -CL B", " Class B")
        .replace(" -CL C", " Class C")
        .replace(" -CL D", " Class D")
        .replace(" CL A", " Class A")
        .replace(" CL B", " Class B")
        .replace(" CL C", " Class C")
        .replace(" CL D", " Class D")
        .replace(" -CLASS A", " Class A")
        .replace(" -CLASS B", " Class B")
        .replace(" -CLASS C", " Class C")
        .replace(" -CLASS D", " Class D")
        .replace(" CLASS A", " Class A")
        .replace(" CLASS B", " Class B")
        .replace(" CLASS C", " Class C")
        .replace(" CLASS D", " Class D");

    // If the name already contains lowercase letters or meaningful punctuation,
    // assume it's already reasonably formatted and return it as-is.
    if s.chars().any(|c| c.is_ascii_lowercase()) {
        return s;
    }

    // Remove trailing periods that aren't part of an abbreviation
    while s.ends_with('.') && !is_known_abbrev_with_period(&s) {
        s.pop();
    }

    // Replace common all-caps words with proper casing
    let words = s
        .split(|c| c == ' ' || c == '-')
        .map(|w| fix_word(w))
        .collect::<Vec<_>>();
    s = words.join(" ");

    s = s.trim().to_string();
    s
}

/// Extract a meaningful share-class suffix from a raw provider/catalog name.
///
/// Returns `Some("Class A")`, `Some("Class B")`, etc. when the name explicitly
/// identifies a share class, or `None` when no class is present.
///
/// This is case-insensitive and handles common provider formats:
///   `ALPHABET INC-CL C`  → `Some("Class C")`
///   `META PLATFORMS INC-CLASS A` → `Some("Class A")`
///   `Apple Inc` → `None`
pub fn extract_share_class(name: &str) -> Option<String> {
    let upper = name.to_uppercase();
    let patterns = [
        ("-CLASS A", "Class A"),
        ("-CLASS B", "Class B"),
        ("-CLASS C", "Class C"),
        ("-CLASS D", "Class D"),
        ("-CL A", "Class A"),
        ("-CL B", "Class B"),
        ("-CL C", "Class C"),
        ("-CL D", "Class D"),
        (" CLASS A", "Class A"),
        (" CLASS B", "Class B"),
        (" CLASS C", "Class C"),
        (" CLASS D", "Class D"),
        (" CL A", "Class A"),
        (" CL B", "Class B"),
        (" CL C", "Class C"),
        (" CL D", "Class D"),
    ];
    for (needle, class_label) in patterns {
        if upper.contains(needle) {
            return Some(class_label.to_string());
        }
    }
    None
}

/// ALL-CAPS financial acronyms and brand names that must be preserved exactly
/// as-is during display-name normalization. Title-casing these would produce
/// incorrect or ugly output (e.g. "Spdr", "Etf", "Qqq").
const PRESERVE_UPPERCASE: &[&str] = &[
    // ETF / fund family brands
    "SPDR", "QQQ", "VOO", "IVV", "VTI", "VEA", "VWO", "IWM", "ARKK", "DIA", "EEM", "AGG", "TLT",
    "VUG", "VTV", "VXUS", "BND", "LQD", "HYG", "TIP", "MUB", "IEF", "SHY", "TLT", "SHV", "BIL",
    "SGOV", "FLOT", "PZA", "MUB", "FNB", "FDL", "FDN", "SOXX", "SMH", "XBI",
    // Instrument types
    "ETF", "ETN", "ETP", "NAV", "AUM", "IPO", "M&A", "ESG", "REIT", "NAV", "YTD", "MTD", "QTD",
    // Common tickers that are brand names
    "XAU", "XAG", "WTI", "BRENT", "NATGAS", // Other common financial acronyms
    "YTM", "YTC", "SEC", "FINRA", "NYSE", "NASDAQ", "AMEX", "ARCA", "BATS", "IEX", "CFTC", "IRS",
    "FED", "ECB", "BOE", "BOJ", "PBOC", "IMF", "WTO", "GDP", "CPI", "PPI", "PMI", "ISM", "NFP",
    "FOMC", "OPEC", "EIA", "API", "ADR", "CEF", "GDR", "REIT", "MLP", "BDC", "SPAC",
];

fn is_known_abbrev_with_period(s: &str) -> bool {
    let upper = s.to_uppercase();
    if upper.ends_with(" INC.")
        || upper.ends_with(" CORP.")
        || upper.ends_with(" LTD.")
        || upper.ends_with(" CO.")
        || upper.ends_with(" LLC.")
        || upper.ends_with(" LP.")
        || upper.ends_with(" PLC.")
        || upper.ends_with(" AG.")
        || upper.ends_with(" SA.")
        || upper.ends_with(" GMBH.")
        || upper.ends_with(" BV.")
        || upper.ends_with(" NV.")
        || upper.ends_with(" OYJ.")
        || upper.ends_with(" AB.")
        || upper.ends_with(" AS.")
        || upper.ends_with(" SAS.")
        || upper.ends_with(" SPA.")
        || upper.ends_with(" SE.")
        || upper.ends_with(" OY.")
        || upper.ends_with(" KG.")
        || upper.ends_with(" KK.")
        || upper.ends_with(" LLP.")
        || upper.ends_with(" PLLC.")
        || upper.ends_with(" PC.")
        || upper.ends_with(" PA.")
        || upper.ends_with(" DOO.")
        || upper.ends_with(" AD.")
        || upper.ends_with(" AE.")
        || upper.ends_with(" OOO.")
        || upper.ends_with(" ZAO.")
        || upper.ends_with(" JSC.")
        || upper.ends_with(" PJSC.")
    {
        return true;
    }
    matches!(
        upper.as_str(),
        "INC."
            | "CORP."
            | "LTD."
            | "CO."
            | "LLC."
            | "LP."
            | "PLC."
            | "AG."
            | "SA."
            | "GMBH."
            | "BV."
            | "NV."
            | "OYJ."
            | "AB."
            | "AS."
            | "SAS."
            | "SPA."
            | "SE."
            | "OY."
            | "KG."
            | "KK."
            | "LLP."
            | "PLLC."
            | "PC."
            | "PA."
            | "DOO."
            | "AD."
            | "AE."
            | "OOO."
            | "ZAO."
            | "JSC."
            | "PJSC."
            | "U.S."
            | "U.S.A."
            | "E.G."
            | "I.E."
            | "ETC."
    )
}

fn fix_word(word: &str) -> String {
    let upper = word.to_uppercase();

    if PRESERVE_UPPERCASE.contains(&upper.as_str()) {
        return word.to_string();
    }

    let expanded = match upper.as_str() {
        "INC" | "INC." => "Inc.",
        "CORP" | "CORP." => "Corp.",
        "LTD" | "LTD." => "Ltd.",
        "CO" | "CO." => "Co.",
        "LLC" | "LLC." => "LLC.",
        "LP" | "LP." => "LP.",
        "PLC" | "PLC." => "PLC.",
        "AG" | "AG." => "AG.",
        "SA" | "SA." => "SA.",
        "GMBH" | "GMBH." => "GmbH.",
        "BV" | "BV." => "BV.",
        "NV" | "NV." => "NV.",
        "OYJ" | "OYJ." => "OYJ.",
        "AB" | "AB." => "AB.",
        "AS" | "AS." => "AS.",
        "SAS" | "SAS." => "SAS.",
        "SPA" | "SPA." => "SPA.",
        "SE" | "SE." => "SE.",
        "OY" | "OY." => "OY.",
        "KG" | "KG." => "KG.",
        "KK" | "KK." => "KK.",
        "LLP" | "LLP." => "LLP.",
        "PLLC" | "PLLC." => "PLLC.",
        "PC" | "PC." => "PC.",
        "PA" | "PA." => "PA.",
        "DOO" | "DOO." => "DOO.",
        "AD" | "AD." => "AD.",
        "AE" | "AE." => "AE.",
        "OOO" | "OOO." => "OOO.",
        "ZAO" | "ZAO." => "ZAO.",
        "JSC" | "JSC." => "JSC.",
        "PJSC" | "PJSC." => "PJSC.",
        "TECHN" => "Technologies",
        "TECH" => "Technology",
        "CL" => "Class",
        "INTL" => "International",
        "SVCS" => "Services",
        "HLDGS" => "Holdings",
        "PTY" => "Proprietary",
        "GRP" => "Group",
        "BANCORP" => "Bancorp",
        "MGMT" => "Management",
        "INV" | "INVS" => "Investments",
        "BK" => "Bank",
        "SYS" => "Systems",
        "MFG" => "Manufacturing",
        "PRODS" => "Products",
        "CHEM" => "Chemicals",
        "PHARM" => "Pharmaceuticals",
        "LABS" => "Laboratories",
        "INST" => "Institute",
        "FOUND" => "Foundation",
        "EDU" => "Education",
        "UNIV" => "University",
        "COLL" => "College",
        "SCH" => "School",
        "HOSP" => "Hospital",
        "MED" => "Medical",
        "HLTH" => "Health",
        "ENRG" | "NRG" => "Energy",
        "PWR" => "Power",
        "UTIL" => "Utilities",
        "TELECOM" => "Telecommunications",
        "COMM" => "Communications",
        "ENT" => "Entertainment",
        "HOTEL" => "Hotels",
        "RES" => "Resorts",
        "REST" => "Restaurants",
        "BEV" => "Beverages",
        "AGRI" => "Agriculture",
        "FARM" => "Farming",
        "MIN" => "Mining",
        "METALS" => "Metals",
        "STEEL" => "Steel",
        "CONST" => "Construction",
        "BLDG" => "Building",
        "REALTY" => "Realty",
        "PROP" => "Properties",
        "EST" => "Estate",
        "DEV" => "Development",
        "CAP" => "Capital",
        "FIN" => "Financial",
        "SEC" => "Securities",
        "INSU" => "Insurance",
        "REINS" => "Reinsurance",
        "ADV" => "Advisors",
        "CONS" => "Consulting",
        "DIGITAL" => "Digital",
        "INFO" => "Information",
        "CLOUD" => "Cloud",
        "SOFT" => "Software",
        "HARD" => "Hardware",
        "ELEC" => "Electronics",
        "SEMI" => "Semiconductor",
        "NET" => "Network",
        "WEB" => "Web",
        "MOBILE" => "Mobile",
        "APP" => "Application",
        "GAME" => "Gaming",
        "ENTERTAIN" => "Entertainment",
        "STUDIO" => "Studio",
        "MUSIC" => "Music",
        "ART" => "Art",
        "DESIGN" => "Design",
        "FASH" => "Fashion",
        "APPAREL" => "Apparel",
        "FOOT" => "Footwear",
        "SPORT" => "Sports",
        "FIT" => "Fitness",
        "AUTO" => "Automotive",
        "MOTOR" => "Motor",
        "AIR" => "Air",
        "SPACE" => "Space",
        "DEF" => "Defense",
        "AERO" => "Aerospace",
        "MARITIME" => "Maritime",
        "SHIP" => "Shipping",
        "LOGISTICS" => "Logistics",
        "TRANS" => "Transportation",
        "RAIL" => "Rail",
        "TRUCK" => "Trucking",
        "DELIVERY" => "Delivery",
        "COURIER" => "Courier",
        "POST" => "Postal",
        "MAIL" => "Mail",
        "PACKAGE" => "Package",
        "STORAGE" => "Storage",
        "WAREHOUSE" => "Warehouse",
        "DIST" => "Distribution",
        "WHOLESALE" => "Wholesale",
        "RETAIL" => "Retail",
        "DIRECT" => "Direct",
        "ORDER" => "Order",
        "FULFILLMENT" => "Fulfillment",
        _ => "",
    };
    if !expanded.is_empty() {
        return expanded.to_string();
    }

    let clean = word.trim_end_matches('.');
    if clean.len() > 1 && clean == clean.to_uppercase() && clean.chars().all(|c| c.is_alphabetic())
    {
        let mut c = clean.chars();
        let first = c.next().unwrap().to_uppercase().to_string();
        let rest = c.as_str().to_lowercase();
        format!("{}{}", first, rest)
    } else {
        word.to_string()
    }
}

/// Strip an exchange suffix from a symbol, returning the base ticker.
///
/// For example:
///   `AAPL.MX` → `AAPL`
///   `VOD.L`   → `VOD`
///   `BRK.B`   → `BRK.B`  (single-letter suffix is a share class, not an exchange)
///   `BTC.CC`  → `BTC`
///   `AAPL`    → `AAPL`
///
/// Single-letter suffixes are preserved unless they match a known exchange
/// code (e.g. `.L` for London, `.T` for Tokyo, `.V` for Toronto Venture).
pub fn base_ticker(symbol: &str) -> &str {
    const SINGLE_LETTER_EXCHANGES: [char; 3] = ['L', 'T', 'V'];

    if let Some(dot_pos) = symbol.find('.') {
        let suffix = &symbol[dot_pos + 1..];
        if suffix.len() == 1 {
            let c = suffix.chars().next().unwrap();
            if SINGLE_LETTER_EXCHANGES.contains(&c) {
                return &symbol[..dot_pos];
            }
            return symbol;
        }
        if suffix.len() > 1 && suffix.chars().all(|c| c.is_ascii_uppercase()) {
            return &symbol[..dot_pos];
        }
    }
    symbol
}

/// True when the asset has a meaningful name that is distinct from its ticker
/// and does not indicate a wrapped/bridged/synthetic representation.
/// This is a generic signal — it does not hardcode any specific ticker.
pub fn is_primary_representation(
    name: &str,
    symbol: &str,
    provider_id: &str,
    provider: &str,
) -> bool {
    if name.trim().is_empty() {
        return false;
    }
    let name_upper = name.to_uppercase();
    let symbol_upper = symbol.to_uppercase();
    let pid_upper = provider_id.to_uppercase();

    // Name must be meaningfully longer than the ticker
    if name.len() <= symbol.len() {
        return false;
    }
    // Name must not be just the ticker in different case
    if name_upper == symbol_upper {
        return false;
    }
    // Name must not indicate wrapped/bridged/synthetic
    let synthetic_indicators = [
        "WRAPPED",
        "BRIDGED",
        "TOKENIZED",
        "XSTOCK",
        "BSTOCKS",
        "RSTOCK",
        "ONDO",
        "DINARI",
        "ROBINHOOD",
        "BACKED",
        "SYNTHETIC",
    ];
    if synthetic_indicators
        .iter()
        .any(|ind| name_upper.contains(ind))
    {
        return false;
    }
    if synthetic_indicators
        .iter()
        .any(|ind| pid_upper.contains(ind))
    {
        return false;
    }

    // Provider-consistency: provider_id format should match what the provider
    // typically uses. This prevents a Finnhub stock from getting primary
    // representation credit just because its provider_id happens to match a
    // CoinGecko slug.
    let provider_lower = provider.trim().to_lowercase();
    match provider_lower.as_str() {
        "finnhub" | "twelvedata" | "massive" | "eodhd" => {
            if !provider_id.is_empty()
                && !provider_id.eq_ignore_ascii_case(symbol)
                && provider_id.len() > symbol.len() + 5
            {
                return false;
            }
        }
        "coingecko" | "coincap" => {
            if !provider_id.is_empty()
                && provider_id.len() <= symbol.len()
                && !provider_id.contains('-')
            {
                return false;
            }
        }
        _ => {}
    }

    true
}

/// Score the quality of an asset name for ranking purposes.
/// Higher is better. Returns 0 for empty names.
pub fn name_quality_score(name: &str, symbol: &str) -> i32 {
    if name.trim().is_empty() {
        return 0;
    }
    let name_upper = name.to_uppercase();
    let symbol_upper = symbol.to_uppercase();

    let mut score = 0;

    // Penalty for name that is just the ticker
    if name_upper == symbol_upper {
        score -= 100;
    }

    // Penalty for very short names (likely ticker-only)
    if name.len() <= 3 {
        score -= 50;
    }

    // Bonus for name that is clearly distinct from ticker
    if name.len() > symbol.len() + 3 && !name_upper.starts_with(&symbol_upper) {
        score += 50;
    }

    // Penalty for obvious scam/meme indicators (generic, not hardcoded per asset)
    let scam_indicators = [
        "INU", "RUG", "SCAM", "PUMP", "DUMP", "ELON", "DOGE", "SHIB", "PEPE", "WIF", "BONK",
        "FLOKI", "MEME", "COIN",
    ];
    let mut scam_count = 0;
    for ind in &scam_indicators {
        if name_upper.contains(ind) {
            scam_count += 1;
        }
    }
    if scam_count >= 2 {
        score -= 300;
    } else if scam_count == 1 {
        score -= 100;
    }

    score
}

/// True when the symbol is a pure numeric string (e.g., "2222", "1060").
pub fn is_numeric_symbol(symbol: &str) -> bool {
    symbol.chars().all(|c| c.is_ascii_digit())
}

/// True when the symbol contains a dot suffix that looks like an exchange code.
pub fn has_exchange_suffix(symbol: &str) -> bool {
    symbol.contains('.')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_exchange_suffix() {
        assert_eq!(base_ticker("AAPL.MX"), "AAPL");
        assert_eq!(base_ticker("VOD.L"), "VOD");
        assert_eq!(base_ticker("BTC.CC"), "BTC");
        assert_eq!(base_ticker("TSLA.TO"), "TSLA");
    }

    #[test]
    fn preserves_share_class_suffix() {
        assert_eq!(base_ticker("BRK.B"), "BRK.B");
        assert_eq!(base_ticker("BRK.A"), "BRK.A");
    }

    #[test]
    fn preserves_no_suffix() {
        assert_eq!(base_ticker("AAPL"), "AAPL");
        assert_eq!(base_ticker("BTC"), "BTC");
    }

    #[test]
    fn canonical_name_for_gld_is_gold_trust() {
        assert_eq!(
            canonical_name("GLD"),
            Some("SPDR Gold Trust".to_string())
        );
        assert_eq!(
            canonical_name("gld"),
            Some("SPDR Gold Trust".to_string())
        );
    }

    #[test]
    fn normalizes_uppercase_names() {
        assert_eq!(normalize_display_name("APPLE INC"), "Apple Inc.");
        assert_eq!(normalize_display_name("MICROSOFT CORP"), "Microsoft Corp.");
        assert_eq!(
            normalize_display_name("SPACE EXPLORATION TECHN-CL A"),
            "Space Exploration Technologies Class A"
        );
        assert_eq!(
            normalize_display_name("VANGUARD S&P 500 ETF"),
            "Vanguard S&P 500 ETF"
        );
    }

    #[test]
    fn removes_cdr_suffix() {
        assert_eq!(normalize_display_name("APPLE INC-CDR"), "Apple Inc.");
        assert_eq!(
            normalize_display_name("MICROSOFT CORP -CDR"),
            "Microsoft Corp."
        );
    }

    #[test]
    fn removes_ord_suffix() {
        assert_eq!(normalize_display_name("TOYOTA MOTOR ORD"), "Toyota Motor");
        assert_eq!(normalize_display_name("TOYOTA MOTOR -ORD"), "Toyota Motor");
    }
}

/// Normalize text for search matching.
///
/// This produces a canonical lowercase form suitable for comparison:
/// - lowercase
/// - trim whitespace
/// - collapse multiple spaces
/// - strip common punctuation (dots, commas, hyphens, apostrophes, slashes)
/// - expand common corporate suffixes so "corp" matches "corporation"
pub fn normalize_for_search(text: &str) -> String {
    let lower = text.to_lowercase();
    let stripped: String = lower
        .chars()
        .map(|c| match c {
            '.' | ',' | '-' | '\'' | '/' | '\\' | '&' | '#' | '@' | '!' | '?' | '(' | ')' | '['
            | ']' | '{' | '}' | ':' | ';' | '*' | '%' | '=' | '+' | '~' | '`' | '|' => ' ',
            _ => c,
        })
        .collect();
    let expanded = expand_search_suffixes(&stripped);
    let tokens: Vec<&str> = expanded.split_whitespace().collect();
    tokens.join(" ")
}

fn expand_search_suffixes(text: &str) -> String {
    text.split_whitespace()
        .map(|token| match token {
            "corp" => "corporation",
            "ltd" => "limited",
            "inc" => "incorporated",
            "co" => "company",
            _ => token,
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Tokenize a search query into individual search terms.
pub fn tokenize_query(query: &str) -> Vec<String> {
    normalize_for_search(query)
        .split_whitespace()
        .map(|s| s.to_string())
        .collect()
}

/// Compare two token sequences for equality (order-independent).
pub fn token_sets_equal(a: &[String], b: &[String]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut a_sorted = a.to_vec();
    let mut b_sorted = b.to_vec();
    a_sorted.sort();
    b_sorted.sort();
    a_sorted == b_sorted
}

#[cfg(test)]
mod search_tests {
    use super::*;

    #[test]
    fn normalizes_basic() {
        assert_eq!(normalize_for_search("Apple Inc."), "apple incorporated");
        assert_eq!(normalize_for_search("Apple Inc"), "apple incorporated");
        assert_eq!(normalize_for_search("Apple  Inc"), "apple incorporated");
    }

    #[test]
    fn expands_corp_suffix() {
        assert!(normalize_for_search("Middleby Corp").contains("middleby corporation"));
        assert!(normalize_for_search("Middleby Corporation").contains("middleby corporation"));
        assert!(normalize_for_search("The Middleby Corporation").contains("middleby corporation"));
    }

    #[test]
    fn expands_ltd_suffix() {
        assert!(normalize_for_search("Sony Ltd").contains("sony limited"));
        assert!(normalize_for_search("Sony Limited").contains("sony limited"));
    }

    #[test]
    fn strips_punctuation() {
        assert_eq!(normalize_for_search("AT&T"), "at t");
        assert_eq!(
            normalize_for_search("Berkshire Hathaway Inc."),
            "berkshire hathaway incorporated"
        );
    }

    #[test]
    fn tokenizes_query() {
        let tokens = tokenize_query("middleby corp");
        assert_eq!(tokens, vec!["middleby", "corporation"]);
    }

    #[test]
    fn token_sets_equal_ignores_order() {
        assert!(token_sets_equal(
            &["middleby".into(), "corporation".into()],
            &["corporation".into(), "middleby".into()]
        ));
        assert!(!token_sets_equal(
            &["middleby".into()],
            &["middleby".into(), "corp".into()]
        ));
    }

    #[test]
    fn middleby_matches_variants() {
        let query = normalize_for_search("middleby corp");
        let name1 = normalize_for_search("The Middleby Corporation");
        let name2 = normalize_for_search("Middleby Corp.");
        assert!(name1.contains(&query), "{} should contain {}", name1, query);
        assert!(name2.contains(&query), "{} should contain {}", name2, query);
    }

    #[test]
    fn doge_matches_dogecoin() {
        let query = normalize_for_search("doge");
        let name = normalize_for_search("Dogecoin");
        assert!(name.contains(&query), "{} should contain {}", name, query);
    }
}

/// Merge an authoritative provider name with a preserved share-class suffix
/// extracted from a catalog/cached name.
///
/// If the authoritative name already contains the share class, it is returned
/// unchanged. If the catalog name contains a share class that the authoritative
/// name lacks, the class is appended with an em-dash separator.
///
/// Examples:
///   `merge_authoritative_name("Alphabet Inc", "ALPHABET INC-CL C")`
///   → `Alphabet Inc — Class C`
///
///   `merge_authoritative_name("Meta Platforms Inc", "META PLATFORMS INC-CLASS A")`
///   → `Meta Platforms Inc — Class A`
///
///   `merge_authoritative_name("Apple Inc", "Apple Inc")`
///   → `Apple Inc`
pub fn merge_authoritative_name(authoritative: &str, catalog: &str) -> String {
    let class = extract_share_class(catalog);
    if let Some(class_label) = class {
        let auth_upper = authoritative.to_uppercase();
        if !auth_upper.contains(&class_label.to_uppercase()) {
            return format!("{} — {}", authoritative.trim(), class_label);
        }
    }
    authoritative.trim().to_string()
}

#[cfg(test)]
mod display_name_tests {
    use super::*;

    #[test]
    fn extracts_class_c_from_catalog_name() {
        assert_eq!(
            extract_share_class("ALPHABET INC-CL C"),
            Some("Class C".to_string())
        );
        assert_eq!(
            extract_share_class("ALPHABET INC-CLASS C"),
            Some("Class C".to_string())
        );
    }

    #[test]
    fn extracts_class_a_from_catalog_name() {
        assert_eq!(
            extract_share_class("META PLATFORMS INC-CLASS A"),
            Some("Class A".to_string())
        );
        assert_eq!(
            extract_share_class("META PLATFORMS INC-CL A"),
            Some("Class A".to_string())
        );
    }

    #[test]
    fn extracts_class_b_from_catalog_name() {
        assert_eq!(
            extract_share_class("BERKSHIRE HATHAWAY INC-CL B"),
            Some("Class B".to_string())
        );
        assert_eq!(
            extract_share_class("BERKSHIRE HATHAWAY INC-CL A"),
            Some("Class A".to_string())
        );
    }

    #[test]
    fn no_class_for_ordinary_name() {
        assert_eq!(extract_share_class("Apple Inc"), None);
        assert_eq!(extract_share_class("Microsoft Corp"), None);
    }

    #[test]
    fn class_extraction_is_case_insensitive() {
        assert_eq!(
            extract_share_class("alphabet inc-cl c"),
            Some("Class C".to_string())
        );
        assert_eq!(
            extract_share_class("META PLATFORMS INC-class a"),
            Some("Class A".to_string())
        );
    }

    #[test]
    fn merge_authoritative_preserves_class_c() {
        assert_eq!(
            merge_authoritative_name("Alphabet Inc", "ALPHABET INC-CL C"),
            "Alphabet Inc — Class C"
        );
    }

    #[test]
    fn merge_authoritative_preserves_class_a() {
        assert_eq!(
            merge_authoritative_name("Meta Platforms Inc", "META PLATFORMS INC-CLASS A"),
            "Meta Platforms Inc — Class A"
        );
    }

    #[test]
    fn merge_authoritative_keeps_when_class_already_present() {
        assert_eq!(
            merge_authoritative_name("Alphabet Inc — Class C", "ALPHABET INC-CL C"),
            "Alphabet Inc — Class C"
        );
    }

    #[test]
    fn merge_authoritative_no_class_for_ordinary_name() {
        assert_eq!(
            merge_authoritative_name("Apple Inc", "Apple Inc"),
            "Apple Inc"
        );
    }

    #[test]
    fn merge_authoritative_empty_catalog_returns_authoritative() {
        assert_eq!(merge_authoritative_name("Apple Inc", ""), "Apple Inc");
    }

    #[test]
    fn merge_authoritative_handles_brk_style_names() {
        assert_eq!(
            merge_authoritative_name("Berkshire Hathaway Inc", "BERKSHIRE HATHAWAY INC-CL A"),
            "Berkshire Hathaway Inc — Class A"
        );
        assert_eq!(
            merge_authoritative_name("Berkshire Hathaway Inc", "BERKSHIRE HATHAWAY INC-CL B"),
            "Berkshire Hathaway Inc — Class B"
        );
    }

    #[test]
    fn merge_authoritative_does_not_invent_class() {
        assert_eq!(
            merge_authoritative_name("Apple Inc", "Apple Inc"),
            "Apple Inc"
        );
        assert_eq!(
            merge_authoritative_name("Microsoft Corp", "Microsoft Corp"),
            "Microsoft Corp"
        );
    }
}
