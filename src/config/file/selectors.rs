//! Configuration-only name expansion. No pattern survives into a runtime owner.

use super::ConfigFileError;
use crate::product::{MAX_POLICY_ID_BYTES, NameSelection};
use regex::RegexBuilder;
use serde::Deserialize;
use std::collections::HashSet;

// Match the existing routing field envelope; expansion cannot bypass it.
pub(super) const MAX_SELECTOR_VALUES: usize = 1_024;

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub(super) enum NameSelectorFileValue {
    Scalar(String),
    List(Vec<String>),
}

impl Default for NameSelectorFileValue {
    fn default() -> Self {
        Self::List(Vec::new())
    }
}

impl NameSelectorFileValue {
    pub(super) fn resolve(
        self,
        catalog: &[String],
        field: &str,
        fold_ascii_case: bool,
        maximum: usize,
    ) -> Result<NameSelection<String>, ConfigFileError> {
        let fail = |message: String| ConfigFileError::NameSelector(format!("{field}: {message}"));
        let values = match self {
            Self::Scalar(value) => vec![value],
            Self::List(values) => values,
        };
        if values.len() > MAX_SELECTOR_VALUES {
            return Err(fail(format!(
                "at most {MAX_SELECTOR_VALUES} terms are allowed"
            )));
        }
        let mut patterns = Vec::with_capacity(values.len());
        for value in values {
            if value.is_empty() || value.len() > MAX_POLICY_ID_BYTES {
                return Err(fail(format!(
                    "terms must contain 1..={MAX_POLICY_ID_BYTES} ASCII bytes"
                )));
            }
            if !value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'*' | b'?'))
            {
                return Err(fail(format!(
                    "invalid name pattern {value:?}; only name characters, * and ? are supported"
                )));
            }
            if !fold_ascii_case && value.bytes().any(|b| b.is_ascii_uppercase()) {
                return Err(fail(format!("name pattern {value:?} must be lowercase")));
            }
            let mut pattern = String::with_capacity(value.len());
            for c in value.chars() {
                if c != '*' || !pattern.ends_with('*') {
                    pattern.push(if fold_ascii_case {
                        c.to_ascii_lowercase()
                    } else {
                        c
                    });
                }
            }
            patterns.push(pattern);
        }
        if patterns.iter().any(|value| value == "*") {
            if patterns.len() != 1 {
                return Err(fail("* must be used alone".to_owned()));
            }
            return Ok(NameSelection::All);
        }
        let mut names = Vec::new();
        let mut seen = HashSet::new();
        for pattern in patterns {
            let glob = if pattern.contains(['*', '?']) {
                let mut expression = String::from(r"\A");
                for c in pattern.chars() {
                    match c {
                        // The catalog contains canonical ASCII identities.
                        // Byte-oriented `.` also admits invalid UTF-8 and is
                        // deliberately rejected by the string regex API.
                        '*' => expression.push_str("[a-z0-9._-]*"),
                        '?' => expression.push_str("[a-z0-9._-]"),
                        _ => expression.push_str(&regex::escape(&c.to_string())),
                    }
                }
                expression.push_str(r"\z");
                Some(
                    RegexBuilder::new(&expression)
                        .unicode(false)
                        .build()
                        .map_err(|error| fail(error.to_string()))?,
                )
            } else {
                None
            };
            let mut found = false;
            // Catalog order is configuration declaration order, never hash order.
            for name in catalog {
                if glob
                    .as_ref()
                    .map_or(name == &pattern, |glob| glob.is_match(name))
                {
                    found = true;
                    if seen.insert(name.clone()) {
                        if names.len() == maximum {
                            return Err(fail(format!("selection exceeds {maximum} names")));
                        }
                        names.push(name.clone());
                    }
                }
            }
            if !found {
                return Err(fail(format!(
                    "{pattern:?} matches no configured names in this scope"
                )));
            }
        }
        Ok(NameSelection::selected(names))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolve(terms: &[&str], maximum: usize) -> Result<NameSelection<String>, ConfigFileError> {
        NameSelectorFileValue::List(terms.iter().map(|s| (*s).to_owned()).collect()).resolve(
            &[
                "edge-b".into(),
                "edge-a".into(),
                "edge-ab".into(),
                "edge.a".into(),
            ],
            "test",
            false,
            maximum,
        )
    }

    #[test]
    fn glob_union_is_anchored_ordered_literal_and_bounded() {
        assert_eq!(
            resolve(&["edge-?", "edge-*"], 4).unwrap().selected_values(),
            &["edge-b", "edge-a", "edge-ab"]
        );
        assert_eq!(
            resolve(&["edge.a"], 4).unwrap().selected_values(),
            &["edge.a"]
        );
        assert!(resolve(&["edge"], 4).is_err());
        assert!(resolve(&["edge-[ab]"], 4).is_err());
        assert!(resolve(&["edge-*"], 2).is_err());
        assert!(resolve(&["edge-a", "missing-*"], 4).is_err());
    }

    #[test]
    fn all_none_and_a_full_current_catalog_do_not_collapse() {
        assert!(resolve(&[], 4).unwrap().is_none());
        assert!(resolve(&["**"], 4).unwrap().is_all());
        assert!(resolve(&["*", "edge-a"], 4).is_err());
        let frozen = resolve(&["edge*"], 4).unwrap();
        assert_eq!(frozen.selected_values().len(), 4);
        assert!(!frozen.is_all());
        assert!(!frozen.contains("edge-later"));
    }

    #[test]
    fn syntax_and_term_limits_do_not_depend_on_deduplication_or_wildcard_kind() {
        for value in ["", "edge.*[ab]", "edge-\\?", "edge/one", "edgé", "EDGE-A"] {
            assert!(resolve(&[value], 4).is_err(), "{value:?}");
        }
        assert!(resolve(&["edge-a"; MAX_SELECTOR_VALUES], 4).is_ok());
        assert!(resolve(&["edge-a"; MAX_SELECTOR_VALUES + 1], 4).is_err());
        assert!(resolve(&["**", "edge-a"], 4).is_err());
        let name = "a".repeat(MAX_POLICY_ID_BYTES);
        let selected = NameSelectorFileValue::Scalar("?".repeat(MAX_POLICY_ID_BYTES))
            .resolve(std::slice::from_ref(&name), "boundary", false, 1)
            .unwrap();
        assert_eq!(selected.selected_values(), &[name]);
        assert!(resolve(&[&"*".repeat(MAX_POLICY_ID_BYTES + 1)], 4).is_err());
    }
}
