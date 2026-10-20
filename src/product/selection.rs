//! Compiled selection over a typed identity domain. Patterns and configuration
//! defaults belong to the compiler; matching never interprets text as syntax.

use std::borrow::Borrow;
use std::collections::HashSet;
use std::hash::Hash;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum NameSelection<T> {
    #[default]
    All,
    None,
    Selected(SelectedNames<T>),
}

/// Constructed only through `NameSelection::selected`, so it is never empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedNames<T>(Vec<T>);

impl<T> NameSelection<T> {
    pub const fn is_all(&self) -> bool {
        matches!(self, Self::All)
    }

    pub const fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// Only explicitly selected identities, never an enumeration of `All`.
    pub fn selected_values(&self) -> &[T] {
        match self {
            Self::Selected(values) => &values.0,
            Self::All | Self::None => &[],
        }
    }

    pub fn contains<Q: PartialEq + ?Sized>(&self, value: &Q) -> bool
    where
        T: Borrow<Q>,
    {
        match self {
            Self::All => true,
            Self::None => false,
            Self::Selected(values) => values.0.iter().any(|item| item.borrow() == value),
        }
    }

    pub fn try_map<U: Eq + Hash + Clone, E>(
        self,
        map: impl FnMut(T) -> Result<U, E>,
    ) -> Result<NameSelection<U>, E> {
        Ok(match self {
            Self::All => NameSelection::All,
            Self::None => NameSelection::None,
            Self::Selected(values) => NameSelection::selected(
                values
                    .0
                    .into_iter()
                    .map(map)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
        })
    }
}

impl<T: Eq + Hash + Clone> NameSelection<T> {
    /// Preserve declaration order while removing overlap. Even if these names
    /// cover today's entire catalog, this remains a frozen selection, not All.
    pub fn selected(values: impl IntoIterator<Item = T>) -> Self {
        let mut seen = HashSet::new();
        let values: Vec<_> = values
            .into_iter()
            .filter(|value| seen.insert(value.clone()))
            .collect();
        if values.is_empty() {
            Self::None
        } else {
            Self::Selected(SelectedNames(values))
        }
    }
}

impl<T: Eq + Hash + Clone> From<Vec<T>> for NameSelection<T> {
    fn from(values: Vec<T>) -> Self {
        Self::selected(values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_all_and_frozen_members_have_distinct_lifetimes() {
        let none = NameSelection::<String>::selected([]);
        assert!(none.is_none());
        assert!(!none.contains("later"));
        assert!(NameSelection::<String>::All.contains("later"));
        let frozen = NameSelection::selected(["first".to_owned(), "first".to_owned()]);
        assert_eq!(frozen.selected_values(), &["first"]);
        assert!(frozen.contains("first"));
        assert!(!frozen.contains("later"));
        assert!(!frozen.is_all());
    }
}
