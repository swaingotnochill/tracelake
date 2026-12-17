//! Column containers used by [`SummaryTable`](super::SummaryTable): strings
//! packed into one buffer, variable-length lists, and a string dictionary.

use super::TraceSummaryError;
use std::collections::HashMap;

/// Strings stored back to back in one buffer and addressed by position. One
/// allocation for a whole column instead of one per value.
#[derive(Debug, Clone, PartialEq)]
pub struct StrColumn {
    data: String,
    /// `len + 1` byte offsets into `data`; value `i` is `offsets[i]..offsets[i + 1]`.
    offsets: Vec<u32>,
}

impl Default for StrColumn {
    fn default() -> Self {
        Self::new()
    }
}

impl StrColumn {
    /// An empty column.
    pub fn new() -> Self {
        Self {
            data: String::new(),
            offsets: vec![0],
        }
    }

    /// Appends one value. Fails when the column would pass 4 GiB.
    pub fn push(&mut self, value: &str) -> Result<(), TraceSummaryError> {
        self.data.push_str(value);
        let end = u32::try_from(self.data.len()).map_err(|_| TraceSummaryError::TooLarge {
            what: "string column",
        })?;
        self.offsets.push(end);
        Ok(())
    }

    /// Number of values.
    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    /// Whether the column holds no values.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Value at `index`; an index out of range reads as the empty string.
    pub fn get(&self, index: usize) -> &str {
        let (Some(start), Some(end)) = (self.offsets.get(index), self.offsets.get(index + 1))
        else {
            return "";
        };
        self.data.get(*start as usize..*end as usize).unwrap_or("")
    }

    /// The packed buffer and offsets, for encoding.
    pub(crate) fn parts(&self) -> (&str, &[u32]) {
        (&self.data, &self.offsets)
    }

    /// Rebuilds a column from decoded parts, checking every offset.
    pub(crate) fn from_parts(data: String, offsets: Vec<u32>) -> Result<Self, TraceSummaryError> {
        let valid = offsets.first() == Some(&0)
            && offsets.last().map(|end| *end as usize) == Some(data.len())
            && offsets.windows(2).all(|pair| pair[0] <= pair[1])
            && offsets
                .iter()
                .all(|offset| data.is_char_boundary(*offset as usize));
        if !valid {
            return Err(TraceSummaryError::Invalid {
                what: "string column offsets",
            });
        }
        Ok(Self { data, offsets })
    }

    /// Approximate heap bytes held by the column.
    pub fn heap_bytes(&self) -> usize {
        self.data.capacity() + self.offsets.capacity() * size_of::<u32>()
    }
}

/// A [`StrColumn`] whose values may be absent.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OptStrColumn {
    values: StrColumn,
    present: Vec<bool>,
}

impl OptStrColumn {
    /// Appends one value or an absent value.
    pub fn push(&mut self, value: Option<&str>) -> Result<(), TraceSummaryError> {
        self.values.push(value.unwrap_or(""))?;
        self.present.push(value.is_some());
        Ok(())
    }

    /// Number of values, present or not.
    pub fn len(&self) -> usize {
        self.present.len()
    }

    /// Whether the column holds no values.
    pub fn is_empty(&self) -> bool {
        self.present.is_empty()
    }

    /// Value at `index`, or `None` when absent or out of range.
    pub fn get(&self, index: usize) -> Option<&str> {
        match self.present.get(index) {
            Some(true) => Some(self.values.get(index)),
            _ => None,
        }
    }

    /// The values and presence flags, for encoding.
    pub(crate) fn parts(&self) -> (&StrColumn, &[bool]) {
        (&self.values, &self.present)
    }

    /// Rebuilds a column from decoded parts.
    pub(crate) fn from_parts(
        values: StrColumn,
        present: Vec<bool>,
    ) -> Result<Self, TraceSummaryError> {
        if values.len() != present.len() {
            return Err(TraceSummaryError::Invalid {
                what: "optional string column length",
            });
        }
        Ok(Self { values, present })
    }

    /// Approximate heap bytes held by the column.
    pub fn heap_bytes(&self) -> usize {
        self.values.heap_bytes() + self.present.capacity()
    }
}

/// Variable-length lists stored as one value array plus offsets.
#[derive(Debug, Clone, PartialEq)]
pub struct ListColumn<T> {
    /// `len + 1` offsets into `values`.
    offsets: Vec<u32>,
    values: Vec<T>,
}

impl<T> Default for ListColumn<T> {
    fn default() -> Self {
        Self {
            offsets: vec![0],
            values: Vec::new(),
        }
    }
}

impl<T: Copy> ListColumn<T> {
    /// Appends one list.
    pub fn push(&mut self, list: &[T]) -> Result<(), TraceSummaryError> {
        self.values.extend_from_slice(list);
        let end = u32::try_from(self.values.len()).map_err(|_| TraceSummaryError::TooLarge {
            what: "list column",
        })?;
        self.offsets.push(end);
        Ok(())
    }

    /// Number of lists.
    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    /// Whether the column holds no lists.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// List at `index`; an index out of range reads as an empty list.
    pub fn get(&self, index: usize) -> &[T] {
        let (Some(start), Some(end)) = (self.offsets.get(index), self.offsets.get(index + 1))
        else {
            return &[];
        };
        self.values
            .get(*start as usize..*end as usize)
            .unwrap_or(&[])
    }

    /// Every value of every list, in order.
    pub fn values(&self) -> &[T] {
        &self.values
    }

    /// The offsets, for encoding.
    pub(crate) fn offsets(&self) -> &[u32] {
        &self.offsets
    }

    /// Rebuilds a column from decoded parts, checking every offset.
    pub(crate) fn from_parts(offsets: Vec<u32>, values: Vec<T>) -> Result<Self, TraceSummaryError> {
        let valid = offsets.first() == Some(&0)
            && offsets.last().map(|end| *end as usize) == Some(values.len())
            && offsets.windows(2).all(|pair| pair[0] <= pair[1]);
        if !valid {
            return Err(TraceSummaryError::Invalid {
                what: "list column offsets",
            });
        }
        Ok(Self { offsets, values })
    }

    /// Approximate heap bytes held by the column.
    pub fn heap_bytes(&self) -> usize {
        self.offsets.capacity() * size_of::<u32>() + self.values.capacity() * size_of::<T>()
    }
}

/// Interned strings: every distinct name, model, tag, span type and score
/// name of a table is stored once and referred to by its id.
#[derive(Debug, Clone, Default)]
pub struct Dict {
    values: Vec<String>,
    lookup: HashMap<String, u32>,
}

impl PartialEq for Dict {
    fn eq(&self, other: &Self) -> bool {
        self.values == other.values
    }
}

impl Dict {
    /// Id of `value`, adding it when new.
    pub fn intern(&mut self, value: &str) -> Result<u32, TraceSummaryError> {
        if let Some(id) = self.lookup.get(value) {
            return Ok(*id);
        }
        let id = u32::try_from(self.values.len())
            .ok()
            .filter(|id| *id != super::NO_ID)
            .ok_or(TraceSummaryError::TooLarge { what: "dictionary" })?;
        self.values.push(value.to_string());
        self.lookup.insert(value.to_string(), id);
        Ok(id)
    }

    /// Id of `value` when the table contains it. A filter value that is not
    /// in the dictionary matches nothing in this table.
    pub fn id(&self, value: &str) -> Option<u32> {
        self.lookup.get(value).copied()
    }

    /// String for `id`; an unknown id reads as the empty string.
    pub fn get(&self, id: u32) -> &str {
        self.values
            .get(id as usize)
            .map(String::as_str)
            .unwrap_or("")
    }

    /// Number of distinct strings.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether the dictionary is empty.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Every string, in id order.
    pub fn values(&self) -> &[String] {
        &self.values
    }

    /// Rebuilds a dictionary from decoded strings, rejecting duplicates.
    pub(crate) fn from_values(values: Vec<String>) -> Result<Self, TraceSummaryError> {
        let mut lookup = HashMap::with_capacity(values.len());
        for (id, value) in values.iter().enumerate() {
            let id = u32::try_from(id)
                .map_err(|_| TraceSummaryError::TooLarge { what: "dictionary" })?;
            if lookup.insert(value.clone(), id).is_some() {
                return Err(TraceSummaryError::Invalid {
                    what: "dictionary (duplicate value)",
                });
            }
        }
        Ok(Self { values, lookup })
    }

    /// Approximate heap bytes held by the dictionary.
    pub fn heap_bytes(&self) -> usize {
        let strings: usize = self.values.iter().map(String::capacity).sum();
        strings * 2
            + self.values.capacity() * size_of::<String>()
            + self.lookup.capacity() * (size_of::<String>() + size_of::<u32>() + 8)
    }
}
