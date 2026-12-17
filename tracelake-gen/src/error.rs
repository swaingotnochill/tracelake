//! Errors reported by the generator and its command line.

use std::path::PathBuf;

/// Everything that can stop a generator run.
#[derive(Debug, thiserror::Error)]
pub enum GenError {
    /// A flag that the command line does not know.
    #[error("unknown flag {flag}")]
    UnknownFlag { flag: String },

    /// A flag that needs a value was last on the command line.
    #[error("flag {flag} needs a value")]
    MissingValue { flag: String },

    /// A flag value that could not be used.
    #[error("invalid value {value:?} for {flag}: {reason}")]
    InvalidValue {
        flag: String,
        value: String,
        reason: String,
    },

    /// A setting that is out of range or inconsistent with another one.
    #[error("invalid setting {setting}: {reason}")]
    InvalidSetting { setting: String, reason: String },

    /// `--out` was not given.
    #[error("--out DIR is required")]
    MissingOutput,

    /// A model named in the mix is missing from the pricing table.
    #[error("model {model:?} is not in the pricing table")]
    UnknownModel { model: String },

    /// The output directory already holds batches or a manifest from an earlier run.
    #[error("output directory {path} already holds generator output; pass --force to replace it")]
    OutputNotEmpty { path: PathBuf },

    /// Reading or writing a file failed.
    #[error("cannot access {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },

    /// Encoding or decoding JSON failed.
    #[error("json error in {context}: {source}")]
    Json {
        context: String,
        source: serde_json::Error,
    },
}

impl GenError {
    /// Builds an `InvalidValue` error.
    pub fn invalid_value(flag: &str, value: &str, reason: impl Into<String>) -> Self {
        Self::InvalidValue {
            flag: flag.to_string(),
            value: value.to_string(),
            reason: reason.into(),
        }
    }

    /// Builds an `InvalidSetting` error.
    pub fn invalid_setting(setting: &str, reason: impl Into<String>) -> Self {
        Self::InvalidSetting {
            setting: setting.to_string(),
            reason: reason.into(),
        }
    }

    /// Builds an `Io` error for `path`.
    pub fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Self::Io {
            path: path.into(),
            source,
        }
    }
}
