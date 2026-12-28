//! Go `pkg/lightning/mydump/router.go`: source and compression types.

/// Go `SourceType`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(i32)]
pub enum SourceType {
    /// Go `SourceTypeIgnore`.
    #[default]
    Ignore = 0,
    /// Go `SourceTypeSchemaSchema`.
    SchemaSchema,
    /// Go `SourceTypeTableSchema`.
    TableSchema,
    /// Go `SourceTypeSQL`.
    SQL,
    /// Go `SourceTypeCSV`.
    CSV,
    /// Go `SourceTypeParquet`.
    Parquet,
    /// Go `SourceTypeViewSchema`.
    ViewSchema,
}
impl std::fmt::Display for SourceType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Ignore => "ignore",
            Self::SchemaSchema => "schema-schema",
            Self::TableSchema => "table-schema",
            Self::SQL => "sql",
            Self::CSV => "csv",
            Self::Parquet => "parquet",
            Self::ViewSchema => "view-schema",
        })
    }
}
/// Go `Compression`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
#[repr(i32)]
pub enum Compression {
    /// Go `CompressionNone`.
    #[default]
    None = 0,
    /// Go `CompressionGZ`.
    GZ,
    /// Go `CompressionLZ4`.
    LZ4,
    /// Go `CompressionZStd`.
    ZStd,
    /// Go `CompressionXZ`.
    XZ,
    /// Go `CompressionLZO`.
    LZO,
    /// Go `CompressionSnappy`.
    Snappy,
}

/// Both are ints in Go, and are stored as ints in a subtask's JSON.
macro_rules! stored_as_int {
    ($type:ident: $($variant:ident),+) => {
        impl serde::Serialize for $type {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_i32(*self as i32)
            }
        }

        impl<'de> serde::Deserialize<'de> for $type {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let stored = i32::deserialize(deserializer)?;
                [$(Self::$variant),+]
                    .into_iter()
                    .find(|value| *value as i32 == stored)
                    .ok_or_else(|| serde::de::Error::custom(format!("no {} {stored}", stringify!($type))))
            }
        }
    };
}
stored_as_int!(SourceType: Ignore, SchemaSchema, TableSchema, SQL, CSV, Parquet, ViewSchema);
stored_as_int!(Compression: None, GZ, LZ4, ZStd, XZ, LZO, Snappy);

/// Go `ParseCompressionOnFileExtension`.
pub fn parse_compression_on_file_extension(filename: &str) -> Compression {
    let base = filename.rsplit('/').next().unwrap_or(filename);
    match base
        .rsplit_once('.')
        .map(|(_, ext)| ext.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("gz" | "gzip") => Compression::GZ,
        Some("lz4") => Compression::LZ4,
        Some("zstd" | "zst") => Compression::ZStd,
        Some("xz") => Compression::XZ,
        Some("lzo") => Compression::LZO,
        Some("snappy") => Compression::Snappy,
        _ => Compression::None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// Go `TestImportSourceTypes` probe of `SourceType.String` and
    /// `ParseCompressionOnFileExtension`.
    #[test]
    fn test_import_source_types() {
        for line in include_str!("../testdata/source_types_go.jsonl").lines() {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            if row[0] == "source" {
                let all = [
                    SourceType::Ignore,
                    SourceType::SchemaSchema,
                    SourceType::TableSchema,
                    SourceType::SQL,
                    SourceType::CSV,
                    SourceType::Parquet,
                    SourceType::ViewSchema,
                ];
                assert_eq!(
                    all[row[1].as_u64().unwrap() as usize].to_string(),
                    row[2].as_str().unwrap()
                );
            } else {
                assert_eq!(
                    parse_compression_on_file_extension(row[1].as_str().unwrap()) as i32,
                    row[2].as_i64().unwrap() as i32
                );
            }
        }
    }
}
