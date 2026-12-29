use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use std::fmt::Debug;
use std::sync::Arc;
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableConfig {
    pub name: String,
    pub columns: Vec<ColumnConfig>,
    pub partitioning: PartitioningConfig,
    pub storage: StorageConfig,
    #[serde(default = "default_row_id_strategy")]
    pub row_id_strategy: RowIdStrategy,
}

// These two only fill what a YAML file leaves out, until `from_yaml` decides.
fn default_row_id_strategy() -> RowIdStrategy {
    RowIdStrategy::Snowflake
}

fn default_chunk_rows() -> u64 {
    100_000
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnConfig {
    pub name: String,
    pub data_type: String,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub primary_key: bool,
}

impl ColumnConfig {
    /// Parse data_type string to Arrow DataType
    pub fn parse_data_type(&self) -> DataType {
        parse_data_type(&self.data_type)
    }

    pub fn try_parse_data_type(&self) -> crate::Result<DataType> {
        try_parse_data_type(&self.data_type)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RowIdStrategy {
    /// Auto-generated Snowflake-like IDs
    Snowflake,
    /// Use a single integer or UTF-8 column as the row ID source.
    SingleColumn(String),
    /// Hash multiple columns to generate row_id
    CompositeHash(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitioningConfig {
    /// Rows per chunk bucket. With the adaptive grid (max_cell_rows set) this
    /// is the level-0 base cell width in row-id space — make it coarse.
    #[serde(default = "default_chunk_rows")]
    pub chunk_rows: u64,

    /// Adaptive row grid: split a row cell in half when a chunk file exceeds
    /// this many rows. None (default) = fixed grid, exact v0 behavior.
    #[serde(default)]
    pub max_cell_rows: Option<u64>,

    /// Range dimensions (timestamp, incremental IDs)
    #[serde(default)]
    pub range_dimensions: Vec<RangeDimensionConfig>,

    /// Hash dimensions (tenant_id, sensor_id)
    #[serde(default)]
    pub hash_dimensions: Vec<HashDimensionConfig>,

    /// Column groups for vertical partitioning
    #[serde(default)]
    pub column_groups: Vec<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RangeDimensionConfig {
    pub column: String,
    pub chunk_size: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HashDimensionConfig {
    pub column: String,
    pub num_buckets: u64,
    #[serde(default = "default_hash_strategy")]
    pub strategy: HashStrategy,
}

/// Hash partitioning strategy
///
/// Currently only PureHash is implemented. Future strategies may include:
/// - Counter: Sequential assignment for perfect distribution (requires catalog state)
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub enum HashStrategy {
    /// Pure hash function (xxh3) modulo num_buckets
    /// Stateless, fast, deterministic
    #[default]
    PureHash,
}

fn default_hash_strategy() -> HashStrategy {
    HashStrategy::PureHash
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StorageConfig {
    pub base_path: String,
}

impl TableConfig {
    /// Load from YAML file. As with `TableBuilder`, the primary keys identify
    /// the rows unless `row_id_strategy` says otherwise, and the default of
    /// `chunk_rows` depends on the identifiers.
    pub fn from_yaml(path: &str) -> crate::Result<Self> {
        #[derive(Deserialize)]
        struct Given {
            row_id_strategy: Option<IgnoredAny>,
            partitioning: GivenPartitioning,
        }
        #[derive(Deserialize)]
        struct GivenPartitioning {
            chunk_rows: Option<IgnoredAny>,
        }
        let content = std::fs::read_to_string(path)?;
        let invalid = |error: serde_yaml::Error| crate::ChunkDbError::Config(error.to_string());
        let mut config: Self = serde_yaml::from_str(&content).map_err(invalid)?;
        let given: Given = serde_yaml::from_str(&content).map_err(invalid)?;
        if given.row_id_strategy.is_none() {
            config.infer_row_id_strategy();
        }
        if given.partitioning.chunk_rows.is_none() {
            config.partitioning.chunk_rows = config.default_chunk_rows();
        }
        Ok(config)
    }

    /// Whether the identifiers are hashes, spread over all 64-bit numbers.
    pub(crate) fn has_hashed_ids(&self) -> bool {
        match &self.row_id_strategy {
            RowIdStrategy::Snowflake => false,
            RowIdStrategy::CompositeHash(_) => true,
            RowIdStrategy::SingleColumn(name) => self
                .columns
                .iter()
                .any(|column| column.name == *name && !column.parse_data_type().is_integer()),
        }
    }

    /// Consecutive numbers fill one file after the other. Hashes would nearly
    /// all get a file of their own, so by default they are not divided.
    pub(crate) fn default_chunk_rows(&self) -> u64 {
        if self.has_hashed_ids() {
            u64::MAX
        } else {
            default_chunk_rows()
        }
    }

    /// The rules for new tables only. A table that breaks them still opens.
    pub(crate) fn validate_new(&self) -> crate::Result<()> {
        self.validate()?;
        let smallest = 1 << 48;
        if self.has_hashed_ids() && self.partitioning.chunk_rows < smallest {
            return Err(crate::ChunkDbError::Config(format!(
                "with chunk_rows {} nearly every row of {:?} would have its own file, because its \
                 identifiers are hashes: leave chunk_rows out, or use at least {smallest}",
                self.partitioning.chunk_rows, self.name
            )));
        }
        Ok(())
    }

    /// The first setting that is not the same in another configuration.
    pub(crate) fn difference(&self, other: &Self) -> Option<String> {
        let (grid, other_grid) = (&self.partitioning, &other.partitioning);
        let settings: [(&str, &dyn Debug, &dyn Debug); 7] = [
            ("row_id_strategy", &self.row_id_strategy, &other.row_id_strategy),
            ("columns", &self.columns, &other.columns),
            ("chunk_rows", &grid.chunk_rows, &other_grid.chunk_rows),
            ("max_cell_rows", &grid.max_cell_rows, &other_grid.max_cell_rows),
            ("range_dimensions", &grid.range_dimensions, &other_grid.range_dimensions),
            ("hash_dimensions", &grid.hash_dimensions, &other_grid.hash_dimensions),
            ("column_groups", &grid.column_groups, &other_grid.column_groups),
        ];
        settings
            .into_iter()
            .map(|(name, this, other)| (name, format!("{this:?}"), format!("{other:?}")))
            .find(|(_, this, other)| this != other)
            .map(|(name, this, other)| format!("{name} is {this}, not {other}"))
    }

    /// Validate every invariant relied upon by routing and physical layout.
    /// This is called both when a table is created and when persisted metadata
    /// is reopened, so malformed configuration fails before any files move.
    pub fn validate(&self) -> crate::Result<()> {
        if self.name.is_empty()
            || self.name == "."
            || self.name == ".."
            || self.name.contains('\0')
            || self.name.contains('/')
            || self.name.contains('\\')
        {
            return Err(crate::ChunkDbError::Config(format!(
                "invalid table name {:?}", self.name
            )));
        }
        if self.storage.base_path.is_empty() {
            return Err(crate::ChunkDbError::Config(
                "storage.base_path must not be empty".to_string(),
            ));
        }
        if self.partitioning.chunk_rows == 0 {
            return Err(crate::ChunkDbError::Config(
                "partitioning.chunk_rows must be greater than zero".to_string(),
            ));
        }
        if self.partitioning.max_cell_rows == Some(0) {
            return Err(crate::ChunkDbError::Config(
                "partitioning.max_cell_rows must be greater than zero".to_string(),
            ));
        }
        if self.columns.is_empty() {
            return Err(crate::ChunkDbError::Config(
                "a table must define at least one user column".to_string(),
            ));
        }

        let mut names = HashSet::new();
        for column in &self.columns {
            if column.name.is_empty() || column.name == "__row_id" {
                return Err(crate::ChunkDbError::Config(format!(
                    "invalid or reserved column name {:?}", column.name
                )));
            }
            if !names.insert(column.name.as_str()) {
                return Err(crate::ChunkDbError::Config(format!(
                    "duplicate column {:?}", column.name
                )));
            }
            column.try_parse_data_type()?;
            if column.primary_key && column.nullable {
                return Err(crate::ChunkDbError::Config(format!(
                    "primary-key column {:?} cannot be nullable", column.name
                )));
            }
        }

        let find_column = |name: &str| {
            self.columns.iter().find(|column| column.name == name).ok_or_else(|| {
                crate::ChunkDbError::Config(format!(
                    "partitioning references unknown column {:?}", name
                ))
            })
        };

        let mut dimension_names = HashSet::new();
        for dimension in &self.partitioning.hash_dimensions {
            if dimension.num_buckets == 0 {
                return Err(crate::ChunkDbError::Config(format!(
                    "hash dimension {:?} must have num_buckets > 0", dimension.column
                )));
            }
            if !dimension_names.insert(dimension.column.as_str()) {
                return Err(crate::ChunkDbError::Config(format!(
                    "duplicate partition dimension {:?}", dimension.column
                )));
            }
            let column = find_column(&dimension.column)?;
            if column.nullable {
                return Err(crate::ChunkDbError::Config(format!(
                    "hash dimension {:?} cannot be nullable", dimension.column
                )));
            }
            let data_type = column.try_parse_data_type()?;
            if !matches!(
                data_type,
                DataType::Utf8
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Boolean
            ) {
                return Err(crate::ChunkDbError::Config(format!(
                    "hash dimension {:?} has unsupported type {:?}",
                    dimension.column, data_type
                )));
            }
        }

        for dimension in &self.partitioning.range_dimensions {
            if dimension.chunk_size == 0 {
                return Err(crate::ChunkDbError::Config(format!(
                    "range dimension {:?} must have chunk_size > 0", dimension.column
                )));
            }
            if !dimension_names.insert(dimension.column.as_str()) {
                return Err(crate::ChunkDbError::Config(format!(
                    "duplicate partition dimension {:?}", dimension.column
                )));
            }
            let column = find_column(&dimension.column)?;
            if column.nullable {
                return Err(crate::ChunkDbError::Config(format!(
                    "range dimension {:?} cannot be nullable", dimension.column
                )));
            }
            let data_type = column.try_parse_data_type()?;
            if !matches!(data_type, DataType::Int64 | DataType::Timestamp(_, _)) {
                return Err(crate::ChunkDbError::Config(format!(
                    "range dimension {:?} must be Int64 or Timestamp, got {:?}",
                    dimension.column, data_type
                )));
            }
        }

        if self.partitioning.column_groups.len() > u16::MAX as usize {
            return Err(crate::ChunkDbError::Config(
                "too many column groups (maximum 65535)".to_string(),
            ));
        }
        let mut grouped = HashSet::new();
        for group in &self.partitioning.column_groups {
            if group.is_empty() {
                return Err(crate::ChunkDbError::Config(
                    "column groups cannot be empty".to_string(),
                ));
            }
            for column in group {
                if !names.contains(column.as_str()) {
                    return Err(crate::ChunkDbError::Config(format!(
                        "column group references unknown column {:?}", column
                    )));
                }
                if !grouped.insert(column.as_str()) {
                    return Err(crate::ChunkDbError::Config(format!(
                        "column {:?} appears in more than one column group", column
                    )));
                }
            }
        }

        if self.partitioning.column_groups.len() == u16::MAX as usize && grouped.len() < names.len() {
            return Err(crate::ChunkDbError::Config(
                "implicit column group exceeds maximum number of groups".into(),
            ));
        }

        match &self.row_id_strategy {
            RowIdStrategy::Snowflake => {}
            RowIdStrategy::SingleColumn(column) => {
                let data_type = find_column(column)?.try_parse_data_type()?;
                if !data_type.is_integer() && data_type != DataType::Utf8 {
                    return Err(crate::ChunkDbError::Config(format!(
                        "row-id column {column:?} must be an integer or Utf8, got {data_type:?}"
                    )));
                }
            }
            RowIdStrategy::CompositeHash(columns) => {
                if columns.is_empty() {
                    return Err(crate::ChunkDbError::Config(
                        "CompositeHash row-id strategy needs at least one column".to_string(),
                    ));
                }
                for name in columns {
                    let column = find_column(name)?;
                    let data_type = column.try_parse_data_type()?;
                    if !matches!(
                        data_type,
                        DataType::Utf8
                            | DataType::Int32
                            | DataType::Int64
                            | DataType::UInt32
                            | DataType::UInt64
                    ) {
                        return Err(crate::ChunkDbError::Config(format!(
                            "CompositeHash column {:?} has unsupported type {:?}",
                            name, data_type
                        )));
                    }
                }
            }
        }

        Ok(())
    }

    /// Build Arrow schema from column configs
    /// Note: Includes __row_id as the first field (matches actual Parquet structure)
    pub fn arrow_schema(&self) -> Arc<Schema> {
        let mut fields = vec![Field::new("__row_id", DataType::UInt64, false)];

        fields.extend(self.columns.iter().map(|col| {
            let dt = parse_data_type(&col.data_type);
            Field::new(&col.name, dt, col.nullable)
        }));

        Arc::new(Schema::new(fields))
    }

    /// Get column group index for a column name
    pub fn column_group_index(&self, column_name: &str) -> Option<u16> {
        for (idx, group) in self.partitioning.column_groups.iter().enumerate() {
            if group.contains(&column_name.to_string()) {
                return Some(idx as u16);
            }
        }
        // If no groups defined, all columns in group 0
        if self.partitioning.column_groups.is_empty() {
            return Some(0);
        }
        None
    }

    /// Get primary key columns (marked with primary_key = true)
    pub fn primary_key_columns(&self) -> Vec<String> {
        self.columns.iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect()
    }

    /// Auto-detect row_id strategy from primary keys if not explicitly set
    pub fn infer_row_id_strategy(&mut self) {
        let pk_cols = self.primary_key_columns();

        if pk_cols.is_empty() {
            // No PK defined, use Snowflake
            self.row_id_strategy = RowIdStrategy::Snowflake;
        } else if pk_cols.len() == 1 {
            // Single PK column
            let col_name = &pk_cols[0];
            let col_config = self.columns.iter().find(|c| &c.name == col_name).unwrap();

            if col_config.parse_data_type().is_integer() {
                self.row_id_strategy = RowIdStrategy::SingleColumn(col_name.clone());
            } else {
                // String or other type, use hash
                self.row_id_strategy = RowIdStrategy::CompositeHash(vec![col_name.clone()]);
            }
        } else {
            // Composite PK, use hash
            self.row_id_strategy = RowIdStrategy::CompositeHash(pk_cols);
        }
    }
}

fn parse_data_type(s: &str) -> DataType {
    // Kept as an infallible compatibility helper. Database entry points call
    // `validate` first, so the fallback is unreachable for stored tables.
    try_parse_data_type(s).unwrap_or(DataType::Utf8)
}

fn try_parse_data_type(s: &str) -> crate::Result<DataType> {
    match s.to_lowercase().as_str() {
        "int8" => Ok(DataType::Int8),
        "int16" => Ok(DataType::Int16),
        "int32" => Ok(DataType::Int32),
        "int64" => Ok(DataType::Int64),
        "uint8" => Ok(DataType::UInt8),
        "uint16" => Ok(DataType::UInt16),
        "uint32" => Ok(DataType::UInt32),
        "uint64" => Ok(DataType::UInt64),
        "float32" | "float" => Ok(DataType::Float32),
        "float64" | "double" => Ok(DataType::Float64),
        "utf8" | "string" => Ok(DataType::Utf8),
        "bool" | "boolean" => Ok(DataType::Boolean),
        "date32" | "date" => Ok(DataType::Date32),
        "timestamp" => Ok(DataType::Timestamp(TimeUnit::Microsecond, None)),
        _ => Err(crate::ChunkDbError::Config(format!(
            "unknown column data type {:?}", s
        ))),
    }
}

