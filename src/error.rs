use thiserror::Error;

#[derive(Error, Debug)]
pub enum ChunkDbError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    #[error("Catalog error: {0}")]
    Catalog(#[source] sled::Error),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Configuration error: {0}")]
    Config(String),

    /// `ChunkDb::open` does not accept a copy with a missing part, because it
    /// would look like a database with fewer rows.
    #[error("Incomplete database: {0}. Restore it from a backup")]
    Incomplete(String),

    #[error("Chunk not found: {0}")]
    ChunkNotFound(String),

    #[error("Invalid chunk filename: {0}")]
    InvalidChunkFilename(String),

    #[error("Invalid query: {0}")]
    InvalidQuery(String),

    /// The files are written, but other programs still find the previous list.
    #[error("table {table:?} is saved, but its manifest.json is not up to date: {source}")]
    Manifest {
        table: String,
        #[source]
        source: Box<ChunkDbError>,
    },

    #[error("buffered transaction {tx_id} committed, automatic flush failed: {source}")]
    BufferedCommit {
        tx_id: u64,
        #[source]
        source: Box<ChunkDbError>,
    },
}

pub type Result<T> = std::result::Result<T, ChunkDbError>;

impl From<sled::Error> for ChunkDbError {
    fn from(error: sled::Error) -> Self {
        match error {
            sled::Error::Corruption { .. } => Self::Incomplete("the catalog is damaged".into()),
            error => Self::Catalog(error),
        }
    }
}
