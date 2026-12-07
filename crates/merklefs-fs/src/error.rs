use merklefs_cas::CasError;
use merklefs_format::FormatError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum FsError {
    #[error("entry not found")]
    NotFound,

    #[error("entry already exists")]
    AlreadyExists,

    #[error("not a directory")]
    NotDir,

    #[error("is a directory")]
    IsDir,

    #[error("directory not empty")]
    NotEmpty,

    #[error("invalid argument: {0}")]
    InvalidArg(&'static str),

    #[error("file too large")]
    FileTooLarge,

    #[error("read-only filesystem")]
    ReadOnly,

    #[error("operation not supported")]
    NotSupported,

    #[error("resource busy: {0}")]
    Busy(&'static str),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("CAS error: {0}")]
    Cas(#[from] CasError),

    #[error("format error: {0}")]
    Format(#[from] FormatError),
}

impl FsError {
    pub fn to_errno(&self) -> i32 {
        match self {
            FsError::NotFound => libc::ENOENT,
            FsError::AlreadyExists => libc::EEXIST,
            FsError::NotDir => libc::ENOTDIR,
            FsError::IsDir => libc::EISDIR,
            FsError::NotEmpty => libc::ENOTEMPTY,
            FsError::InvalidArg(_) => libc::EINVAL,
            FsError::FileTooLarge => libc::EFBIG,
            FsError::ReadOnly => libc::EROFS,
            FsError::NotSupported => libc::EOPNOTSUPP,
            FsError::Busy(_) => libc::EBUSY,
            FsError::Io(e) => e.raw_os_error().unwrap_or(libc::EIO),
            FsError::Cas(CasError::NotFound(_)) => libc::ENOENT,
            FsError::Cas(CasError::Io(e)) => e.raw_os_error().unwrap_or(libc::EIO),
            FsError::Cas(_) | FsError::Format(_) => libc::EIO,
        }
    }
}
