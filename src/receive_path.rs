use std::fs::{File, Metadata};
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

#[cfg(unix)]
#[path = "receive_path/unix.rs"]
mod platform;
#[cfg(windows)]
#[path = "receive_path/windows.rs"]
mod platform;

pub(crate) fn validate_name(name: &str) -> io::Result<()> {
    let mut parts = Path::new(name).components();
    if name.contains(['/', '\\', '\0'])
        || !matches!(parts.next(), Some(Component::Normal(_)))
        || parts.next().is_some()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Expected a single file or directory name",
        ));
    }
    #[cfg(windows)]
    if !valid_windows_name(name) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid Windows file or directory name",
        ));
    }
    Ok(())
}

#[cfg(windows)]
fn valid_windows_name(name: &str) -> bool {
    if name.ends_with([' ', '.'])
        || name.contains([':', '<', '>', '"', '|', '?', '*'])
        || name.bytes().any(|byte| byte < 32)
    {
        return false;
    }
    let stem = name.split('.').next().unwrap_or("").trim_end_matches(' ');
    let stem = stem.to_ascii_uppercase();
    if matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) {
        return false;
    }
    !matches!(
        stem.strip_prefix("COM")
            .or_else(|| stem.strip_prefix("LPT")),
        Some("1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³")
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u128,
}

struct ReceivedEntry {
    path: PathBuf,
    identity: FileIdentity,
    parent: FileIdentity,
    is_dir: bool,
}

pub(crate) struct Cleanup {
    root: Directory,
    entries: Mutex<Vec<ReceivedEntry>>,
}

impl Cleanup {
    pub(crate) fn delete_received(&self) -> Vec<String> {
        let mut entries = self
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut deleted = Vec::new();
        let mut retry = Vec::new();
        for entry in entries.drain(..).rev() {
            match self.delete_entry(&entry) {
                Ok(true) => deleted.push(entry.path.to_string_lossy().into_owned()),
                Ok(false) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(_) => retry.push(entry),
            }
        }
        entries.extend(retry.into_iter().rev());
        deleted
    }

    fn delete_entry(&self, entry: &ReceivedEntry) -> io::Result<bool> {
        let (Some(relative), Some(name)) = (
            entry
                .path
                .parent()
                .and_then(|path| path.strip_prefix(self.root.path()).ok()),
            entry.path.file_name().and_then(|name| name.to_str()),
        ) else {
            return Ok(false);
        };
        let Some(parents) = relative
            .iter()
            .map(|part| part.to_str())
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(false);
        };
        let parent = self.root.walk(parents, None)?;
        let parent = parent.as_ref().unwrap_or(&self.root);
        if parent.identity != Some(entry.parent) {
            return Ok(false);
        }
        platform::remove_entry(&parent.handle, name, entry.identity, entry.is_dir)
    }
}

#[derive(Clone)]
pub(crate) struct Directory {
    handle: Arc<File>,
    identity: Option<FileIdentity>,
    // Keep the original path for reporting. Child opens use only the handle.
    path: PathBuf,
    cleanup: Option<Arc<Cleanup>>,
}

impl Directory {
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        let handle = platform::open_root(path)?;
        let metadata = handle.metadata()?;
        if !metadata.is_dir() {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        Ok(Self {
            identity: platform::file_identity(&handle, &metadata).ok(),
            handle: Arc::new(handle),
            path: path.to_path_buf(),
            cleanup: None,
        })
    }

    pub(crate) fn open_writable(path: &Path) -> io::Result<Self> {
        let directory = Self::open(path)?;
        #[cfg(unix)]
        platform::check_writable(&directory.handle)?;
        Ok(directory)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn track_received(&mut self, tracked: &mut Vec<Arc<Cleanup>>) {
        if self.cleanup.is_some() {
            return;
        }
        if let Some(cleanup) = tracked.iter().find(|cleanup| {
            self.identity.is_some()
                && cleanup.root.identity == self.identity
                && cleanup.root.path == self.path
        }) {
            self.cleanup = Some(cleanup.clone());
            return;
        }
        let cleanup = Arc::new(Cleanup {
            root: self.clone(),
            entries: Mutex::new(Vec::new()),
        });
        self.cleanup = Some(cleanup.clone());
        tracked.push(cleanup);
    }

    fn record_entry(&self, path: PathBuf, identity: FileIdentity, is_dir: bool) {
        if let (Some(cleanup), Some(parent)) = (&self.cleanup, self.identity) {
            let mut entries = cleanup
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            entries.push(ReceivedEntry {
                path,
                identity,
                parent,
                is_dir,
            });
        }
    }

    pub(crate) fn check_entry(&self, name: &str) -> io::Result<()> {
        validate_name(name)?;
        platform::check_entry(&self.handle, name)
    }

    pub(crate) fn open_directory(&self, name: &str, mode: Option<u32>) -> io::Result<Self> {
        self.open_child(name, mode, false)
    }

    pub(crate) fn create_new_directory(&self, name: &str, mode: u32) -> io::Result<Self> {
        self.open_child(name, Some(mode), true)
    }

    fn open_child(&self, name: &str, mode: Option<u32>, exclusive: bool) -> io::Result<Self> {
        validate_name(name)?;
        let (handle, created) = platform::open_directory(&self.handle, name, mode, exclusive)?;
        let metadata = handle.metadata()?;
        if is_link(&metadata) || !metadata.is_dir() {
            return Err(io::ErrorKind::NotADirectory.into());
        }
        let path = self.path.join(name);
        let identity = platform::file_identity(&handle, &metadata).ok();
        if created && let Some(identity) = identity {
            self.record_entry(path.clone(), identity, true);
        }
        Ok(Self {
            handle: Arc::new(handle),
            identity,
            path,
            cleanup: self.cleanup.clone(),
        })
    }

    pub(crate) fn walk<'a>(
        &self,
        names: impl IntoIterator<Item = &'a str>,
        mode: Option<u32>,
    ) -> io::Result<Option<Self>> {
        let mut parent = None;
        for name in names {
            parent = Some(parent.as_ref().unwrap_or(self).open_directory(name, mode)?);
        }
        Ok(parent)
    }

    pub(crate) fn open_file(
        &self,
        name: &str,
        mode: u32,
        overwrite: bool,
        truncate: bool,
    ) -> io::Result<File> {
        validate_name(name)?;
        let (file, created) = platform::open_file(&self.handle, name, mode, overwrite, !truncate)?;
        let metadata = file.metadata()?;
        check_file_type(&metadata)?;
        if platform::link_count(&file, &metadata)? > 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Refusing to write to a hard-linked file",
            ));
        }
        if created
            && self.cleanup.is_some()
            && let Ok(identity) = platform::file_identity(&file, &metadata)
        {
            self.record_entry(self.path.join(name), identity, false);
        }
        if truncate {
            file.set_len(0)?;
        }
        Ok(file)
    }
}

fn check_file_type(metadata: &Metadata) -> io::Result<()> {
    if !is_link(metadata) {
        if metadata.is_file() {
            return Ok(());
        }
        if metadata.is_dir() {
            return Err(io::ErrorKind::IsADirectory.into());
        }
    }
    Err(unsupported_file())
}

fn unsupported_file() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "Expected a regular file without links",
    )
}

#[cfg(not(windows))]
fn is_link(metadata: &Metadata) -> bool {
    metadata.is_symlink()
}

#[cfg(windows)]
fn is_link(metadata: &Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    use windows::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
    metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT.0 != 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;

    #[test]
    fn receive_names_must_be_single_path_components() {
        for name in ["文件.txt", ".hidden", "a..b", "two words"] {
            assert!(validate_name(name).is_ok(), "{name:?}");
        }
        for name in ["", ".", "..", "two/names", "two\\names", "contains\0nul"] {
            assert!(validate_name(name).is_err(), "{name:?}");
        }
    }

    #[test]
    fn relative_file_open_keeps_the_checked_parent_after_rename() {
        let destination = tempfile::tempdir().unwrap();
        let name = destination.path().join("parent");
        let original = destination.path().join("original");
        fs::create_dir(&name).unwrap();
        let root = Directory::open(destination.path()).unwrap();
        let parent = root.open_directory("parent", None).unwrap();

        fs::rename(&name, &original).unwrap();
        fs::create_dir(&name).unwrap();

        let mut file = parent.open_file("data.txt", 0o600, false, true).unwrap();
        file.write_all(b"received").unwrap();
        drop(file);
        parent.open_directory("child", Some(0o700)).unwrap();

        assert_eq!(fs::read(original.join("data.txt")).unwrap(), b"received");
        assert!(original.join("child").is_dir());
        assert!(name.read_dir().unwrap().next().is_none());
    }

    #[test]
    fn exclusive_directory_creation_does_not_reuse_an_existing_name() {
        let destination = tempfile::tempdir().unwrap();
        let root = Directory::open(destination.path()).unwrap();
        fs::create_dir(destination.path().join("bundle")).unwrap();

        let Err(error) = root.create_new_directory("bundle", 0o700) else {
            panic!("exclusive directory creation reused an existing directory");
        };
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    }

    #[cfg(windows)]
    #[test]
    fn receive_names_reject_windows_devices_and_special_paths() {
        for name in [
            "C:relative",
            "file:stream",
            "NUL.txt",
            "com¹.log",
            "name.",
            "name ",
        ] {
            assert!(validate_name(name).is_err(), "{name:?}");
        }
    }
}
