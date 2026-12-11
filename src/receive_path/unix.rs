use std::ffi::{CStr, CString};
use std::fs::{File, Metadata};
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use super::FileIdentity;

#[cfg(any(target_os = "linux", target_os = "android"))]
const DIRECTORY_ACCESS: libc::c_int = libc::O_PATH;
#[cfg(target_vendor = "apple")]
const DIRECTORY_ACCESS: libc::c_int = libc::O_SEARCH;
#[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
const DIRECTORY_ACCESS: libc::c_int = libc::O_RDONLY;

const DIRECTORY_FLAGS: libc::c_int = DIRECTORY_ACCESS | libc::O_DIRECTORY | libc::O_CLOEXEC;

pub(super) fn open_root(path: &Path) -> io::Result<File> {
    let path = CString::new(path.as_os_str().as_bytes())?;
    open_at(libc::AT_FDCWD, &path, DIRECTORY_FLAGS, 0)
}

pub(super) fn check_writable(directory: &File) -> io::Result<()> {
    // Access checks the opened directory, even if its original name has changed.
    if unsafe { libc::faccessat(directory.as_raw_fd(), c".".as_ptr(), libc::W_OK, 0) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(super) fn open_directory(
    parent: &File,
    name: &str,
    mode: Option<u32>,
    exclusive: bool,
) -> io::Result<(File, bool)> {
    let name = CString::new(name)?;
    let fd = parent.as_raw_fd();
    let flags = DIRECTORY_FLAGS | libc::O_NOFOLLOW;
    if let (true, Some(mode)) = (exclusive, mode) {
        make_directory(fd, &name, mode)?;
        return open_at(fd, &name, flags, 0).map(|file| (file, true));
    }
    match (open_at(fd, &name, flags, 0), mode) {
        (Err(error), Some(mode)) if error.kind() == io::ErrorKind::NotFound => {
            let created = match make_directory(fd, &name, mode) {
                Ok(()) => true,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => false,
                Err(error) => return Err(error),
            };
            open_at(fd, &name, flags, 0).map(|file| (file, created))
        }
        (result, _) => result.map(|file| (file, false)),
    }
}

fn make_directory(parent: RawFd, name: &CStr, mode: u32) -> io::Result<()> {
    // The directory handle and the single-component name stay valid through mkdirat.
    if unsafe { libc::mkdirat(parent, name.as_ptr(), (mode & 0o777) as libc::mode_t) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(super) fn check_entry(parent: &File, name: &str) -> io::Result<()> {
    stat_entry(parent, &CString::new(name)?).map(|_| ())
}

pub(super) fn open_file(
    parent: &File,
    name: &str,
    mode: u32,
    overwrite: bool,
    read: bool,
) -> io::Result<(File, bool)> {
    let name = CString::new(name)?;
    let access = if read { libc::O_RDWR } else { libc::O_WRONLY };
    let flags = access | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC;
    let fd = parent.as_raw_fd();
    if overwrite {
        match stat_entry(parent, &name).map(|stat| stat.st_mode & libc::S_IFMT) {
            Ok(libc::S_IFREG) => return open_at(fd, &name, flags, 0).map(|file| (file, false)),
            Ok(libc::S_IFDIR) => return Err(io::ErrorKind::IsADirectory.into()),
            Ok(_) => return Err(super::unsupported_file()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    open_at(fd, &name, flags | libc::O_CREAT | libc::O_EXCL, mode).map(|file| (file, true))
}

pub(super) fn file_identity(_file: &File, metadata: &Metadata) -> io::Result<FileIdentity> {
    Ok(FileIdentity {
        device: metadata.dev(),
        inode: u128::from(metadata.ino()),
    })
}

pub(super) fn link_count(_file: &File, metadata: &Metadata) -> io::Result<u64> {
    Ok(metadata.nlink())
}

pub(super) fn remove_entry(
    parent: &File,
    name: &str,
    identity: FileIdentity,
    is_dir: bool,
) -> io::Result<bool> {
    let name = CString::new(name)?;
    let stat = stat_entry(parent, &name)?;
    let kind = if is_dir { libc::S_IFDIR } else { libc::S_IFREG };
    // dev_t and ino_t vary in size across Unix platforms.
    #[allow(clippy::unnecessary_cast)]
    if (stat.st_mode & libc::S_IFMT) != kind
        || stat.st_dev as u64 != identity.device
        || u128::from(stat.st_ino) != identity.inode
    {
        return Ok(false);
    }
    let flags = if is_dir { libc::AT_REMOVEDIR } else { 0 };
    // unlinkat works within the verified parent. AT_REMOVEDIR only removes empty directories.
    if unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), flags) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(true)
}

fn stat_entry(parent: &File, name: &CStr) -> io::Result<libc::stat> {
    let mut stat = MaybeUninit::<libc::stat>::uninit();
    // fstatat initializes stat on success. The borrowed handle and name outlive the call.
    let result = unsafe {
        libc::fstatat(
            parent.as_raw_fd(),
            name.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { stat.assume_init() })
}

fn open_at(parent: RawFd, name: &CStr, flags: libc::c_int, mode: u32) -> io::Result<File> {
    // openat takes a NUL-terminated name and returns a new owned descriptor on success.
    let fd = unsafe { libc::openat(parent, name.as_ptr(), flags, mode & 0o777) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}
