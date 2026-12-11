use std::fs::{File, Metadata, OpenOptions};
use std::io;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::Path;
use std::ptr;

use windows::Wdk::Foundation::OBJECT_ATTRIBUTES;
use windows::Wdk::Storage::FileSystem::{
    FILE_CREATE, FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_IF,
    FILE_OPEN_REPARSE_POINT, FILE_SYNCHRONOUS_IO_NONALERT, NTCREATEFILE_CREATE_DISPOSITION,
    NTCREATEFILE_CREATE_OPTIONS, NtCreateFile,
};
use windows::Win32::Foundation::{BOOLEAN, HANDLE, RtlNtStatusToDosError, UNICODE_STRING};
use windows::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, DELETE, FILE_ACCESS_RIGHTS, FILE_ATTRIBUTE_NORMAL,
    FILE_DISPOSITION_INFO, FILE_FLAG_BACKUP_SEMANTICS, FILE_ID_INFO, FILE_READ_ATTRIBUTES,
    FILE_READ_DATA, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_TRAVERSE,
    FILE_WRITE_DATA, FileDispositionInfo, FileIdInfo, GetFileInformationByHandle,
    GetFileInformationByHandleEx, SYNCHRONIZE, SetFileInformationByHandle,
};
use windows::Win32::System::{IO::IO_STATUS_BLOCK, Kernel::OBJ_CASE_INSENSITIVE};
use windows::core::PWSTR;

use super::FileIdentity;

const DIRECTORY_ACCESS: FILE_ACCESS_RIGHTS =
    FILE_ACCESS_RIGHTS(FILE_TRAVERSE.0 | FILE_READ_ATTRIBUTES.0 | SYNCHRONIZE.0);
// NtCreateFile reports FILE_CREATED in IO_STATUS_BLOCK.Information for a new entry.
const FILE_CREATED: usize = 2;

pub(super) fn open_root(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .access_mode(DIRECTORY_ACCESS.0)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS.0)
        .open(path)
}

pub(super) fn open_directory(
    parent: &File,
    name: &str,
    mode: Option<u32>,
    exclusive: bool,
) -> io::Result<(File, bool)> {
    let disposition = match (mode, exclusive) {
        (Some(_), true) => FILE_CREATE,
        (Some(_), false) => FILE_OPEN_IF,
        (None, _) => FILE_OPEN,
    };
    open_at(
        parent,
        name,
        DIRECTORY_ACCESS,
        disposition,
        FILE_DIRECTORY_FILE,
    )
}

pub(super) fn check_entry(parent: &File, name: &str) -> io::Result<()> {
    open_at(
        parent,
        name,
        FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        FILE_OPEN,
        NTCREATEFILE_CREATE_OPTIONS(0),
    )
    .map(drop)
}

pub(super) fn open_file(
    parent: &File,
    name: &str,
    _mode: u32,
    overwrite: bool,
    read: bool,
) -> io::Result<(File, bool)> {
    let disposition = if overwrite { FILE_OPEN_IF } else { FILE_CREATE };
    let mut access = FILE_WRITE_DATA | FILE_READ_ATTRIBUTES | SYNCHRONIZE;
    if read {
        access |= FILE_READ_DATA;
    }
    open_at(parent, name, access, disposition, FILE_NON_DIRECTORY_FILE)
}

pub(super) fn file_identity(file: &File, _metadata: &Metadata) -> io::Result<FileIdentity> {
    let mut info = FILE_ID_INFO::default();
    // FileIdInfo gives the full identifier on file systems with 128-bit file IDs.
    unsafe {
        GetFileInformationByHandleEx(
            HANDLE(file.as_raw_handle()),
            FileIdInfo,
            ptr::from_mut(&mut info).cast(),
            std::mem::size_of_val(&info) as u32,
        )
    }
    .map_err(io::Error::other)?;
    let inode = u128::from_ne_bytes(info.FileId.Identifier);
    if inode == 0 {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(FileIdentity {
        device: info.VolumeSerialNumber,
        inode,
    })
}

pub(super) fn link_count(file: &File, _metadata: &Metadata) -> io::Result<u64> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    // The file keeps the handle valid for the duration of the call.
    unsafe { GetFileInformationByHandle(HANDLE(file.as_raw_handle()), &mut info) }
        .map_err(io::Error::other)?;
    Ok(u64::from(info.nNumberOfLinks))
}

pub(super) fn remove_entry(
    parent: &File,
    name: &str,
    identity: FileIdentity,
    is_dir: bool,
) -> io::Result<bool> {
    let options = if is_dir {
        FILE_DIRECTORY_FILE
    } else {
        FILE_NON_DIRECTORY_FILE
    };
    let (file, _) = open_at(
        parent,
        name,
        DELETE | FILE_READ_ATTRIBUTES | SYNCHRONIZE,
        FILE_OPEN,
        options,
    )?;
    let metadata = file.metadata()?;
    if super::is_link(&metadata) || file_identity(&file, &metadata)? != identity {
        return Ok(false);
    }
    let disposition = FILE_DISPOSITION_INFO {
        DeleteFile: BOOLEAN(1),
    };
    // Apply the deletion to the same handle that was just checked.
    unsafe {
        SetFileInformationByHandle(
            HANDLE(file.as_raw_handle()),
            FileDispositionInfo,
            ptr::from_ref(&disposition).cast(),
            std::mem::size_of_val(&disposition) as u32,
        )
    }
    .map_err(io::Error::other)?;
    Ok(true)
}

fn open_at(
    parent: &File,
    name: &str,
    access: FILE_ACCESS_RIGHTS,
    disposition: NTCREATEFILE_CREATE_DISPOSITION,
    options: NTCREATEFILE_CREATE_OPTIONS,
) -> io::Result<(File, bool)> {
    let mut encoded: Vec<u16> = name.encode_utf16().collect();
    let length = u16::try_from(std::mem::size_of_val(encoded.as_slice()))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "File name too long"))?;
    let mut name = UNICODE_STRING {
        Length: length,
        MaximumLength: length,
        Buffer: PWSTR(encoded.as_mut_ptr()),
    };
    let attributes = OBJECT_ATTRIBUTES {
        Length: std::mem::size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: HANDLE(parent.as_raw_handle()),
        ObjectName: &mut name,
        Attributes: OBJ_CASE_INSENSITIVE as u32,
        SecurityDescriptor: ptr::null(),
        SecurityQualityOfService: ptr::null(),
    };
    let mut handle = HANDLE::default();
    let mut status_block = IO_STATUS_BLOCK::default();
    // The directory handle and the UTF-16 name stay valid through this synchronous call.
    let status = unsafe {
        NtCreateFile(
            &mut handle,
            access,
            &attributes,
            &mut status_block,
            None,
            FILE_ATTRIBUTE_NORMAL,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            disposition,
            options | FILE_OPEN_REPARSE_POINT | FILE_SYNCHRONOUS_IO_NONALERT,
            None,
            0,
        )
    };
    if status.is_err() {
        return Err(io::Error::from_raw_os_error(
            unsafe { RtlNtStatusToDosError(status) } as i32,
        ));
    }
    Ok((
        unsafe { File::from_raw_handle(handle.0) },
        status_block.Information == FILE_CREATED,
    ))
}
