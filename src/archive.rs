use std::fs::File;
use std::io::{self, Read, Write};

use crate::comm::{FileReader, FileWriter, SourceFile};
use crate::escape;
use crate::receive_path::{self, Directory};

const MAX_ARCHIVE_HEADER_SIZE: usize = 16 * 1024 * 1024;

pub(crate) struct ArchiveFileReader {
    files: Vec<SourceFile>,
    headers: Vec<Vec<u8>>,
    path_id: i32,
    index: usize,
    started: bool,
    header_offset: usize,
    file: Option<File>,
    remaining: i64,
    size: i64,
}

impl ArchiveFileReader {
    pub(crate) fn new(files: Vec<SourceFile>, path_id: i32) -> io::Result<Self> {
        let mut headers = Vec::with_capacity(files.len());
        let mut size = 0_i64;
        for file in &files {
            if file.path_id != path_id || file.size < 0 || (file.is_dir && file.size != 0) {
                return Err(invalid_data("Invalid source file in archive"));
            }
            let serialized = file
                .marshal()
                .map_err(|error| invalid_data(format!("Marshal archive header failed: {error}")))?;
            let mut header = escape::encode_string(&serialized).into_bytes();
            header.push(b'\n');
            size = size
                .checked_add(
                    i64::try_from(header.len())
                        .map_err(|_| invalid_data("Archive size overflow"))?,
                )
                .and_then(|size| {
                    if file.is_dir {
                        Some(size)
                    } else {
                        size.checked_add(file.size)
                    }
                })
                .ok_or_else(|| invalid_data("Archive size overflow"))?;
            headers.push(header);
        }
        Ok(Self {
            files,
            headers,
            path_id,
            index: 0,
            started: false,
            header_offset: 0,
            file: None,
            remaining: 0,
            size,
        })
    }

    fn start_file(&mut self) -> io::Result<()> {
        let source = &self.files[self.index];
        if source.path_id != self.path_id || source.size < 0 || (source.is_dir && source.size != 0)
        {
            return Err(invalid_data("Invalid source file in archive"));
        }
        self.remaining = source.size;
        if source.is_dir {
            self.file = None;
        } else {
            self.file = Some(File::open(&source.abs_path)?);
        }
        self.header_offset = 0;
        self.started = true;
        Ok(())
    }
}

impl FileReader for ArchiveFileReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let mut written = 0;
        while written < buf.len() {
            if self.index >= self.files.len() {
                break;
            }
            if !self.started {
                self.start_file()?;
            }
            let header = &self.headers[self.index];
            if self.header_offset < header.len() {
                let count = (header.len() - self.header_offset).min(buf.len() - written);
                buf[written..written + count]
                    .copy_from_slice(&header[self.header_offset..self.header_offset + count]);
                self.header_offset += count;
                written += count;
                continue;
            }
            if self.remaining > 0 {
                let file = self
                    .file
                    .as_mut()
                    .ok_or_else(|| invalid_data("Missing archive source file"))?;
                let count = usize::try_from(self.remaining)
                    .unwrap_or(usize::MAX)
                    .min(buf.len() - written);
                let read = file.read(&mut buf[written..written + count])?;
                if read == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "Unexpected EOF in archive source file",
                    ));
                }
                self.remaining -= read as i64;
                written += read;
                continue;
            }
            self.file = None;
            self.index += 1;
            self.started = false;
        }
        Ok(written)
    }

    fn size(&self) -> i64 {
        self.size
    }

    fn close(&mut self) -> io::Result<()> {
        self.file = None;
        Ok(())
    }
}

pub(crate) struct ArchiveFileWriter {
    root: Directory,
    path_id: i32,
    overwrite: bool,
    header: Vec<u8>,
    file: Option<File>,
    remaining: u64,
    entries: usize,
}

impl ArchiveFileWriter {
    pub(crate) fn new(root: Directory, path_id: i32, overwrite: bool) -> Self {
        Self {
            root,
            path_id,
            overwrite,
            header: Vec::new(),
            file: None,
            remaining: 0,
            entries: 0,
        }
    }

    fn write_entry_header(&mut self, header: &[u8]) -> io::Result<()> {
        let encoded = std::str::from_utf8(header)
            .map_err(|error| invalid_data(format!("Invalid archive header encoding: {error}")))?;
        let decoded = escape::decode_string(encoded)
            .map_err(|error| invalid_data(format!("Decode archive header failed: {error}")))?;
        let json = std::str::from_utf8(&decoded)
            .map_err(|error| invalid_data(format!("Invalid archive JSON encoding: {error}")))?;
        let source: SourceFile = serde_json::from_str(json)
            .map_err(|error| invalid_data(format!("Invalid archive source file: {error}")))?;
        validate_archive_entry(&source, self.path_id)?;
        let [_, parents @ .., name] = source.rel_path.as_slice() else {
            return Err(invalid_data("Archive entry is missing a name"));
        };
        let parent = self.root.walk(parents.iter().map(String::as_str), None)?;
        let directory = parent.as_ref().unwrap_or(&self.root);
        let perm = source.perm.unwrap_or(0);
        if source.is_dir {
            directory.open_directory(name, Some(perm | 0o700))?;
        } else {
            let file = directory.open_file(name, perm | 0o600, self.overwrite, true)?;
            self.remaining = source.size as u64;
            self.file = Some(file);
            if self.remaining == 0 {
                self.file = None;
            }
        }
        self.entries += 1;
        Ok(())
    }
}

impl FileWriter for ArchiveFileWriter {
    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        let mut offset = 0;
        while offset < buf.len() {
            if self.remaining > 0 {
                let count = usize::try_from(self.remaining)
                    .unwrap_or(usize::MAX)
                    .min(buf.len() - offset);
                let file = self
                    .file
                    .as_mut()
                    .ok_or_else(|| invalid_data("Missing archive destination file"))?;
                file.write_all(&buf[offset..offset + count])?;
                self.remaining -= count as u64;
                offset += count;
                if self.remaining == 0 {
                    self.file = None;
                }
                continue;
            }
            if let Some(index) = buf[offset..].iter().position(|byte| *byte == b'\n') {
                if self.header.len() + index > MAX_ARCHIVE_HEADER_SIZE {
                    return Err(invalid_data("Archive header is too large"));
                }
                self.header.extend_from_slice(&buf[offset..offset + index]);
                let header = std::mem::take(&mut self.header);
                self.write_entry_header(&header)?;
                offset += index + 1;
            } else {
                if self.header.len() + buf.len() - offset > MAX_ARCHIVE_HEADER_SIZE {
                    return Err(invalid_data("Archive header is too large"));
                }
                self.header.extend_from_slice(&buf[offset..]);
                break;
            }
        }
        Ok(())
    }

    fn close(&mut self) -> io::Result<()> {
        if self.remaining != 0 || !self.header.is_empty() || self.entries == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "Truncated archive data",
            ));
        }
        if let Some(file) = self.file.as_mut() {
            file.flush()?;
        }
        self.file = None;
        Ok(())
    }

    fn size(&self) -> io::Result<u64> {
        Ok(0)
    }
}

fn validate_archive_entry(source: &SourceFile, path_id: i32) -> io::Result<()> {
    if source.path_id != path_id
        || source.rel_path.len() < 2
        || source.size < 0
        || source.archive
        || (source.is_dir && source.size != 0)
    {
        return Err(invalid_data("Invalid source file in archive"));
    }
    for part in &source.rel_path {
        receive_path::validate_name(part)?;
    }
    Ok(())
}
fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};

    fn snapshot(root: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
        fn visit(root: &Path, current: &Path, files: &mut BTreeMap<String, Option<Vec<u8>>>) {
            for entry in fs::read_dir(current).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                let name = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned();
                if path.is_dir() {
                    files.insert(name, None);
                    visit(root, &path, files);
                } else {
                    files.insert(name, Some(fs::read(path).unwrap()));
                }
            }
        }
        let mut files = BTreeMap::new();
        visit(root, root, &mut files);
        files
    }

    fn sample_directory(root: &Path) -> Vec<SourceFile> {
        fs::create_dir_all(root.join("nested/空")).unwrap();
        fs::create_dir(root.join("empty-dir")).unwrap();
        fs::write(root.join("empty-file"), []).unwrap();
        fs::write(root.join("nested/空/文件.txt"), "directory archive 😀\n").unwrap();
        crate::comm::check_paths_readable(&[root.to_path_buf()], true).unwrap()
    }

    fn copy_archive(reader: &mut ArchiveFileReader, writer: &mut ArchiveFileWriter, chunk: usize) {
        let mut data = vec![0; chunk];
        loop {
            let count = reader.read(&mut data).unwrap();
            if count == 0 {
                break;
            }
            writer.write_all(&data[..count]).unwrap();
        }
        writer.close().unwrap();
    }

    #[test]
    fn archive_round_trip_across_data_chunk_boundaries() {
        let source = tempfile::tempdir().unwrap();
        let source_root = source.path().join("bundle");
        let sources = sample_directory(&source_root);
        let children = sources[1..].to_vec();
        let expected = snapshot(&source_root);

        for chunk in [1, 7, 31, 4096] {
            let destination = tempfile::tempdir().unwrap();
            let destination_root = destination.path().join("bundle");
            fs::create_dir(&destination_root).unwrap();
            let mut reader = ArchiveFileReader::new(children.clone(), 0).unwrap();
            let mut writer =
                ArchiveFileWriter::new(Directory::open(&destination_root).unwrap(), 0, false);
            copy_archive(&mut reader, &mut writer, chunk);
            assert_eq!(snapshot(&destination_root), expected, "chunk size {chunk}");
        }
    }

    #[test]
    fn archive_writer_rejects_invalid_truncated_and_escaping_headers() {
        let destination = tempfile::tempdir().unwrap();
        let root = destination.path().join("bundle");
        fs::create_dir(&root).unwrap();

        let mut invalid = ArchiveFileWriter::new(Directory::open(&root).unwrap(), 0, false);
        assert!(invalid.write_all(b"not-an-archive-header\n").is_err());

        let mut truncated = ArchiveFileWriter::new(Directory::open(&root).unwrap(), 0, false);
        truncated.write_all(b"partial-header").unwrap();
        assert_eq!(
            truncated.close().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );

        let escaping = SourceFile {
            path_id: 0,
            abs_path: PathBuf::new(),
            rel_path: vec!["bundle".into(), "..".into(), "escaped.txt".into()],
            is_dir: false,
            archive: false,
            sub_files: Vec::new(),
            size: 0,
            perm: None,
        };
        let header = format!("{}\n", escape::encode_string(&escaping.marshal().unwrap()));
        let mut traversal = ArchiveFileWriter::new(Directory::open(&root).unwrap(), 0, false);
        assert!(traversal.write_all(header.as_bytes()).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn archive_writer_rejects_linked_parent_directory() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("folder")).unwrap();
        std::os::unix::fs::symlink("folder", root.path().join("linked")).unwrap();
        let source = serde_json::json!({
            "path_id": 0,
            "path_name": ["bundle", "linked", "file.txt"],
            "is_dir": false
        });
        let header = format!("{}\n", escape::encode_string(&source.to_string()));
        let mut writer = ArchiveFileWriter::new(Directory::open(root.path()).unwrap(), 0, false);

        assert_eq!(
            writer.write_all(header.as_bytes()).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
        assert!(
            root.path()
                .join("folder")
                .read_dir()
                .unwrap()
                .next()
                .is_none()
        );
    }

    #[test]
    fn archive_writer_keeps_its_open_destination_directory() {
        let destination = tempfile::tempdir().unwrap();
        let root = destination.path().join("bundle");
        let original = destination.path().join("original");
        fs::create_dir(&root).unwrap();
        let mut writer = ArchiveFileWriter::new(Directory::open(&root).unwrap(), 0, false);

        fs::rename(&root, &original).unwrap();
        fs::create_dir(&root).unwrap();

        let entry = serde_json::json!({
            "path_id": 0,
            "path_name": ["bundle", "empty.txt"],
            "is_dir": false
        });
        let line = format!("{}\n", escape::encode_string(&entry.to_string()));
        writer.write_all(line.as_bytes()).unwrap();
        writer.close().unwrap();

        assert!(original.join("empty.txt").is_file());
        assert!(root.read_dir().unwrap().next().is_none());
    }

    #[test]
    fn archive_cleanup_removes_its_entries_and_leaves_unrelated_contents() {
        let destination = tempfile::tempdir().unwrap();
        let mut directory = Directory::open(destination.path()).unwrap();
        let mut cleanup = Vec::new();
        directory.track_received(&mut cleanup);
        let root = directory.create_new_directory("bundle", 0o700).unwrap();
        let mut writer = ArchiveFileWriter::new(root, 0, false);
        let entry = serde_json::json!({
            "path_id": 0,
            "path_name": ["bundle", "received.txt"],
            "is_dir": false
        });
        let line = format!("{}\n", escape::encode_string(&entry.to_string()));
        writer.write_all(line.as_bytes()).unwrap();
        writer.close().unwrap();
        drop(writer);
        let bundle = destination.path().join("bundle");
        fs::write(bundle.join("other.txt"), b"unrelated").unwrap();

        assert_eq!(cleanup[0].delete_received().len(), 1);
        assert!(!bundle.join("received.txt").exists());
        assert_eq!(fs::read(bundle.join("other.txt")).unwrap(), b"unrelated");
    }
}
