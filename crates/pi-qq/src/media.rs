//! Explicit final-response attachments, not files encountered while inspecting tools.
//! Stage bytes privately so retries/restarts never upload a changed source file.
use crate::protocol;
use anyhow::{Result, ensure};
use pulldown_cmark::{Event, Parser, Tag, TagEnd};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    path::{Path, PathBuf},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Attachment {
    pub path: PathBuf,
    pub sha256: String,
    // The legacy outbox has only path and sha256 and contains images exclusively.
    #[serde(default)]
    pub file_name: Option<String>,
}

impl Attachment {
    pub fn upload_name(&self) -> (u8, String) {
        if let Some(name) = &self.file_name {
            (4, name.clone())
        } else {
            let ext = self
                .path
                .extension()
                .and_then(|ext| ext.to_str())
                .unwrap_or("png");
            (1, format!("image.{ext}"))
        }
    }
}

fn local_path(value: &str) -> Option<PathBuf> {
    if value.starts_with("file://") {
        return reqwest::Url::parse(value).ok()?.to_file_path().ok();
    }
    let path = PathBuf::from(value);
    path.is_absolute().then_some(path)
}

/// Markdown parser offsets keep examples in code blocks/inline code inert.
fn extract(text: &str) -> (String, Vec<PathBuf>) {
    let mut spans: Vec<(Range<usize>, PathBuf)> = vec![];
    let mut code = vec![];
    let mut code_start = None;
    let mut image = None;
    for (event, range) in Parser::new(text).into_offset_iter() {
        match event {
            Event::Start(Tag::CodeBlock(_)) => code_start = Some(range.start),
            Event::End(TagEnd::CodeBlock) => {
                if let Some(start) = code_start.take() {
                    code.push(start..range.end);
                }
            }
            Event::Code(_) => code.push(range),
            Event::Start(Tag::Image { dest_url, .. }) => {
                image = local_path(&dest_url).map(|path| (range.start, path));
            }
            Event::End(TagEnd::Image) => {
                if let Some((start, path)) = image.take() {
                    spans.push((start..range.end, path));
                }
            }
            _ => {}
        }
    }
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        let range = offset..offset + line.len();
        offset += line.len();
        if code
            .iter()
            .any(|r| r.start < range.end && r.end > range.start)
            || spans
                .iter()
                .any(|(r, _)| r.start < range.end && r.end > range.start)
        {
            continue;
        }
        if let Some(value) = line.trim().strip_prefix("MEDIA:")
            && let Some(path) = local_path(value.trim().trim_matches('"'))
        {
            spans.push((range, path));
        }
    }
    spans.sort_by_key(|(r, _)| r.start);
    let mut clean = String::new();
    let mut paths = vec![];
    let mut position = 0;
    for (range, path) in spans {
        if range.start < position {
            continue;
        }
        clean.push_str(&text[position..range.start]);
        paths.push(path);
        position = range.end;
    }
    clean.push_str(&text[position..]);
    (clean, paths)
}

pub fn image_extension(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("png")
    } else if bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        Some("jpg")
    } else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        Some("gif")
    } else if bytes.len() >= 12 && bytes.starts_with(b"RIFF") && &bytes[8..12] == b"WEBP" {
        Some("webp")
    } else {
        None
    }
}

fn open_regular(path: &Path) -> Result<tokio::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    // Do not block on a FIFO/device or follow a last-component symlink.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(path)?;
    ensure!(file.metadata()?.is_file(), "Not a regular file");
    Ok(tokio::fs::File::from_std(file))
}

pub async fn open_staged(attachment: &Attachment) -> Result<(tokio::fs::File, u64)> {
    let file = open_regular(&attachment.path)?;
    let size = file.metadata().await?.len();
    Ok((file, size))
}

async fn stage(path: &Path, spool: &Path) -> Result<Attachment> {
    use std::os::unix::fs::PermissionsExt;
    let mut source = open_regular(path)?;
    std::fs::create_dir_all(spool)?;
    std::fs::set_permissions(spool, std::fs::Permissions::from_mode(0o700))?;
    let temp = tempfile::NamedTempFile::new_in(spool)?;
    let mut dest = tokio::fs::File::from_std(temp.reopen()?);
    let mut hash = Sha256::new();
    let mut header = Vec::with_capacity(12);
    let mut buf = vec![0; 64 * 1024];
    loop {
        let n = source.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        let prefix = (12 - header.len()).min(n);
        header.extend_from_slice(&buf[..prefix]);
        hash.update(&buf[..n]);
        dest.write_all(&buf[..n]).await?;
    }
    dest.flush().await?;
    dest.sync_all().await?;
    drop(dest);
    let hash = format!("{:x}", hash.finalize());
    let extension = image_extension(&header);
    let file_name = extension.is_none().then(|| {
        path.file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .replace(['\r', '\n'], "_")
    });
    let attachment = Attachment {
        path: spool.join(format!("{hash}.{}", extension.unwrap_or("file"))),
        sha256: hash,
        file_name,
    };
    match temp.persist_noclobber(&attachment.path) {
        Ok(_) => {}
        Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    Ok(attachment)
}

/// Text first, then attachments, sharing QQ's five-message reply sequence budget.
pub async fn prepare(text: &str, spool: &Path) -> (Vec<String>, BTreeMap<usize, Attachment>) {
    prepare_with_budget(text, spool, 5).await
}

pub async fn prepare_with_budget(
    text: &str,
    spool: &Path,
    messages: usize,
) -> (Vec<String>, BTreeMap<usize, Attachment>) {
    let messages = messages.clamp(1, 5);
    let attachment_limit = messages.saturating_sub(1);
    let (mut clean, paths) = extract(text);
    let mut staged = vec![];
    let mut seen = BTreeSet::new();
    for path in paths {
        if staged.len() >= attachment_limit {
            clean.push_str(&format!(
                "\n[附件数量超过本次 QQ 回复额度，最多发送 {attachment_limit} 个。]\n"
            ));
            break;
        }
        match stage(&path, spool).await {
            Ok(attachment)
                if seen.insert((attachment.sha256.clone(), attachment.file_name.clone())) =>
            {
                staged.push(attachment)
            }
            Ok(_) => {}
            Err(_) => clean.push_str("\n[附件未发送：无法读取或暂存本地文件。]\n"),
        }
    }
    let mut chunks = if clean.trim().is_empty() && !staged.is_empty() {
        vec![]
    } else {
        protocol::chunks(clean.trim())
    };
    let budget = messages - staged.len();
    if chunks.len() > budget {
        chunks.truncate(budget);
        let note = "\n[文本已截断，完整结果保存在 pi-runtime 中]";
        let last = chunks.last_mut().unwrap();
        while last.len() + note.len() > 3500 {
            last.pop();
        }
        last.push_str(note);
    }
    let mut images = BTreeMap::new();
    for attachment in staged {
        chunks.push(
            if attachment.file_name.is_some() {
                "[文件]"
            } else {
                "[图片]"
            }
            .into(),
        );
        images.insert(chunks.len() - 1, attachment);
    }
    (chunks, images)
}

#[cfg(test)]
mod tests {
    use super::*;
    const PNG: &[u8] = b"\x89PNG\r\n\x1a\nimage fixture";

    #[test]
    fn extracts_local_markdown_and_media_but_not_code_or_remote_urls() {
        let text = "before\n![qr](</tmp/a (1).png>)\nMEDIA:/tmp/b.png\n`MEDIA:/tmp/inline.png`\n```\n![example](/tmp/code.png)\nMEDIA:/tmp/example.png\n```\n![remote](https://example.com/a.png)\nafter";
        let (clean, paths) = extract(text);
        assert_eq!(
            paths,
            vec![PathBuf::from("/tmp/a (1).png"), PathBuf::from("/tmp/b.png")]
        );
        assert!(clean.contains("![example](/tmp/code.png)"));
        assert!(clean.contains("MEDIA:/tmp/inline.png"));
        assert!(clean.contains("https://example.com/a.png"));
        assert!(!clean.contains("MEDIA:/tmp/b.png"));
        assert_eq!(
            local_path("file:///tmp/a%20b.png"),
            Some(PathBuf::from("/tmp/a b.png"))
        );
        assert!(local_path("relative.png").is_none());
    }

    #[tokio::test]
    async fn stages_private_bytes_and_deduplicates_references() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir()?;
        let source = dir.path().join("source.png");
        std::fs::write(&source, PNG)?;
        let spool = dir.path().join("outbox");
        let text = format!(
            "配对码：test\n![qr]({})\nMEDIA:{}",
            source.display(),
            source.display()
        );
        let (chunks, images) = prepare(&text, &spool).await;
        assert_eq!(chunks, vec!["配对码：test", "[图片]"]);
        assert_eq!(images.len(), 1);
        let image = &images[&1];
        assert_eq!(
            std::fs::metadata(&image.path)?.permissions().mode() & 0o777,
            0o600
        );
        std::fs::write(&source, b"changed")?;
        let (mut file, size) = open_staged(image).await?;
        assert_eq!(size as usize, PNG.len());
        let mut bytes = vec![];
        file.read_to_end(&mut bytes).await?;
        assert_eq!(bytes, PNG);
        let changed = b"\x89PNG\r\n\x1a\nchanged";
        std::fs::write(&image.path, changed)?;
        let (mut file, size) = open_staged(image).await?;
        let mut bytes = vec![];
        file.read_to_end(&mut bytes).await?;
        assert_eq!(size, changed.len() as u64);
        assert_eq!(bytes, changed);
        Ok(())
    }

    #[tokio::test]
    async fn image_only_and_bad_references_do_not_claim_false_success() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let source = dir.path().join("image");
        std::fs::write(&source, PNG)?;
        let (chunks, images) = prepare(
            &format!("MEDIA:{}", source.display()),
            &dir.path().join("outbox"),
        )
        .await;
        assert_eq!(chunks, vec!["[图片]"]);
        assert_eq!(images.len(), 1);
        let (chunks, images) =
            prepare("![qr](/does-not-exist.png)", &dir.path().join("outbox")).await;
        assert!(images.is_empty());
        assert!(chunks[0].contains("附件未发送"));
        assert!(!chunks[0].contains("/does-not-exist"));
        Ok(())
    }

    #[tokio::test]
    async fn supports_arbitrary_regular_files_and_sizes_above_the_old_image_limit() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let source = dir.path().join("script.sh");
        std::fs::write(&source, b"#!/bin/sh\necho example\n")?;
        let spool = dir.path().join("outbox");
        let (chunks, attachments) = prepare(&format!("MEDIA:{}", source.display()), &spool).await;
        assert_eq!(chunks, ["[文件]"]);
        assert_eq!(attachments[&0].upload_name(), (4, "script.sh".into()));
        let big = dir.path().join("large");
        let f = std::fs::File::create(&big)?;
        f.set_len(11 * 1024 * 1024)?;
        assert_eq!(
            open_staged(&stage(&big, &spool).await?).await?.1,
            11 * 1024 * 1024
        );
        assert!(open_regular(dir.path()).is_err());
        std::os::unix::fs::symlink(&source, dir.path().join("link"))?;
        assert!(open_regular(&dir.path().join("link")).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn combined_parts_share_the_five_message_budget() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut text = "中文".repeat(10000);
        for i in 0..5 {
            let source = dir.path().join(format!("{i}.png"));
            std::fs::write(&source, [PNG, &[i]].concat())?;
            text.push_str(&format!("\nMEDIA:{}\n", source.display()));
        }
        let (chunks, images) = prepare(&text, &dir.path().join("outbox")).await;
        assert_eq!(chunks.len(), 5);
        assert_eq!(images.len(), 4);
        assert!(chunks[0].len() <= 3500);
        assert!(chunks[0].contains("截断"));
        Ok(())
    }
}
