use std::collections::HashMap;

use anyhow::Result;
use serde::Deserialize;

use super::{HTTP_UPLOAD_TIMEOUT, OpenimHttpClient};

const UPLOAD_PART_CONCURRENCY: usize = 4;
const UPLOAD_SIGN_BATCH_SIZE: usize = 20;
const UPLOAD_SIGN_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(60);
const UPLOAD_PART_MAX_ATTEMPTS: usize = 3;
const UPLOAD_BACKOFF_MS: [u64; 2] = [500, 1500];

static UPLOAD_CANCELS: std::sync::OnceLock<
    std::sync::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>,
> = std::sync::OnceLock::new();

static UPLOAD_HASH_LOCKS: std::sync::OnceLock<
    std::sync::Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>>,
> = std::sync::OnceLock::new();

fn upload_cancels(
) -> &'static std::sync::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>> {
    UPLOAD_CANCELS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn upload_hash_locks(
) -> &'static std::sync::Mutex<HashMap<String, std::sync::Weak<tokio::sync::Mutex<()>>>> {
    UPLOAD_HASH_LOCKS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// 主动取消正在进行的分片上传（返回是否命中了活跃的上传任务）
pub fn cancel_upload(cancel_id: &str) -> bool {
    if cancel_id.is_empty() {
        return false;
    }
    let sender = upload_cancels()
        .lock()
        .ok()
        .and_then(|m| m.get(cancel_id).cloned());
    if let Some(tx) = sender {
        let _ = tx.send(true);
        true
    } else {
        false
    }
}

struct CancelGuard {
    id: String,
}

impl CancelGuard {
    fn register(id: &str) -> (Self, tokio::sync::watch::Receiver<bool>) {
        let (tx, rx) = tokio::sync::watch::channel(false);
        if let Ok(mut map) = upload_cancels().lock() {
            map.insert(id.to_string(), tx);
        }
        (Self { id: id.to_string() }, rx)
    }
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        if let Ok(mut map) = upload_cancels().lock() {
            map.remove(&self.id);
        }
    }
}

/// 获取指定文件哈希的并发互斥锁（避免同文件并发上传互相覆盖断点，结束后自动释放）
async fn acquire_hash_lock(file_hash: &str) -> tokio::sync::OwnedMutexGuard<()> {
    let arc = {
        let mut map = upload_hash_locks()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.retain(|_, w| w.strong_count() > 0);
        if let Some(existing) = map.get(file_hash).and_then(|w| w.upgrade()) {
            existing
        } else {
            let fresh = std::sync::Arc::new(tokio::sync::Mutex::new(()));
            map.insert(file_hash.to_string(), std::sync::Arc::downgrade(&fresh));
            fresh
        }
    };
    arc.lock_owned().await
}

fn is_cancelled(rx: &Option<tokio::sync::watch::Receiver<bool>>) -> bool {
    rx.as_ref().is_some_and(|r| *r.borrow())
}

fn is_upload_not_found(err: &anyhow::Error) -> bool {
    let msg = err.to_string().to_ascii_lowercase();
    msg.contains("nosuchupload") || msg.contains("status=404") || msg.contains("404 not found")
}

async fn with_cancel<T>(
    fut: impl std::future::Future<Output = Result<T>>,
    cancel_rx: &mut Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<T> {
    if let Some(rx) = cancel_rx.as_mut() {
        if *rx.borrow() {
            anyhow::bail!("upload cancelled");
        }
        tokio::select! {
            res = fut => res,
            _ = rx.changed() => {
                anyhow::bail!("upload cancelled");
            }
        }
    } else {
        fut.await
    }
}

async fn sleep_or_cancel(
    duration: std::time::Duration,
    cancel_rx: &mut Option<tokio::sync::watch::Receiver<bool>>,
) -> bool {
    if let Some(rx) = cancel_rx.as_mut() {
        if *rx.borrow() {
            return true;
        }
        tokio::select! {
            _ = tokio::time::sleep(duration) => false,
            _ = rx.changed() => *rx.borrow(),
        }
    } else {
        tokio::time::sleep(duration).await;
        false
    }
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KeyValues {
    key: String,
    #[serde(default)]
    values: Option<Vec<String>>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SignPart {
    #[serde(default)]
    part_number: i32,
    #[serde(default)]
    url: String,
    #[serde(default)]
    query: Option<Vec<KeyValues>>,
    #[serde(default)]
    header: Option<Vec<KeyValues>>,
}

#[derive(Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct AuthSignParts {
    #[serde(default)]
    url: String,
    #[serde(default)]
    query: Option<Vec<KeyValues>>,
    #[serde(default)]
    header: Option<Vec<KeyValues>>,
    #[serde(default)]
    parts: Option<Vec<SignPart>>,
}

struct SignCache {
    base_sign: AuthSignParts,
    parts: HashMap<i32, (SignPart, std::time::Instant)>,
}

impl SignCache {
    fn base_only(&self) -> AuthSignParts {
        AuthSignParts {
            url: self.base_sign.url.clone(),
            query: self.base_sign.query.clone(),
            header: self.base_sign.header.clone(),
            parts: None,
        }
    }

    fn is_fresh(&self, part_number: i32) -> bool {
        self.parts
            .get(&part_number)
            .is_some_and(|(_, at)| at.elapsed() < UPLOAD_SIGN_MAX_AGE)
    }

    fn get_fresh(&self, part_number: i32) -> Option<(AuthSignParts, SignPart)> {
        let (part, at) = self.parts.get(&part_number)?;
        if at.elapsed() >= UPLOAD_SIGN_MAX_AGE {
            return None;
        }
        Some((self.base_only(), part.clone()))
    }
}

struct PartProgress {
    per_part: Vec<std::sync::atomic::AtomicU64>,
    total_size: u64,
    on_progress: std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>,
}

impl PartProgress {
    fn new(
        max_parts: i32,
        total_size: u64,
        on_progress: std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>,
    ) -> Self {
        let per_part = (0..max_parts.max(0))
            .map(|_| std::sync::atomic::AtomicU64::new(0))
            .collect();
        Self {
            per_part,
            total_size,
            on_progress,
        }
    }

    fn set_part_bytes_silent(&self, part_number: i32, bytes: u64) {
        if let Some(slot) = self.per_part.get((part_number - 1) as usize) {
            slot.store(bytes, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn set_part_bytes(&self, part_number: i32, bytes: u64) {
        self.set_part_bytes_silent(part_number, bytes);
        let sum: u64 = self
            .per_part
            .iter()
            .map(|s| s.load(std::sync::atomic::Ordering::Relaxed))
            .sum();
        let capped = sum.min(self.total_size.saturating_sub(1));
        (self.on_progress)(capped, self.total_size);
    }

    fn total_bytes(&self) -> u64 {
        self.per_part
            .iter()
            .map(|s| s.load(std::sync::atomic::Ordering::Relaxed))
            .sum()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadInfo {
    #[serde(rename = "uploadID")]
    upload_id: String,
    #[serde(default)]
    sign: Option<AuthSignParts>,
}

#[derive(Deserialize)]
struct InitResp {
    #[serde(default)]
    url: String,
    upload: Option<UploadInfo>,
}

#[derive(Deserialize)]
struct CompleteResp {
    url: String,
}

#[derive(Deserialize)]
struct PartSizeResp {
    #[serde(default)]
    size: i64,
}

fn validate_upload_file_name(file_name: &str) -> Result<()> {
    if file_name.is_empty() {
        anyhow::bail!("upload file_name must not be empty");
    }
    if file_name.starts_with('/') || file_name.split('/').any(|seg| seg == "..") {
        anyhow::bail!("invalid upload file_name: {file_name}");
    }
    Ok(())
}

/// 按分片流式计算每个分片的 MD5 以及总 hash（峰值内存仅 64KB，支持 GB 级视频/文件）
fn compute_file_multipart_hashes(
    path: &std::path::Path,
    part_size: u64,
) -> Result<(Vec<String>, String)> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)?;
    let mut part_md5s = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];

    loop {
        let mut ctx = md5::Context::new();
        let mut read_in_part: u64 = 0;
        while read_in_part < part_size {
            let max_read = ((part_size - read_in_part) as usize).min(buf.len());
            let n = file.read(&mut buf[..max_read])?;
            if n == 0 {
                break;
            }
            ctx.consume(&buf[..n]);
            read_in_part += n as u64;
        }
        if read_in_part == 0 {
            break;
        }
        part_md5s.push(format!("{:x}", ctx.compute()));
    }

    let combined = part_md5s.join(",");
    let total_hash = format!("{:x}", md5::compute(combined.as_bytes()));
    Ok((part_md5s, total_hash))
}

/// 按分片计算每个分片的 MD5 以及 OpenIM 协议要求的总 hash（md5(part_md5s.join(","))）
fn compute_multipart_hashes(bytes: &[u8], part_size: usize) -> (Vec<String>, String) {
    let part_md5s: Vec<String> = bytes
        .chunks(part_size)
        .map(|chunk| format!("{:x}", md5::compute(chunk)))
        .collect();
    let combined = part_md5s.join(",");
    let total_hash = format!("{:x}", md5::compute(combined.as_bytes()));
    (part_md5s, total_hash)
}

fn resolve_part_url(base_url: &str, part_url: &str) -> String {
    if part_url.is_empty() {
        base_url.to_string()
    } else if part_url.starts_with("http") {
        part_url.to_string()
    } else {
        format!("{base_url}{part_url}")
    }
}

impl OpenimHttpClient {
    #[allow(clippy::too_many_arguments)]
    async fn put_object_part_with_progress(
        &self,
        base_sign: &AuthSignParts,
        part: &SignPart,
        chunk: &[u8],
        part_number: i32,
        sent_before: u64,
        total_size: u64,
        on_progress: &std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>,
    ) -> Result<()> {
        let raw_url = resolve_part_url(&base_sign.url, &part.url);
        let mut req = self.client.put(&raw_url);

        let sign_query = base_sign.query.as_deref().unwrap_or_default();
        let part_query = part.query.as_deref().unwrap_or_default();
        for kv in sign_query.iter().chain(part_query.iter()) {
            for v in kv.values.as_deref().unwrap_or_default() {
                req = req.query(&[(kv.key.as_str(), v.as_str())]);
            }
        }
        let sign_header = base_sign.header.as_deref().unwrap_or_default();
        let part_header = part.header.as_deref().unwrap_or_default();
        for kv in sign_header.iter().chain(part_header.iter()) {
            for v in kv.values.as_deref().unwrap_or_default() {
                req = req.header(kv.key.as_str(), v.as_str());
            }
        }

        const STREAM_SLICE: usize = 64 * 1024;
        let data = std::sync::Arc::new(chunk.to_vec());
        let data_len = data.len();
        let cb = std::sync::Arc::clone(on_progress);
        let body_stream = futures_util::stream::unfold(0usize, move |offset| {
            let data = std::sync::Arc::clone(&data);
            let cb = std::sync::Arc::clone(&cb);
            async move {
                if offset >= data_len {
                    return None;
                }
                let end = (offset + STREAM_SLICE).min(data_len);
                let slice = data[offset..end].to_vec();
                let uploaded = (sent_before + end as u64).min(total_size.saturating_sub(1));
                cb(uploaded, total_size);
                Some((Ok::<Vec<u8>, std::io::Error>(slice), end))
            }
        });

        let put_resp = req
            .timeout(HTTP_UPLOAD_TIMEOUT)
            .header(reqwest::header::CONTENT_LENGTH, data_len)
            .body(reqwest::Body::wrap_stream(body_stream))
            .send()
            .await?;
        if !put_resp.status().is_success() {
            let status = put_resp.status();
            let err_body = put_resp.text().await.unwrap_or_default();
            anyhow::bail!(
                "object PUT failed (part={part_number}): status={status}, body={err_body}"
            );
        }
        Ok(())
    }

    /// 上传文件/图片到 OpenIM 对象存储（支持空文件校验、秒传与多分片自动签名上传）
    pub async fn upload_file(
        &self,
        user_id: &str,
        file_name: &str,
        content_type: &str,
        bytes: &[u8],
    ) -> Result<String> {
        let noop: std::sync::Arc<dyn Fn(u64, u64) + Send + Sync> =
            std::sync::Arc::new(|_, _| {});
        self.upload_file_with_progress(user_id, file_name, content_type, bytes, noop)
            .await
    }

    /// 带真实字节级进度回调的流式上传（每 64KB 分片上报 `(uploaded_bytes, total_bytes)`）
    pub async fn upload_file_with_progress(
        &self,
        user_id: &str,
        file_name: &str,
        content_type: &str,
        bytes: &[u8],
        on_progress: std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>,
    ) -> Result<String> {
        if bytes.is_empty() {
            anyhow::bail!("cannot upload empty file");
        }
        validate_upload_file_name(file_name)?;

        let total_size = bytes.len() as i64;
        let part_size_resp: PartSizeResp = self
            .post("/object/part_size", &serde_json::json!({ "size": total_size }))
            .await?;
        let part_size = if part_size_resp.size > 0 && part_size_resp.size < total_size {
            part_size_resp.size as usize
        } else {
            bytes.len()
        };

        let (part_md5s, total_hash) = compute_multipart_hashes(bytes, part_size);
        let max_parts = i32::try_from(part_md5s.len())
            .map_err(|_| anyhow::anyhow!("too many upload parts: {}", part_md5s.len()))?;
        let obj_name = format!("{user_id}/{file_name}");

        let init_body = serde_json::json!({
            "hash": total_hash,
            "size": total_size,
            "partSize": part_size as i64,
            "maxParts": max_parts,
            "cause": "",
            "name": obj_name,
            "contentType": content_type,
        });
        let init: InitResp = self
            .post("/object/initiate_multipart_upload", &init_body)
            .await?;

        // 如果服务端返回了 url 且没有 upload 凭证，说明命中秒传，直接返回
        if !init.url.is_empty() && init.upload.is_none() {
            on_progress(bytes.len() as u64, bytes.len() as u64);
            return Ok(init.url);
        }

        let upload = init
            .upload
            .ok_or_else(|| anyhow::anyhow!("missing upload info from initiate_multipart_upload"))?;
        let mut base_sign = upload.sign.unwrap_or_default();

        let initial_parts = base_sign.parts.take().unwrap_or_default();
        let mut sign_by_part: HashMap<i32, SignPart> = HashMap::new();
        for (idx, p) in initial_parts.into_iter().enumerate() {
            let num = if p.part_number > 0 {
                p.part_number
            } else {
                (idx + 1) as i32
            };
            sign_by_part.insert(num, p);
        }

        let missing_parts: Vec<i32> = (1..=max_parts)
            .filter(|n| !sign_by_part.contains_key(n))
            .collect();
        if !missing_parts.is_empty() {
            let sign_body = serde_json::json!({
                "uploadID": upload.upload_id,
                "partNumbers": missing_parts,
            });
            let extra: AuthSignParts = self.post("/object/auth_sign", &sign_body).await?;
            if base_sign.url.is_empty() {
                base_sign.url = extra.url;
            }
            if base_sign.query.is_none() {
                base_sign.query = extra.query;
            }
            if base_sign.header.is_none() {
                base_sign.header = extra.header;
            }
            for p in extra.parts.unwrap_or_default() {
                if p.part_number > 0 {
                    sign_by_part.insert(p.part_number, p);
                }
            }
        }

        let total_u64 = bytes.len() as u64;
        let mut sent_before: u64 = 0;
        for (idx, chunk) in bytes.chunks(part_size).enumerate() {
            let part_number = (idx + 1) as i32;
            let part = sign_by_part
                .get(&part_number)
                .ok_or_else(|| anyhow::anyhow!("missing sign part for part {part_number}"))?;
            self.put_object_part_with_progress(
                &base_sign,
                part,
                chunk,
                part_number,
                sent_before,
                total_u64,
                &on_progress,
            )
            .await?;
            sent_before += chunk.len() as u64;
        }

        let complete_body = serde_json::json!({
            "uploadID": upload.upload_id,
            "parts": part_md5s,
            "name": obj_name,
            "contentType": content_type,
            "cause": "",
        });
        let done: CompleteResp = self
            .post("/object/complete_multipart_upload", &complete_body)
            .await?;
        on_progress(total_u64, total_u64);
        Ok(done.url)
    }

    async fn get_or_fetch_part_sign(
        &self,
        upload_id: &str,
        pending_numbers: &[i32],
        part_number: i32,
        force_refresh: bool,
        cache: &tokio::sync::Mutex<SignCache>,
    ) -> Result<(AuthSignParts, SignPart)> {
        let mut guard = cache.lock().await;
        if !force_refresh {
            if let Some(hit) = guard.get_fresh(part_number) {
                return Ok(hit);
            }
        }

        let batch: Vec<i32> = if force_refresh {
            vec![part_number]
        } else {
            let mut list = vec![part_number];
            for &n in pending_numbers {
                if list.len() >= UPLOAD_SIGN_BATCH_SIZE {
                    break;
                }
                if n != part_number && !guard.is_fresh(n) {
                    list.push(n);
                }
            }
            list.sort_unstable();
            list
        };

        let sign_body = serde_json::json!({
            "uploadID": upload_id,
            "partNumbers": batch,
        });
        let extra: AuthSignParts = self.post("/object/auth_sign", &sign_body).await?;
        if guard.base_sign.url.is_empty() && !extra.url.is_empty() {
            guard.base_sign.url = extra.url;
        }
        if guard.base_sign.query.is_none() && extra.query.is_some() {
            guard.base_sign.query = extra.query;
        }
        if guard.base_sign.header.is_none() && extra.header.is_some() {
            guard.base_sign.header = extra.header;
        }
        let now = std::time::Instant::now();
        for p in extra.parts.unwrap_or_default() {
            if p.part_number > 0 {
                guard.parts.insert(p.part_number, (p, now));
            }
        }
        guard
            .get_fresh(part_number)
            .ok_or_else(|| anyhow::anyhow!("missing sign part for part {part_number}"))
    }

    #[allow(clippy::too_many_arguments)]
    async fn put_object_part_from_file(
        &self,
        base_sign: &AuthSignParts,
        part: &SignPart,
        path: &std::path::Path,
        part_offset: u64,
        part_len: u64,
        part_number: i32,
        progress: &std::sync::Arc<PartProgress>,
    ) -> Result<()> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};

        let raw_url = resolve_part_url(&base_sign.url, &part.url);
        let mut req = self.client.put(&raw_url);

        let sign_query = base_sign.query.as_deref().unwrap_or_default();
        let part_query = part.query.as_deref().unwrap_or_default();
        for kv in sign_query.iter().chain(part_query.iter()) {
            for v in kv.values.as_deref().unwrap_or_default() {
                req = req.query(&[(kv.key.as_str(), v.as_str())]);
            }
        }
        let sign_header = base_sign.header.as_deref().unwrap_or_default();
        let part_header = part.header.as_deref().unwrap_or_default();
        for kv in sign_header.iter().chain(part_header.iter()) {
            for v in kv.values.as_deref().unwrap_or_default() {
                req = req.header(kv.key.as_str(), v.as_str());
            }
        }

        let mut file = tokio::fs::File::open(path).await?;
        file.seek(std::io::SeekFrom::Start(part_offset)).await?;

        const STREAM_SLICE: usize = 64 * 1024;
        let prog = std::sync::Arc::clone(progress);
        let body_stream = futures_util::stream::unfold(
            (file, 0u64),
            move |(mut f, sent_in_part)| {
                let prog = std::sync::Arc::clone(&prog);
                async move {
                    if sent_in_part >= part_len {
                        return None;
                    }
                    let want = ((part_len - sent_in_part) as usize).min(STREAM_SLICE);
                    let mut buf = vec![0u8; want];
                    match f.read(&mut buf).await {
                        Ok(0) => Some((
                            Err(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                format!(
                                    "file truncated mid-upload (part={part_number}, expected={part_len}, read={sent_in_part})"
                                ),
                            )),
                            (f, part_len),
                        )),
                        Ok(n) => {
                            buf.truncate(n);
                            let next = sent_in_part + n as u64;
                            prog.set_part_bytes(part_number, next);
                            Some((Ok::<Vec<u8>, std::io::Error>(buf), (f, next)))
                        }
                        Err(e) => Some((Err(e), (f, part_len))),
                    }
                }
            },
        );

        let put_resp = req
            .timeout(HTTP_UPLOAD_TIMEOUT)
            .header(reqwest::header::CONTENT_LENGTH, part_len)
            .body(reqwest::Body::wrap_stream(body_stream))
            .send()
            .await?;
        if !put_resp.status().is_success() {
            let status = put_resp.status();
            let err_body = put_resp.text().await.unwrap_or_default();
            anyhow::bail!(
                "object PUT failed (part={part_number}): status={status}, body={err_body}"
            );
        }
        Ok(())
    }

    /// 按磁盘文件流式分片上传并回调真实字节级进度（峰值内存仅 64KB，支持大视频/大文件）。
    /// 对小文件（`< 10MB`）服务端 `/object/part_size` 会返回单分片，避免多请求往返。
    pub async fn upload_file_from_path_with_progress(
        &self,
        user_id: &str,
        file_path: &std::path::Path,
        file_name: &str,
        content_type: &str,
        on_progress: std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>,
    ) -> Result<String> {
        self.upload_file_from_path_resumable(
            user_id,
            file_path,
            file_name,
            content_type,
            None,
            on_progress,
        )
        .await
    }

    /// 带本地 SQLite 断点续传的流式分片上传（自动复用未完成 `uploadID` 并跳过已完成分片；
    /// 若服务端旧 `uploadID` 已过期，自动清理断点并重新发起上传）。
    pub async fn upload_file_from_path_resumable(
        &self,
        user_id: &str,
        file_path: &std::path::Path,
        file_name: &str,
        content_type: &str,
        resume_db: Option<&crate::db::LocalDb>,
        on_progress: std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>,
    ) -> Result<String> {
        self.upload_file_from_path_resumable_cancellable(
            user_id,
            file_path,
            file_name,
            content_type,
            resume_db,
            None,
            on_progress,
        )
        .await
    }

    /// 带断点续传、同文件并发互斥、分批重签、指数退避重试与主动取消 (`cancel_id`) 的流式分片上传
    #[allow(clippy::too_many_arguments)]
    pub async fn upload_file_from_path_resumable_cancellable(
        &self,
        user_id: &str,
        file_path: &std::path::Path,
        file_name: &str,
        content_type: &str,
        resume_db: Option<&crate::db::LocalDb>,
        cancel_id: Option<&str>,
        on_progress: std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>,
    ) -> Result<String> {
        let (_cancel_guard, mut cancel_rx) = match cancel_id.filter(|s| !s.is_empty()) {
            Some(id) => {
                let (g, rx) = CancelGuard::register(id);
                (Some(g), Some(rx))
            }
            None => (None, None),
        };

        let meta = std::fs::metadata(file_path)?;
        let total_u64 = meta.len();
        if total_u64 == 0 {
            anyhow::bail!("cannot upload empty file");
        }
        validate_upload_file_name(file_name)?;
        if is_cancelled(&cancel_rx) {
            anyhow::bail!("upload cancelled");
        }

        let total_size = total_u64 as i64;
        let part_size_resp: PartSizeResp = with_cancel(
            self.post("/object/part_size", &serde_json::json!({ "size": total_size })),
            &mut cancel_rx,
        )
        .await?;
        let part_size: u64 = if part_size_resp.size > 0 && part_size_resp.size < total_size {
            part_size_resp.size as u64
        } else {
            total_u64
        };

        // 将大文件 MD5 计算移出 Tokio worker 线程，避免阻塞心跳/事件推送
        let hash_path = file_path.to_path_buf();
        let (part_md5s, total_hash) =
            tokio::task::spawn_blocking(move || compute_file_multipart_hashes(&hash_path, part_size))
                .await
                .map_err(|e| anyhow::anyhow!("hash task panicked: {e}"))??;
        let max_parts = i32::try_from(part_md5s.len())
            .map_err(|_| anyhow::anyhow!("too many upload parts: {}", part_md5s.len()))?;
        let obj_name = format!("{user_id}/{file_name}");

        // 同一文件 hash 串行化（等待期间同样响应主动取消），防止并发上传互相覆盖断点
        let _hash_guard =
            with_cancel(async { Ok(acquire_hash_lock(&total_hash).await) }, &mut cancel_rx).await?;

        // 仅在多分片且 part_size/obj_name 一致时尝试恢复断点
        let saved_checkpoint = if max_parts > 1 {
            resume_db
                .and_then(|db| db.get_upload_checkpoint(&total_hash).ok().flatten())
                .filter(|(_, saved_ps, saved_obj, done)| {
                    *saved_ps == part_size
                        && (saved_obj.is_empty() || saved_obj == &obj_name)
                        && !done.is_empty()
                })
        } else {
            None
        };

        if let Some((saved_upload_id, _, _, saved_done)) = saved_checkpoint {
            match self
                .finish_multipart_upload(
                    file_path,
                    &obj_name,
                    content_type,
                    &saved_upload_id,
                    part_size,
                    max_parts,
                    total_u64,
                    &part_md5s,
                    &total_hash,
                    &saved_done,
                    AuthSignParts::default(),
                    resume_db,
                    cancel_rx.clone(),
                    &on_progress,
                )
                .await
            {
                Ok(url) => return Ok(url),
                Err(e) if is_cancelled(&cancel_rx) => return Err(e),
                Err(e) => {
                    log::warn!(
                        "resumed upload failed (uploadID={saved_upload_id}), restarting fresh: {e}"
                    );
                    if let Some(db) = resume_db {
                        let _ = db.delete_upload_checkpoint(&total_hash);
                    }
                }
            }
        }

        if is_cancelled(&cancel_rx) {
            anyhow::bail!("upload cancelled");
        }

        let init_body = serde_json::json!({
            "hash": total_hash,
            "size": total_size,
            "partSize": part_size as i64,
            "maxParts": max_parts,
            "cause": "",
            "name": obj_name,
            "contentType": content_type,
        });
        let init: InitResp = with_cancel(
            self.post("/object/initiate_multipart_upload", &init_body),
            &mut cancel_rx,
        )
        .await?;

        if !init.url.is_empty() && init.upload.is_none() {
            if let Some(db) = resume_db {
                let _ = db.delete_upload_checkpoint(&total_hash);
            }
            on_progress(total_u64, total_u64);
            return Ok(init.url);
        }

        let upload = init
            .upload
            .ok_or_else(|| anyhow::anyhow!("missing upload info from initiate_multipart_upload"))?;
        let base_sign = upload.sign.unwrap_or_default();

        self.finish_multipart_upload(
            file_path,
            &obj_name,
            content_type,
            &upload.upload_id,
            part_size,
            max_parts,
            total_u64,
            &part_md5s,
            &total_hash,
            &[],
            base_sign,
            resume_db,
            cancel_rx,
            &on_progress,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_multipart_upload(
        &self,
        file_path: &std::path::Path,
        obj_name: &str,
        content_type: &str,
        upload_id: &str,
        part_size: u64,
        max_parts: i32,
        total_u64: u64,
        part_md5s: &[String],
        total_hash: &str,
        already_done: &[i32],
        mut base_sign: AuthSignParts,
        resume_db: Option<&crate::db::LocalDb>,
        cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
        on_progress: &std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>,
    ) -> Result<String> {
        use futures_util::StreamExt;

        let done_set: std::collections::HashSet<i32> = already_done
            .iter()
            .copied()
            .filter(|&n| n >= 1 && n <= max_parts)
            .collect();
        let mut initial_done: Vec<i32> = done_set.iter().copied().collect();
        initial_done.sort_unstable();

        let progress = std::sync::Arc::new(PartProgress::new(
            max_parts,
            total_u64,
            std::sync::Arc::clone(on_progress),
        ));
        let mut pending_parts: Vec<(i32, u64, u64)> = Vec::new();
        let mut offset: u64 = 0;
        for idx in 0..max_parts {
            let part_number = idx + 1;
            let part_len = (total_u64 - offset).min(part_size);
            if done_set.contains(&part_number) {
                progress.set_part_bytes_silent(part_number, part_len);
            } else {
                pending_parts.push((part_number, offset, part_len));
            }
            offset += part_len;
        }
        let resumed_bytes = progress.total_bytes();
        if resumed_bytes > 0 {
            on_progress(resumed_bytes.min(total_u64.saturating_sub(1)), total_u64);
        }

        let init_now = std::time::Instant::now();
        let initial_sign_parts = base_sign.parts.take().unwrap_or_default();
        let mut sign_map: HashMap<i32, (SignPart, std::time::Instant)> = HashMap::new();
        for (idx, p) in initial_sign_parts.into_iter().enumerate() {
            let num = if p.part_number > 0 {
                p.part_number
            } else {
                (idx + 1) as i32
            };
            sign_map.insert(num, (p, init_now));
        }
        let sign_cache = tokio::sync::Mutex::new(SignCache {
            base_sign,
            parts: sign_map,
        });
        let pending_numbers: Vec<i32> = pending_parts.iter().map(|(n, _, _)| *n).collect();
        let done_parts_mutex = std::sync::Mutex::new(initial_done);

        // 最多 4 路并发流式上传（每路 64KB 缓冲，总峰值内存 ~256KB）；
        // 分批拉取签名（每批 20 片），签名超过 1 分钟自动刷新；
        // 失败时按 500ms / 1500ms 指数退避并强刷签名重试（最多 3 次）；
        // 支持 cancel_id 随时中断当前分片上传与退避等待。
        let mut uploads = futures_util::stream::iter(pending_parts.into_iter())
            .map(|(part_number, part_offset, part_len)| {
                let prog = std::sync::Arc::clone(&progress);
                let pending_numbers = &pending_numbers;
                let sign_cache = &sign_cache;
                let done_parts_mutex = &done_parts_mutex;
                let mut part_cancel = cancel_rx.clone();
                async move {
                    let mut last_err = None;
                    for attempt in 0..UPLOAD_PART_MAX_ATTEMPTS {
                        if is_cancelled(&part_cancel) {
                            anyhow::bail!("upload cancelled");
                        }
                        if attempt > 0 {
                            let delay_ms = UPLOAD_BACKOFF_MS
                                .get(attempt - 1)
                                .copied()
                                .unwrap_or(1500);
                            if sleep_or_cancel(
                                std::time::Duration::from_millis(delay_ms),
                                &mut part_cancel,
                            )
                            .await
                            {
                                anyhow::bail!("upload cancelled");
                            }
                            prog.set_part_bytes(part_number, 0);
                        }
                        let force_refresh = attempt > 0;
                        let (base, part) = match with_cancel(
                            self.get_or_fetch_part_sign(
                                upload_id,
                                pending_numbers,
                                part_number,
                                force_refresh,
                                sign_cache,
                            ),
                            &mut part_cancel,
                        )
                        .await
                        {
                            Ok(v) => v,
                            Err(e) if is_cancelled(&part_cancel) => return Err(e),
                            Err(e) if is_upload_not_found(&e) => return Err(e),
                            Err(e) => {
                                last_err = Some(e);
                                continue;
                            }
                        };
                        let put_res = with_cancel(
                            self.put_object_part_from_file(
                                &base,
                                &part,
                                file_path,
                                part_offset,
                                part_len,
                                part_number,
                                &prog,
                            ),
                            &mut part_cancel,
                        )
                        .await;
                        match put_res {
                            Ok(()) => {
                                prog.set_part_bytes(part_number, part_len);
                                if max_parts > 1 {
                                    if let Ok(mut done) = done_parts_mutex.lock() {
                                        done.push(part_number);
                                        done.sort_unstable();
                                        if let Some(db) = resume_db {
                                            let _ = db.save_upload_checkpoint(
                                                total_hash,
                                                upload_id,
                                                part_size,
                                                obj_name,
                                                &done,
                                            );
                                        }
                                    }
                                }
                                return Ok(());
                            }
                            Err(e) if is_cancelled(&part_cancel) => return Err(e),
                            Err(e) if is_upload_not_found(&e) => return Err(e),
                            Err(e) => {
                                log::warn!(
                                    "upload part {part_number} attempt {attempt} failed: {e}"
                                );
                                last_err = Some(e);
                            }
                        }
                    }
                    Err(last_err.unwrap_or_else(|| {
                        anyhow::anyhow!("upload part {part_number} failed")
                    }))
                }
            })
            .buffer_unordered(UPLOAD_PART_CONCURRENCY);

        while let Some(res) = uploads.next().await {
            res?;
        }
        if is_cancelled(&cancel_rx) {
            anyhow::bail!("upload cancelled");
        }

        let complete_body = serde_json::json!({
            "uploadID": upload_id,
            "parts": part_md5s,
            "name": obj_name,
            "contentType": content_type,
            "cause": "",
        });
        let done: CompleteResp = with_cancel(
            self.post("/object/complete_multipart_upload", &complete_body),
            &mut cancel_rx.clone(),
        )
        .await?;
        if let Some(db) = resume_db {
            let _ = db.delete_upload_checkpoint(total_hash);
        }
        on_progress(total_u64, total_u64);
        Ok(done.url)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_file_name_rejects_empty_and_traversal() {
        assert!(validate_upload_file_name("avatar.png").is_ok());
        assert!(validate_upload_file_name("images/a.jpg").is_ok());
        assert!(validate_upload_file_name("").is_err());
        assert!(validate_upload_file_name("/etc/passwd").is_err());
        assert!(validate_upload_file_name("../secret.txt").is_err());
        assert!(validate_upload_file_name("a/../b.png").is_err());
    }

    #[test]
    fn compute_multipart_hashes_handles_single_and_multi_part() {
        let data = b"abcdef";
        let (single_parts, single_hash) = compute_multipart_hashes(data, 6);
        assert_eq!(single_parts.len(), 1);
        assert_eq!(
            single_hash,
            format!("{:x}", md5::compute(single_parts[0].as_bytes()))
        );

        let (multi_parts, multi_hash) = compute_multipart_hashes(data, 4);
        assert_eq!(multi_parts.len(), 2);
        let expected = format!(
            "{:x}",
            md5::compute(format!("{},{}", multi_parts[0], multi_parts[1]).as_bytes())
        );
        assert_eq!(multi_hash, expected);
    }

    #[test]
    fn compute_file_multipart_hashes_matches_memory_version() {
        let mut path = std::env::temp_dir();
        path.push(format!("openim_hash_test_{}.bin", std::process::id()));
        let data: Vec<u8> = (0..(150 * 1024)).map(|i| (i % 251) as u8).collect();
        std::fs::write(&path, &data).unwrap();

        let (mem_parts, mem_hash) = compute_multipart_hashes(&data, 64 * 1024);
        let (file_parts, file_hash) = compute_file_multipart_hashes(&path, 64 * 1024).unwrap();
        let _ = std::fs::remove_file(&path);

        assert_eq!(file_parts, mem_parts);
        assert_eq!(file_hash, mem_hash);
    }

    #[test]
    fn resolve_part_url_handles_empty_relative_and_absolute() {
        assert_eq!(resolve_part_url("https://s3/a", ""), "https://s3/a");
        assert_eq!(
            resolve_part_url("https://s3", "/bucket/obj"),
            "https://s3/bucket/obj"
        );
        assert_eq!(
            resolve_part_url("https://s3", "https://cdn/obj"),
            "https://cdn/obj"
        );
    }

    #[test]
    fn init_resp_accepts_null_sign() {
        let json = r#"{"upload":{"uploadID":"up-1","sign":null}}"#;
        let parsed: InitResp = serde_json::from_str(json).unwrap();
        let upload = parsed.upload.unwrap();
        assert_eq!(upload.upload_id, "up-1");
        assert!(upload.sign.is_none());
    }

    #[test]
    fn cancel_upload_lifecycle() {
        let id = "test_cancel_upload_id_1";
        assert!(!cancel_upload(id));
        {
            let (_guard, rx) = CancelGuard::register(id);
            assert!(!*rx.borrow());
            assert!(cancel_upload(id));
            assert!(*rx.borrow());
        }
        assert!(!cancel_upload(id));
    }
}
