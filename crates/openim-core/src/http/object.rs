use std::collections::HashMap;

use anyhow::Result;
use serde::Deserialize;

use super::{HTTP_UPLOAD_TIMEOUT, OpenimHttpClient};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct KeyValues {
    key: String,
    #[serde(default)]
    values: Option<Vec<String>>,
}

#[derive(Deserialize)]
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

#[derive(Deserialize, Default)]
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
}
