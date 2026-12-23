use anyhow::Result;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use openim_protocol::openim::sdkws::{WsReq, WsResp};
use prost::Message as ProstMessage;
use serde::{Deserialize, Serialize};

/// WebSocket 外层信封协议类型（对应网关 `sdkType` 参数）
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SdkType {
    /// JSON + Base64 外层信封（`sdkType = "js"`）
    Js,
    /// Protobuf 二进制外层信封（`sdkType = "pb"`）
    #[default]
    Pb,
}

impl SdkType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Js => "js",
            Self::Pb => "pb",
        }
    }
}

/// 通用 WebSocket 请求信封（JSON 模式）
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneralWsReq {
    pub req_identifier: i32,
    pub token: String,
    #[serde(rename = "sendID")]
    pub send_id: String,
    #[serde(rename = "operationID")]
    pub operation_id: String,
    pub msg_incr: String,
    pub data: String, // Base64 编码后的 Protobuf 字节
}

fn null_to_empty_string<'de, D>(deserializer: D) -> std::result::Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

/// 通用 WebSocket 响应信封（JSON 模式）
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneralWsResp {
    #[serde(default)]
    pub req_identifier: i32,
    #[serde(default)]
    pub err_code: i32,
    #[serde(default, deserialize_with = "null_to_empty_string")]
    pub err_msg: String,
    #[serde(default, deserialize_with = "null_to_empty_string")]
    pub msg_incr: String,
    #[serde(
        rename = "operationID",
        default,
        deserialize_with = "null_to_empty_string"
    )]
    pub operation_id: String,
    #[serde(default, deserialize_with = "null_to_empty_string")]
    pub data: String,
}

/// 解码后的统一外层响应信封（屏蔽 JSON+Base64 与 Protobuf 差异）
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DecodedWsResp {
    pub req_identifier: i32,
    pub err_code: i32,
    pub err_msg: String,
    pub msg_incr: String,
    pub data: Vec<u8>,
}

pub(super) fn encode_ws_req(
    sdk_type: SdkType,
    req_identifier: i32,
    token: &str,
    send_id: &str,
    operation_id: &str,
    msg_incr: &str,
    pb_bytes: Vec<u8>,
) -> Result<Vec<u8>> {
    match sdk_type {
        SdkType::Js => {
            let req = GeneralWsReq {
                req_identifier,
                token: token.to_string(),
                send_id: send_id.to_string(),
                operation_id: operation_id.to_string(),
                msg_incr: msg_incr.to_string(),
                data: STANDARD.encode(pb_bytes),
            };
            Ok(serde_json::to_vec(&req)?)
        }
        SdkType::Pb => {
            let req = WsReq {
                req_identifier,
                token: token.to_string(),
                send_id: send_id.to_string(),
                operation_id: operation_id.to_string(),
                msg_incr: msg_incr.to_string(),
                data: pb_bytes,
            };
            Ok(req.encode_to_vec())
        }
    }
}

pub(super) fn decode_ws_resp(sdk_type: SdkType, bytes: &[u8]) -> Result<DecodedWsResp> {
    match sdk_type {
        SdkType::Js => {
            let resp: GeneralWsResp = serde_json::from_slice(bytes)?;
            let data = if resp.data.is_empty() {
                Vec::new()
            } else {
                STANDARD.decode(&resp.data)?
            };
            Ok(DecodedWsResp {
                req_identifier: resp.req_identifier,
                err_code: resp.err_code,
                err_msg: resp.err_msg,
                msg_incr: resp.msg_incr,
                data,
            })
        }
        SdkType::Pb => {
            let resp = WsResp::decode(bytes)?;
            Ok(DecodedWsResp {
                req_identifier: resp.req_identifier,
                err_code: resp.err_code,
                err_msg: resp.err_msg,
                msg_incr: resp.msg_incr,
                data: resp.data,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_and_decode_ws_envelope_js_and_pb() {
        let inner = vec![0x08, 0x01, 0x12, 0x04, b't', b'e', b's', b't'];
        let js_req = encode_ws_req(
            SdkType::Js,
            1003,
            "tok",
            "uid",
            "op1",
            "inc1",
            inner.clone(),
        )
        .unwrap();
        let pb_req = encode_ws_req(
            SdkType::Pb,
            1003,
            "tok",
            "uid",
            "op1",
            "inc1",
            inner.clone(),
        )
        .unwrap();
        assert!(pb_req.len() < js_req.len());

        let decoded_pb_req = WsReq::decode(pb_req.as_slice()).unwrap();
        assert_eq!(decoded_pb_req.req_identifier, 1003);
        assert_eq!(decoded_pb_req.token, "tok");
        assert_eq!(decoded_pb_req.send_id, "uid");
        assert_eq!(decoded_pb_req.operation_id, "op1");
        assert_eq!(decoded_pb_req.msg_incr, "inc1");
        assert_eq!(decoded_pb_req.data, inner);

        let pb_resp = WsResp {
            req_identifier: 1003,
            msg_incr: "inc1".into(),
            operation_id: "op1".into(),
            err_code: 0,
            err_msg: String::new(),
            data: inner.clone(),
        };
        let decoded = decode_ws_resp(SdkType::Pb, &pb_resp.encode_to_vec()).unwrap();
        assert_eq!(decoded.req_identifier, 1003);
        assert_eq!(decoded.msg_incr, "inc1");
        assert_eq!(decoded.data, inner);

        let js_resp = GeneralWsResp {
            req_identifier: 1003,
            err_code: 0,
            err_msg: String::new(),
            msg_incr: "inc1".into(),
            operation_id: "op1".into(),
            data: STANDARD.encode(&inner),
        };
        let decoded_js =
            decode_ws_resp(SdkType::Js, &serde_json::to_vec(&js_resp).unwrap()).unwrap();
        assert_eq!(decoded_js, decoded);
    }

    #[test]
    fn general_ws_resp_handles_null_strings() {
        let json = br#"{"reqIdentifier":1003,"errCode":0,"errMsg":null,"msgIncr":"1","operationID":null,"data":null}"#;
        let resp: GeneralWsResp = serde_json::from_slice(json).unwrap();
        assert_eq!(resp.req_identifier, 1003);
        assert_eq!(resp.err_msg, "");
        assert_eq!(resp.operation_id, "");
        assert_eq!(resp.data, "");
    }
}
