/// OpenIM 支持的客户端平台类型（对应 protocol/constant/platform_id_to_name.go）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum Platform {
    Ios = 1,
    Android = 2,
    Windows = 3,
    Osx = 4,
    Web = 5,
    MiniWeb = 6,
    Linux = 7,
    AndroidPad = 8,
    IPad = 9,
    Admin = 10,
    HarmonyOs = 11,
    Bot = 12,
}

impl Platform {
    /// 从 OpenIM 平台编号转换为 `Platform`，未知编号默认回退到 `Platform::Linux`
    pub fn from_id(id: i32) -> Self {
        match id {
            1 => Self::Ios,
            2 => Self::Android,
            3 => Self::Windows,
            4 => Self::Osx,
            5 => Self::Web,
            6 => Self::MiniWeb,
            7 => Self::Linux,
            8 => Self::AndroidPad,
            9 => Self::IPad,
            10 => Self::Admin,
            11 => Self::HarmonyOs,
            12 => Self::Bot,
            _ => Self::Linux,
        }
    }
}

/// 登录状态（与 openim-sdk-core 对齐：1=未登录/已登出, 2=登录中, 3=已登录）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum LoginStatus {
    Logout = 1,
    Logging = 2,
    Logged = 3,
}
