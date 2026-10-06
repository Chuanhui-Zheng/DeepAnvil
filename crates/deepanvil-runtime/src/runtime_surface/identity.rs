use deepanvil_core::thread_identity::{ConversationItemId, TurnId};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeSet;
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::{Component, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering, compiler_fence};

#[cfg(test)]
thread_local! {
    static DISPLAY_TEXT_APPENDED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub const SAFE_DIAGNOSTIC_TEXT_BYTE_LIMIT: usize = 4_096;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct NonEmptyText(String);

impl NonEmptyText {
    pub fn try_new(value: impl Into<String>) -> Result<Self, SurfaceValueError> {
        let value = value.into();
        if value.trim().is_empty() {
            return Err(SurfaceValueError::Empty);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for NonEmptyText {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::try_new(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DisplayText(String);

impl DisplayText {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn push_str(&mut self, value: &str) {
        #[cfg(test)]
        DISPLAY_TEXT_APPENDED_BYTES
            .with(|bytes| bytes.set(bytes.get().saturating_add(value.len())));
        self.0.push_str(value);
    }

    #[cfg(test)]
    pub(crate) fn reset_appended_byte_count() {
        DISPLAY_TEXT_APPENDED_BYTES.with(|bytes| bytes.set(0));
    }

    #[cfg(test)]
    pub(crate) fn appended_byte_count() -> usize {
        DISPLAY_TEXT_APPENDED_BYTES.with(std::cell::Cell::get)
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct SafeDiagnosticText(String);

impl SafeDiagnosticText {
    pub fn try_new(value: impl Into<String>) -> Result<Self, SurfaceValueError> {
        let value = value.into();
        if value.len() > SAFE_DIAGNOSTIC_TEXT_BYTE_LIMIT {
            return Err(SurfaceValueError::TooLong {
                maximum: SAFE_DIAGNOSTIC_TEXT_BYTE_LIMIT,
                observed: value.len(),
            });
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for SafeDiagnosticText {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::try_new(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

/// An absolute, lexically normalized path with a lossless UTF-8 wire representation.
///
/// The frozen transparent string wire shape requires every constructed value to
/// serialize without platform-specific byte or wide-string encoding failures.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct CanonicalPath(PathBuf);

impl CanonicalPath {
    pub fn try_new(value: PathBuf) -> Result<Self, SurfaceValueError> {
        if value.to_str().is_none() {
            return Err(SurfaceValueError::InvalidFormat);
        }
        if !value.is_absolute()
            || value
                .components()
                .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
            || value.components().collect::<PathBuf>().as_os_str() != value.as_os_str()
        {
            return Err(SurfaceValueError::NonCanonical);
        }
        Ok(Self(value))
    }

    pub fn as_path(&self) -> &std::path::Path {
        &self.0
    }
}

#[cfg(test)]
pub(crate) fn test_canonical_path(name: &str) -> CanonicalPath {
    CanonicalPath::try_new(std::env::temp_dir().join(name))
        .expect("host temp directory yields a canonical test path")
}

impl<'de> Deserialize<'de> for CanonicalPath {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::try_new(PathBuf::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

macro_rules! canonical_string {
    ($name:ident, $validator:ident) => {
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn try_new(value: impl Into<String>) -> Result<Self, SurfaceValueError> {
                let value = value.into();
                $validator(&value)?;
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                Self::try_new(String::deserialize(deserializer)?).map_err(serde::de::Error::custom)
            }
        }
    };
}

fn validate_uri(value: &str) -> Result<(), SurfaceValueError> {
    if value
        .chars()
        .any(|character| character.is_whitespace() || character.is_control())
    {
        return Err(SurfaceValueError::InvalidFormat);
    }
    let (scheme, remainder) = value
        .split_once(':')
        .ok_or(SurfaceValueError::InvalidFormat)?;
    if scheme.is_empty()
        || !scheme.bytes().enumerate().all(|(index, byte)| {
            byte.is_ascii_lowercase()
                || (index > 0 && (byte.is_ascii_digit() || matches!(byte, b'+' | b'-' | b'.')))
        })
        || remainder.is_empty()
    {
        return Err(SurfaceValueError::NonCanonical);
    }
    if let Some(authority_and_path) = remainder.strip_prefix("//") {
        let authority = authority_and_path
            .split(['/', '?', '#'])
            .next()
            .unwrap_or_default();
        if authority.is_empty() && scheme != "file" {
            return Err(SurfaceValueError::InvalidFormat);
        }
        validate_uri_authority(scheme, authority)?;
    } else if matches!(scheme, "http" | "https" | "ws" | "wss" | "ftp") {
        return Err(SurfaceValueError::InvalidFormat);
    }
    Ok(())
}

fn validate_uri_authority(scheme: &str, authority: &str) -> Result<(), SurfaceValueError> {
    if authority.is_empty() {
        return Ok(());
    }
    let host_and_port = match authority.split_once('@') {
        Some((userinfo, host_and_port)) => {
            if userinfo.is_empty() || host_and_port.is_empty() || host_and_port.contains('@') {
                return Err(SurfaceValueError::InvalidFormat);
            }
            validate_uri_userinfo(userinfo)?;
            host_and_port
        }
        None => authority,
    };
    if host_and_port.is_empty() {
        return Err(SurfaceValueError::InvalidFormat);
    }

    let (host, port) = if let Some(ipv6) = host_and_port.strip_prefix('[') {
        let close = ipv6.find(']').ok_or(SurfaceValueError::InvalidFormat)?;
        let host = &ipv6[..close];
        let suffix = &ipv6[close + 1..];
        let port = if suffix.is_empty() {
            None
        } else {
            Some(
                suffix
                    .strip_prefix(':')
                    .ok_or(SurfaceValueError::InvalidFormat)?,
            )
        };
        let parsed = Ipv6Addr::from_str(host).map_err(|_| SurfaceValueError::InvalidFormat)?;
        if parsed.to_string() != host {
            return Err(SurfaceValueError::NonCanonical);
        }
        (host, port)
    } else {
        let mut parts = host_and_port.rsplitn(2, ':');
        let last = parts.next().unwrap_or_default();
        let before = parts.next();
        let (host, port) = match before {
            Some(host) => (host, Some(last)),
            None => (last, None),
        };
        if host.is_empty() || host.bytes().any(|byte| byte.is_ascii_uppercase()) {
            return Err(SurfaceValueError::NonCanonical);
        }
        if host
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
        {
            let parsed = Ipv4Addr::from_str(host).map_err(|_| SurfaceValueError::InvalidFormat)?;
            if parsed.to_string() != host {
                return Err(SurfaceValueError::NonCanonical);
            }
        } else {
            validate_domain(host)?;
        }
        (host, port)
    };

    if host.is_empty() && scheme != "file" {
        return Err(SurfaceValueError::InvalidFormat);
    }
    if let Some(port) = port {
        if port.is_empty()
            || !port.bytes().all(|byte| byte.is_ascii_digit())
            || (port.len() > 1 && port.starts_with('0'))
        {
            return Err(SurfaceValueError::NonCanonical);
        }
        let port = port
            .parse::<u16>()
            .map_err(|_| SurfaceValueError::InvalidFormat)?;
        if matches!(
            (scheme, port),
            ("http", 80) | ("https", 443) | ("ws", 80) | ("wss", 443) | ("ftp", 21)
        ) {
            return Err(SurfaceValueError::NonCanonical);
        }
    }
    Ok(())
}

fn validate_uri_userinfo(value: &str) -> Result<(), SurfaceValueError> {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'%' {
            let Some(encoded) = bytes.get(index + 1..index + 3) else {
                return Err(SurfaceValueError::InvalidFormat);
            };
            let decode_hex = |byte| match byte {
                b'0'..=b'9' => Some(byte - b'0'),
                b'A'..=b'F' => Some(byte - b'A' + 10),
                _ => None,
            };
            let decoded = decode_hex(encoded[0])
                .zip(decode_hex(encoded[1]))
                .map(|(high, low)| high * 16 + low)
                .ok_or(SurfaceValueError::NonCanonical)?;
            if decoded.is_ascii_alphanumeric() || matches!(decoded, b'-' | b'.' | b'_' | b'~') {
                return Err(SurfaceValueError::NonCanonical);
            }
            index += 3;
            continue;
        }
        if !byte.is_ascii_alphanumeric()
            && !matches!(
                byte,
                b'-' | b'.'
                    | b'_'
                    | b'~'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b':'
            )
        {
            return Err(SurfaceValueError::InvalidFormat);
        }
        index += 1;
    }
    Ok(())
}

fn validate_mime(value: &str) -> Result<(), SurfaceValueError> {
    if value.contains(';') || value.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err(SurfaceValueError::NonCanonical);
    }
    let mut parts = value.split('/');
    let valid_part = |part: &str| {
        !part.is_empty()
            && part.bytes().all(|byte| {
                byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(
                        byte,
                        b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
                    )
            })
    };
    if !valid_part(parts.next().unwrap_or_default())
        || !valid_part(parts.next().unwrap_or_default())
        || parts.next().is_some()
    {
        return Err(SurfaceValueError::InvalidFormat);
    }
    Ok(())
}

fn validate_domain(value: &str) -> Result<(), SurfaceValueError> {
    if value.is_empty()
        || value.len() > 253
        || value.bytes().any(|byte| byte.is_ascii_uppercase())
        || value.contains(['*', '/', ':'])
        || value.starts_with('.')
        || value.ends_with('.')
    {
        return Err(SurfaceValueError::NonCanonical);
    }
    if !value.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    }) {
        return Err(SurfaceValueError::InvalidFormat);
    }
    Ok(())
}

fn validate_rfc3339_utc(value: &str) -> Result<(), SurfaceValueError> {
    if !value.ends_with('Z') || chrono::DateTime::parse_from_rfc3339(value).is_err() {
        return Err(SurfaceValueError::InvalidFormat);
    }
    Ok(())
}

canonical_string!(CanonicalUri, validate_uri);
canonical_string!(CanonicalMime, validate_mime);
canonical_string!(CanonicalDomainName, validate_domain);
canonical_string!(Rfc3339Timestamp, validate_rfc3339_utc);

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(transparent)]
pub struct FiniteF64(f64);

impl FiniteF64 {
    pub fn try_new(value: f64) -> Result<Self, SurfaceValueError> {
        if !value.is_finite() {
            return Err(SurfaceValueError::NonFinite);
        }
        Ok(Self(value))
    }

    pub fn get(self) -> f64 {
        self.0
    }
}

impl<'de> Deserialize<'de> for FiniteF64 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::try_new(f64::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

macro_rules! scalar_value {
    ($name:ident, $inner:ty) => {
        #[derive(
            Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name($inner);

        impl $name {
            pub const fn new(value: $inner) -> Self {
                Self(value)
            }

            pub const fn get(self) -> $inner {
                self.0
            }
        }
    };
}

scalar_value!(UnixMillis, i64);
scalar_value!(DurationMillis, u64);
scalar_value!(MonotonicTick, u64);
scalar_value!(ByteOffset, u64);
scalar_value!(ByteCount, u64);
scalar_value!(SequenceNumber, u64);
scalar_value!(ThreadOwnerEpoch, u64);
scalar_value!(GoalObjectiveRevision, u32);
scalar_value!(SurfaceGenerationId, u64);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(transparent)]
pub struct Revision(u64);

impl Revision {
    pub fn try_new(value: u64) -> Result<Self, SurfaceValueError> {
        if value == 0 {
            return Err(SurfaceValueError::Zero);
        }
        Ok(Self(value))
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

impl<'de> Deserialize<'de> for Revision {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        Self::try_new(u64::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

macro_rules! revision_value {
    ($($name:ident),+ $(,)?) => {$ (
        #[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(Revision);

        impl $name {
            pub fn try_new(value: u64) -> Result<Self, SurfaceValueError> {
                Revision::try_new(value).map(Self)
            }

            pub const fn get(self) -> u64 {
                self.0.get()
            }
        }
    )+};
}

revision_value!(
    DurableRevision,
    LiveRevision,
    SessionCatalogRevision,
    McpCatalogRevision,
    InputCatalogRevision,
    WorkflowCatalogRevision,
    SessionMetadataRevision,
    SettingsRevision,
    TrustRevision,
    PolicyEpoch,
    MemoryRevision,
    PinnedContextRevision,
    SessionHealthRevision,
    GoalRevision,
    GoalCatalogRevision,
    GoalOwnerEpoch,
    TaskRevision,
    WorkflowRevision,
    SubagentRevision,
    InteractionRevision,
    ToolInvocationRevision,
    ResponseRouteEpoch,
    CapabilityRevision,
    PlanRevision,
    UsageRevision,
    ContextRevision,
    PinnedFileRevision,
    PinnedUserRevision,
    PinnedSystemRevision,
    ProjectRootMemoryRevision,
    BootstrapCredentialRevision,
    HostLifecycleRevision,
);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Sha256Digest([u8; 32]);

impl Sha256Digest {
    pub const fn new(value: [u8; 32]) -> Self {
        Self(value)
    }

    pub fn digest(value: impl AsRef<[u8]>) -> Self {
        use sha2::{Digest, Sha256};
        Self(Sha256::digest(value).into())
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl Serialize for Sha256Digest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Sha256Digest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        <[u8; 32]>::deserialize(deserializer).map(Self)
    }
}

#[derive(Clone)]
pub struct OpaqueToken([u8; 32]);

impl PartialEq for OpaqueToken {
    fn eq(&self, other: &Self) -> bool {
        self.0
            .iter()
            .zip(other.0.iter())
            .fold(0_u8, |difference, (left, right)| {
                difference | (left ^ right)
            })
            == 0
    }
}

impl Eq for OpaqueToken {}

#[allow(dead_code)]
impl OpaqueToken {
    pub(crate) const fn new(value: [u8; 32]) -> Self {
        Self(value)
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Uuid([u8; 16]);

impl Uuid {
    pub fn try_from_bytes(value: [u8; 16]) -> Result<Self, SurfaceValueError> {
        Ok(Self(value))
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct UuidV7([u8; 16]);

impl UuidV7 {
    pub fn try_from_bytes(value: [u8; 16]) -> Result<Self, SurfaceValueError> {
        let parsed = uuid::Uuid::from_bytes(value);
        if parsed.get_version_num() != 7 || parsed.get_variant() != uuid::Variant::RFC4122 {
            return Err(SurfaceValueError::WrongUuidKind);
        }
        Ok(Self(value))
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

macro_rules! uuid_serde {
    ($name:ident) => {
        impl Serialize for $name {
            fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
            where
                S: Serializer,
            {
                uuid::Uuid::from_bytes(self.0)
                    .hyphenated()
                    .to_string()
                    .serialize(serializer)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
            where
                D: Deserializer<'de>,
            {
                let value = String::deserialize(deserializer)?;
                let parsed = uuid::Uuid::parse_str(&value).map_err(serde::de::Error::custom)?;
                if value != parsed.hyphenated().to_string() {
                    return Err(serde::de::Error::custom("UUID is not canonical"));
                }
                Self::try_from_bytes(*parsed.as_bytes()).map_err(serde::de::Error::custom)
            }
        }
    };
}

uuid_serde!(Uuid);
uuid_serde!(UuidV7);

pub type Set<T> = BTreeSet<T>;
pub type Denied = ();
pub type Unit = ();

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct NonEmptyVec<T>(Vec<T>);

