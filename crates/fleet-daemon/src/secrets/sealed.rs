//! Sealed vault records: every entry encrypted at rest, with Canopy's key
//! structure.
//!
//! Canopy's daemon-native vault keeps a key-encryption key (KEK) in one OS key
//! slot, wraps its data key in a vault header, derives record keys from the
//! data key with HKDF-SHA256, and refuses to work when the slot is unavailable
//! (as Canopy does). [`SealedVault`] does the same
//! for fleet's file vault, as the record format `fleet-sealed:v2:`:
//!
//! - The slot ([`KeyStore`]: the macOS Keychain, the Linux Secret Service, or
//!   the Windows Credential Manager) holds a random 256-bit KEK. It is read
//!   once per daemon and kept in memory; the gateway never reaches this code
//!   (it reads the in-memory token cell).
//! - The header ([`HEADER_ID`], a 0600 file beside the entries) holds the
//!   vault id and the data key, AES-256-GCM-wrapped under the KEK with the
//!   vault id as associated data. The first sealed write creates it. A header
//!   that does not parse or open is [`SecretError::SecureStorage`] and is never
//!   replaced, which would orphan every record.
//! - Each record is AES-256-GCM under its own key: HKDF-SHA256 of the data key,
//!   with the vault id as salt and the entry id in the info. A file copied over
//!   another entry, or into another vault, does not open.
//! - Every entry is sealed: MCP OAuth token sets and registrations, stored MCP
//!   static values (`mcp-value/`), and anything added later.
//! - No keychain, a locked one, or a refused access is
//!   [`SecretError::SecureStorage`]: writes are refused (never plaintext),
//!   and so are reads until the key is first loaded. The KEK and the record
//!   keys are then cached for the daemon's life, so a keychain locked after
//!   that does not refuse reads (unlike Canopy's per-read `assertCanRead`).
//! - A plaintext OAuth record (JSON) from before sealing, or a
//!   `fleet-sealed:v1:` record (sealed directly under the slot key, which v2
//!   keeps as its KEK), is rewritten as v2 on its first read (one atomic
//!   rename). If that write fails, the value is still returned and the file
//!   is retried at the next read.
//! - A stored MCP static value an older daemon kept in plaintext under `mcp/`
//!   moves on its first read: sealed into `mcp-value/`, then the legacy file
//!   is deleted. An older daemon reads `mcp/` as the credential itself, so it
//!   finds nothing there (the server is skipped), never a sealed record.
//! - A record in a format this daemon does not know (a newer fleet) is
//!   refused and left untouched.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use data_encoding::{BASE64URL_NOPAD, HEXLOWER};
use fleet_harness::endpoint::Secret;
use parking_lot::Mutex;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use ring::hkdf;
use ring::rand::{SecureRandom as _, SystemRandom};
use sha2::{Digest as _, Sha256};
use zeroize::{Zeroize as _, Zeroizing};

use super::vault::Vault;
use super::{MAX_SECRET_BYTES, SecretError};

/// Marks a sealed record. A different version is a newer daemon's format.
pub(super) const SEALED_PREFIX: &str = "fleet-sealed:v2:";
/// The format before the header: sealed directly under the slot key.
const SEALED_V1_PREFIX: &str = "fleet-sealed:v1:";
const HEADER_PREFIX: &str = "fleet-vault-header:v2:";
/// The vault's own entry, holding the header. It is also the header's file
/// name (not hashed, so nobody deletes it as an orphan). Callers cannot use it.
pub const HEADER_ID: &str = "vault-header";
/// The header `FLEET_VAULT_KEYS=ephemeral` uses: its key never outlives the
/// process, so it never touches the real one.
const EPHEMERAL_HEADER_ID: &str = "vault-header.ephemeral";
/// A header whose key the slot no longer holds, archived (never deleted)
/// under the hash of its text, so its records reopen if the key comes back.
pub(super) const LOST_HEADER_PREFIX: &str = "vault-header.lost-";
/// A new vault's header, written before its key is stored and put in place
/// after, so a recovery cut short is finished by the key that opens it.
const PENDING_HEADER_ID: &str = "vault-header.pending";

/// Whether `id` names one of the vault's header files. They keep readable
/// names (their id is the file name, so only these exact forms qualify).
#[must_use]
pub fn is_header_id(id: &str) -> bool {
    id == HEADER_ID
        || id == EPHEMERAL_HEADER_ID
        || id == PENDING_HEADER_ID
        || id
            .strip_prefix(LOST_HEADER_PREFIX)
            .is_some_and(|hash| !hash.is_empty() && hash.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn lost_header_id(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    format!("{LOST_HEADER_PREFIX}{}", HEXLOWER.encode(&digest[..8]))
}
const KEY_LEN: usize = 32;
/// Plaintext cap for token sets (JWTs plus discovery metadata).
pub const OAUTH_PLAINTEXT_LIMIT: usize = 1024 * 1024;

/// The longest plaintext the entry `id` may hold.
pub(super) fn plaintext_limit(id: &str) -> usize {
    if id.starts_with("mcp-oauth/") {
        OAUTH_PLAINTEXT_LIMIT
    } else {
        MAX_SECRET_BYTES
    }
}

/// The on-disk size of a sealed record with `plaintext` bytes.
#[must_use]
pub const fn sealed_len(plaintext: usize) -> usize {
    SEALED_PREFIX.len() + (NONCE_LEN + plaintext + 16).div_ceil(3) * 4
}

/// Random bytes, wiped when dropped (keys are made from them).
fn random<const N: usize>() -> Result<Zeroizing<[u8; N]>, SecretError> {
    let mut bytes = Zeroizing::new([0; N]);
    SystemRandom::new()
        .fill(&mut *bytes)
        .map_err(|_| SecretError::SecureStorage("no system randomness".into()))?;
    Ok(bytes)
}

/// The 256-bit key-encryption key held in the OS key slot. Never logged, and
/// wiped when dropped.
#[derive(Clone, PartialEq, Eq)]
pub struct SlotKey([u8; KEY_LEN]);

impl Drop for SlotKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl fmt::Debug for SlotKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SlotKey(..)")
    }
}

impl SlotKey {
    fn generate() -> Result<Self, SecretError> {
        random().map(|bytes| Self(*bytes))
    }

    /// The form stored in the keychain: 64 lower-case hex digits.
    #[must_use]
    pub fn encode(&self) -> Zeroizing<String> {
        Zeroizing::new(HEXLOWER.encode(&self.0))
    }

    /// Parses [`encode`](Self::encode)'s form. A malformed keychain item is
    /// unavailable storage, never replaced (that would orphan every record).
    ///
    /// # Errors
    ///
    /// [`SecretError::SecureStorage`] when `text` is not a key.
    pub fn decode(text: &[u8]) -> Result<Self, SecretError> {
        let malformed =
            || SecretError::SecureStorage("the keychain's vault key is malformed".into());
        if HEXLOWER.decode_len(text.len()).ok() != Some(KEY_LEN) {
            return Err(malformed());
        }
        // Decode in place, into a buffer that `Drop` wipes: a decoder that
        // allocates its own output frees partly decoded key bytes unwiped
        // when a later digit is bad.
        let mut key = Self([0; KEY_LEN]);
        HEXLOWER
            .decode_mut(text, &mut key.0)
            .map_err(|_| malformed())?;
        Ok(key)
    }
}

/// The OS key slot holding the [`SlotKey`]. Blocking; called off the async
/// executor.
pub trait KeyStore: Send + Sync + fmt::Debug {
    /// The stored key, `None` when there is none yet.
    ///
    /// # Errors
    ///
    /// [`SecretError::SecureStorage`] when the store is unavailable or locked.
    fn load(&self) -> Result<Option<SlotKey>, SecretError>;
    /// Stores the key, replacing any previous one.
    ///
    /// # Errors
    ///
    /// [`SecretError::SecureStorage`] when the store is unavailable or locked.
    fn store(&self, key: &SlotKey) -> Result<(), SecretError>;
    /// Whether the key lives only in this process, so a header left by an
    /// earlier process never opens under it: that is a lost key, never a
    /// corrupt header.
    fn ephemeral(&self) -> bool {
        false
    }
}

/// Which [`KeyStore`] the daemon seals with.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VaultKeys {
    /// The OS keychain ([`OsKeychain`]).
    #[default]
    Keychain,
    /// A key held only in process memory ([`ephemeral_key_store`]): sealed
    /// records do not survive a restart of the process, and the first write
    /// after one starts a new vault. For tests, which must never touch the
    /// real keychain.
    Ephemeral,
}

impl VaultKeys {
    /// The key store for the vault at `dir`.
    #[must_use]
    pub fn store_for(self, dir: &Path) -> Arc<dyn KeyStore> {
        match self {
            Self::Keychain => Arc::new(OsKeychain::for_vault(dir)),
            Self::Ephemeral => ephemeral_key_store(),
        }
    }
}

/// The process-wide memory key store behind [`VaultKeys::Ephemeral`]: one
/// key per process, so a kernel reopened by the same test can read what the
/// previous one sealed.
#[must_use]
pub fn ephemeral_key_store() -> Arc<dyn KeyStore> {
    static STORE: std::sync::LazyLock<Arc<MemoryKeyStore>> =
        std::sync::LazyLock::new(|| Arc::new(seeded_memory_store()));
    STORE.clone()
}

/// A memory store that already holds its key. Vaults sharing one store create
/// the key lazily with a load-then-store that is not atomic, so two vaults
/// opened at once could each store a different key and lose each other's
/// records; a key that exists from the start leaves nothing to race on.
fn seeded_memory_store() -> MemoryKeyStore {
    let store = MemoryKeyStore {
        ephemeral: true,
        ..MemoryKeyStore::default()
    };
    // Without randomness the store stays empty and a vault reports that itself.
    if let Ok(key) = SlotKey::generate() {
        *store.key.lock() = Some(key);
    }
    store
}

/// The OS keychain: the macOS login Keychain, the Linux Secret Service
/// default collection, or the Windows Credential Manager; unavailable elsewhere.
#[derive(Debug, Clone)]
pub struct OsKeychain {
    account: String,
}

/// The keychain service (macOS) / `application` attribute (Linux) / target prefix (Windows).
pub const KEYCHAIN_SERVICE: &str = "fleet Safe Storage";

impl OsKeychain {
    /// The item for the vault at `dir`: one key per install (`$FLEET_HOME`).
    #[must_use]
    pub fn for_vault(dir: &Path) -> Self {
        // The same vault reached by another spelling must find the same key.
        let dir = std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
        let digest = Sha256::digest(dir.as_os_str().as_encoded_bytes());
        Self {
            account: format!("vault-key-{}", HEXLOWER.encode(&digest[..8])),
        }
    }

    /// The keychain account (macOS) / `account` attribute (Linux) / target suffix (Windows).
    #[must_use]
    pub fn account(&self) -> &str {
        &self.account
    }
}

#[cfg(target_os = "macos")]
impl KeyStore for OsKeychain {
    fn load(&self) -> Result<Option<SlotKey>, SecretError> {
        const ERR_SEC_ITEM_NOT_FOUND: i32 = -25300;
        match security_framework::passwords::get_generic_password(KEYCHAIN_SERVICE, &self.account) {
            Ok(bytes) => SlotKey::decode(&Zeroizing::new(bytes)).map(Some),
            Err(e) if e.code() == ERR_SEC_ITEM_NOT_FOUND => Ok(None),
            Err(e) => Err(macos_error(e)),
        }
    }

    fn store(&self, key: &SlotKey) -> Result<(), SecretError> {
        security_framework::passwords::set_generic_password(
            KEYCHAIN_SERVICE,
            &self.account,
            key.encode().as_bytes(),
        )
        .map_err(macos_error)
    }
}

#[cfg(target_os = "macos")]
fn macos_error(e: security_framework::base::Error) -> SecretError {
    // The OSStatus names the cause (locked, denied, no GUI); it holds no value.
    SecretError::SecureStorage(format!("the macOS Keychain refused access ({})", e.code()))
}

#[cfg(target_os = "linux")]
impl OsKeychain {
    fn with_collection<T>(
        f: impl FnOnce(&secret_service::blocking::Collection<'_>) -> Result<T, secret_service::Error>,
    ) -> Result<T, SecretError> {
        use secret_service::{EncryptionType, blocking::SecretService};
        let unavailable = |e: secret_service::Error| {
            SecretError::SecureStorage(format!("the Secret Service is unavailable ({e})"))
        };
        let service = SecretService::connect(EncryptionType::Dh).map_err(unavailable)?;
        let collection = service.get_default_collection().map_err(unavailable)?;
        // Canopy treats a locked collection as unavailable rather than prompting.
        if collection.is_locked().map_err(unavailable)? {
            return Err(SecretError::SecureStorage(
                "the Secret Service default collection is locked".into(),
            ));
        }
        f(&collection).map_err(unavailable)
    }

    fn attributes(&self) -> std::collections::HashMap<&str, &str> {
        std::collections::HashMap::from([
            ("application", KEYCHAIN_SERVICE),
            ("account", self.account.as_str()),
        ])
    }
}

#[cfg(target_os = "linux")]
impl KeyStore for OsKeychain {
    fn load(&self) -> Result<Option<SlotKey>, SecretError> {
        let bytes = Self::with_collection(|collection| {
            match collection.search_items(self.attributes())?.first() {
                Some(item) => item.get_secret().map(Some),
                None => Ok(None),
            }
        })?;
        let bytes = bytes.map(Zeroizing::new);
        bytes
            .as_deref()
            .map(|bytes| SlotKey::decode(bytes))
            .transpose()
    }

    fn store(&self, key: &SlotKey) -> Result<(), SecretError> {
        Self::with_collection(|collection| {
            collection
                .create_item(
                    "fleet vault key",
                    self.attributes(),
                    key.encode().as_bytes(),
                    true,
                    "text/plain",
                )
                .map(drop)
        })
    }
}

#[cfg(windows)]
mod windows_cred {
    use std::ptr;

    use windows_sys::Win32::Foundation::{ERROR_NOT_FOUND, GetLastError};
    use windows_sys::Win32::Security::Credentials::{
        CRED_MAX_CREDENTIAL_BLOB_SIZE, CRED_MAX_GENERIC_TARGET_NAME_LENGTH,
        CRED_PERSIST_LOCAL_MACHINE, CRED_TYPE_GENERIC, CREDENTIALW, CredDeleteW, CredFree,
        CredReadW, CredWriteW,
    };
    use zeroize::{Zeroize as _, Zeroizing};

    use super::{KEYCHAIN_SERVICE, KeyStore, OsKeychain, SecretError, SlotKey};

    struct CredGuard(*mut CREDENTIALW);

    impl Drop for CredGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                // SAFETY: `self.0` was allocated by `CredReadW` and is freed at most
                // once via `CredFree`. If `CredentialBlob` is non-null with a bounded
                // length, wipe the blob bytes in place before freeing.
                unsafe {
                    let cred = &*self.0;
                    if let Ok(len) = usize::try_from(cred.CredentialBlobSize)
                        && !cred.CredentialBlob.is_null()
                        && len > 0
                        && len <= max_blob_size()
                    {
                        std::slice::from_raw_parts_mut(cred.CredentialBlob, len).zeroize();
                    }
                    CredFree(self.0.cast());
                }
            }
        }
    }

    pub(super) fn target_name(account: &str) -> String {
        format!("{KEYCHAIN_SERVICE}/{account}")
    }

    pub(super) fn encode_target_wide(target: &str) -> Result<Vec<u16>, SecretError> {
        if target.is_empty() || target.contains('\0') {
            return Err(SecretError::SecureStorage(
                "invalid Windows Credential Manager target name".into(),
            ));
        }
        let max_chars = usize::try_from(CRED_MAX_GENERIC_TARGET_NAME_LENGTH).unwrap_or(32_767);
        let mut wide: Vec<u16> = target.encode_utf16().collect();
        if wide.len() >= max_chars {
            return Err(SecretError::SecureStorage(
                "Windows Credential Manager target name exceeds limit".into(),
            ));
        }
        wide.push(0);
        Ok(wide)
    }

    pub(super) fn max_blob_size() -> usize {
        usize::try_from(CRED_MAX_CREDENTIAL_BLOB_SIZE).unwrap_or(2560)
    }

    pub(super) fn decode_blob(bytes: &[u8]) -> Result<SlotKey, SecretError> {
        if bytes.is_empty() || bytes.len() > max_blob_size() {
            return Err(SecretError::SecureStorage(
                "the keychain's vault key is malformed".into(),
            ));
        }
        SlotKey::decode(bytes)
    }

    pub(super) fn map_read_error(code: u32) -> Result<Option<SlotKey>, SecretError> {
        if code == ERROR_NOT_FOUND {
            Ok(None)
        } else {
            Err(windows_error(code))
        }
    }

    pub(super) fn map_delete_error(code: u32) -> Result<(), SecretError> {
        if code == ERROR_NOT_FOUND {
            Ok(())
        } else {
            Err(windows_error(code))
        }
    }

    pub(super) fn windows_error(code: u32) -> SecretError {
        // The Win32 error code names the failure class only; it holds no secret value.
        SecretError::SecureStorage(format!(
            "Windows Credential Manager refused access (error {code})"
        ))
    }

    impl OsKeychain {
        /// Deletes the stored vault key from Windows Credential Manager.
        ///
        /// Deleting an already-absent target is idempotent (`Ok(())`).
        ///
        /// # Errors
        ///
        /// [`SecretError::SecureStorage`] if Windows Credential Manager refuses the delete.
        pub fn delete(&self) -> Result<(), SecretError> {
            let target = encode_target_wide(&target_name(&self.account))?;
            // SAFETY: `target` is NUL-terminated UTF-16 and stays alive across
            // the synchronous `CredDeleteW` call.
            let ok = unsafe { CredDeleteW(target.as_ptr(), CRED_TYPE_GENERIC, 0) };
            if ok != 0 {
                return Ok(());
            }
            // SAFETY: Reads the thread-local Win32 error set by `CredDeleteW`.
            let err = unsafe { GetLastError() };
            map_delete_error(err)
        }
    }

    impl KeyStore for OsKeychain {
        fn load(&self) -> Result<Option<SlotKey>, SecretError> {
            let target = encode_target_wide(&target_name(&self.account))?;
            let mut raw: *mut CREDENTIALW = ptr::null_mut();
            // SAFETY: `target` is NUL-terminated UTF-16 and `raw` receives a
            // newly allocated `CREDENTIALW*` on success, released via `CredGuard`.
            let ok = unsafe { CredReadW(target.as_ptr(), CRED_TYPE_GENERIC, 0, &raw mut raw) };
            if ok == 0 {
                // SAFETY: Reads the thread-local Win32 error set by `CredReadW`.
                let err = unsafe { GetLastError() };
                return map_read_error(err);
            }
            if raw.is_null() {
                return Err(SecretError::SecureStorage(
                    "Windows Credential Manager returned an empty credential".into(),
                ));
            }
            let guard = CredGuard(raw);
            // SAFETY: `CredReadW` succeeded and returned a valid non-null `CREDENTIALW`
            // owned by `guard` for the rest of this scope.
            let cred = unsafe { &*guard.0 };
            let blob_len = usize::try_from(cred.CredentialBlobSize).unwrap_or(usize::MAX);
            if cred.CredentialBlob.is_null() || blob_len == 0 || blob_len > max_blob_size() {
                return Err(SecretError::SecureStorage(
                    "the keychain's vault key is malformed".into(),
                ));
            }
            let mut copy = Zeroizing::new(vec![0u8; blob_len]);
            // SAFETY: `cred.CredentialBlob` is non-null and valid for `blob_len` bytes
            // inside the `CredReadW` allocation owned by `guard`.
            unsafe {
                let raw_slice = std::slice::from_raw_parts(cred.CredentialBlob, blob_len);
                copy.copy_from_slice(raw_slice);
            }
            drop(guard);
            decode_blob(&copy).map(Some)
        }

        fn store(&self, key: &SlotKey) -> Result<(), SecretError> {
            let mut target = encode_target_wide(&target_name(&self.account))?;
            let encoded = key.encode();
            let mut blob = Zeroizing::new(encoded.as_bytes().to_vec());
            if blob.len() > max_blob_size() {
                return Err(SecretError::SecureStorage(
                    "vault key exceeds Windows Credential Manager blob limit".into(),
                ));
            }
            let blob_len = u32::try_from(blob.len()).map_err(|_| {
                SecretError::SecureStorage(
                    "vault key exceeds Windows Credential Manager blob limit".into(),
                )
            })?;
            // SAFETY: `CREDENTIALW` is a plain Win32 C struct where all-zero is
            // valid for omitted optional fields.
            let mut cred: CREDENTIALW = unsafe { std::mem::zeroed() };
            cred.Type = CRED_TYPE_GENERIC;
            cred.TargetName = target.as_mut_ptr();
            cred.CredentialBlobSize = blob_len;
            cred.CredentialBlob = blob.as_mut_ptr();
            cred.Persist = CRED_PERSIST_LOCAL_MACHINE;
            // SAFETY: `target` and `blob` remain valid and pinned in place for
            // the synchronous `CredWriteW` call.
            let ok = unsafe { CredWriteW(&raw mut cred, 0) };
            if ok != 0 {
                return Ok(());
            }
            // SAFETY: Reads the thread-local Win32 error set by `CredWriteW`.
            let err = unsafe { GetLastError() };
            Err(windows_error(err))
        }
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
impl KeyStore for OsKeychain {
    fn load(&self) -> Result<Option<SlotKey>, SecretError> {
        Err(SecretError::SecureStorage(
            "no OS keychain on this platform".into(),
        ))
    }
    fn store(&self, _key: &SlotKey) -> Result<(), SecretError> {
        self.load().map(drop)
    }
}

/// A key store held in process memory: test fakes, and `FLEET_VAULT_KEYS=
/// ephemeral` (sealed records then do not survive a daemon restart).
#[derive(Debug, Default)]
pub struct MemoryKeyStore {
    key: Mutex<Option<SlotKey>>,
    unavailable: Mutex<Option<String>>,
    loads: std::sync::atomic::AtomicUsize,
    /// Set for [`ephemeral_key_store`]; test fakes of a real keychain are not.
    ephemeral: bool,
}

impl MemoryKeyStore {
    /// A store that refuses every access with `reason` until made available.
    #[must_use]
    pub fn unavailable(reason: &str) -> Self {
        let this = Self::default();
        this.set_unavailable(Some(reason));
        this
    }

    /// Makes the store refuse access (`Some`) or serve it again (`None`).
    pub fn set_unavailable(&self, reason: Option<&str>) {
        *self.unavailable.lock() = reason.map(str::to_owned);
    }

    /// Forgets the key, like a keychain item deleted by the person.
    pub fn forget(&self) {
        *self.key.lock() = None;
    }

    /// How many times the key was asked for, refused requests included.
    #[must_use]
    pub fn loads(&self) -> usize {
        self.loads.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn check(&self) -> Result<(), SecretError> {
        match &*self.unavailable.lock() {
            Some(reason) => Err(SecretError::SecureStorage(reason.clone())),
            None => Ok(()),
        }
    }
}

impl KeyStore for MemoryKeyStore {
    fn load(&self) -> Result<Option<SlotKey>, SecretError> {
        self.loads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.check()?;
        Ok(self.key.lock().clone())
    }

    fn store(&self, key: &SlotKey) -> Result<(), SecretError> {
        self.check()?;
        *self.key.lock() = Some(key.clone());
        Ok(())
    }

    fn ephemeral(&self) -> bool {
        self.ephemeral
    }
}

/// How long an unavailable keychain is not asked again.
pub const KEYCHAIN_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(30);

/// How long one keychain request may take before the caller gives up. A
/// macOS prompt nobody answers must not hold daemon startup past the client's
/// spawn timeout; the request keeps running and a later call collects it.
pub const KEYCHAIN_LOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(4);

type Loaded = Result<Option<SlotKey>, SecretError>;

/// One keychain request.
enum Request {
    /// Read the key; with `create`, make and store one if there is none.
    Load { create: bool },
    /// Store this key (a recovery made it), replacing any.
    Store(SlotKey),
}

enum KeyState {
    Unread,
    Ready(Arc<LessSafeKey>),
    /// The slot answered "no key". Reads are refused as a lost key without
    /// asking again until `retry_after`; a write asks again at once.
    Missing {
        at: std::time::Instant,
    },
    Failed {
        at: std::time::Instant,
        error: SecretError,
    },
    /// A request that outlived its caller's wait (a prompt is open).
    Pending {
        at: std::time::Instant,
        result: std::sync::mpsc::Receiver<Loaded>,
    },
}

/// A [`Vault`] that seals every entry of an inner vault.
pub struct SealedVault<V> {
    inner: V,
    keys: Arc<dyn KeyStore>,
    /// The slot key (the KEK), read once per daemon.
    key: Mutex<KeyState>,
    /// The record-key material from the header, read once per daemon.
    header: Mutex<Option<Arc<hkdf::Prk>>>,
    retry_after: std::time::Duration,
    load_timeout: std::time::Duration,
    /// Orders writes, deletes and migrations of sealed entries, so a
    /// migration never puts back a value a concurrent write or delete replaced.
    writes: Mutex<()>,
}

impl<V: fmt::Debug> fmt::Debug for SealedVault<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SealedVault")
            .field("inner", &self.inner)
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

impl<V: Vault> SealedVault<V> {
    /// Seals `inner`'s entries under the slot held by `keys`. The slot and the
    /// header are read on first use, not here.
    pub fn new(inner: V, keys: Arc<dyn KeyStore>) -> Self {
        Self {
            inner,
            keys,
            key: Mutex::new(KeyState::Unread),
            header: Mutex::new(None),
            retry_after: KEYCHAIN_RETRY_AFTER,
            load_timeout: KEYCHAIN_LOAD_TIMEOUT,
            writes: Mutex::new(()),
        }
    }

    /// The vault this one seals into.
    pub fn inner(&self) -> &V {
        &self.inner
    }

    /// How long an unavailable keychain is not asked again.
    #[must_use]
    pub fn with_retry_after(mut self, retry_after: std::time::Duration) -> Self {
        self.retry_after = retry_after;
        self
    }

    /// How long one keychain request may take before the caller gives up.
    #[must_use]
    pub fn with_load_timeout(mut self, load_timeout: std::time::Duration) -> Self {
        self.load_timeout = load_timeout;
        self
    }

    /// Runs one keychain request on its own thread, so a caller can stop
    /// waiting for an unanswered prompt without abandoning it.
    fn spawn_request(
        &self,
        request: Request,
    ) -> Result<std::sync::mpsc::Receiver<Loaded>, SecretError> {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let keys = Arc::clone(&self.keys);
        std::thread::Builder::new()
            .name("fleet-keychain".into())
            .spawn(move || {
                let loaded = match request {
                    Request::Store(key) => keys.store(&key).map(|()| Some(key)),
                    Request::Load { create } => keys.load().and_then(|data| match data {
                        Some(data) => Ok(Some(data)),
                        None if create => {
                            let data = SlotKey::generate()?;
                            keys.store(&data)?;
                            tracing::info!("created the vault key in the OS keychain");
                            Ok(Some(data))
                        }
                        None => Ok(None),
                    }),
                };
                let _ = tx.send(loaded);
            })
            .map_err(|_| {
                SecretError::SecureStorage("could not start the keychain request".into())
            })?;
        Ok(rx)
    }

    /// The cached key; read (and with `create`, made) on first use. An
    /// unavailable keychain is asked again only after `retry_after`, so a
    /// refused prompt is not repeated for every server at boot, and a request
    /// still waiting on a prompt is collected rather than asked again.
    fn key(&self, create: bool) -> Result<Arc<LessSafeKey>, SecretError> {
        use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
        let mut cached = self.key.lock();
        let rx = match std::mem::replace(&mut *cached, KeyState::Unread) {
            KeyState::Ready(key) => {
                *cached = KeyState::Ready(Arc::clone(&key));
                return Ok(key);
            }
            KeyState::Failed { at, error } if at.elapsed() < self.retry_after => {
                *cached = KeyState::Failed {
                    at,
                    error: error.clone(),
                };
                return Err(error);
            }
            KeyState::Pending { at, result } => match result.try_recv() {
                Ok(loaded) => Ok(loaded),
                Err(TryRecvError::Empty) if at.elapsed() < self.retry_after => {
                    *cached = KeyState::Pending { at, result };
                    return Err(unanswered());
                }
                Err(TryRecvError::Empty) => Err(result),
                Err(TryRecvError::Disconnected) => {
                    Err(self.spawn_request(Request::Load { create })?)
                }
            },
            KeyState::Missing { at } if !create && at.elapsed() < self.retry_after => {
                *cached = KeyState::Missing { at };
                return Err(lost_key());
            }
            KeyState::Unread | KeyState::Failed { .. } | KeyState::Missing { .. } => {
                Err(self.spawn_request(Request::Load { create })?)
            }
        };
        // `Ok` is a result already collected; `Err` a request to wait for.
        let loaded = match rx {
            Ok(loaded) => loaded,
            Err(result) => match result.recv_timeout(self.load_timeout) {
                Ok(loaded) => loaded,
                Err(RecvTimeoutError::Timeout) => {
                    tracing::warn!("the OS keychain did not answer; a prompt may be waiting");
                    *cached = KeyState::Pending {
                        at: std::time::Instant::now(),
                        result,
                    };
                    return Err(unanswered());
                }
                Err(RecvTimeoutError::Disconnected) => Err(SecretError::SecureStorage(
                    "the keychain request failed".into(),
                )),
            },
        };
        Self::settle(&mut cached, loaded)
    }

    /// Sends `request` now, whatever is cached, and waits for it as `key`
    /// does: a recovery asks the slot again, and stores the key it made.
    fn ask(&self, request: Request) -> Result<Arc<LessSafeKey>, SecretError> {
        use std::sync::mpsc::RecvTimeoutError;
        let mut cached = self.key.lock();
        let result = self.spawn_request(request)?;
        let loaded = match result.recv_timeout(self.load_timeout) {
            Ok(loaded) => loaded,
            Err(RecvTimeoutError::Timeout) => {
                tracing::warn!("the OS keychain did not answer; a prompt may be waiting");
                *cached = KeyState::Pending {
                    at: std::time::Instant::now(),
                    result,
                };
                return Err(unanswered());
            }
            Err(RecvTimeoutError::Disconnected) => Err(SecretError::SecureStorage(
                "the keychain request failed".into(),
            )),
        };
        Self::settle(&mut cached, loaded)
    }

    /// Records a keychain answer in the cache and turns it into the key.
    fn settle(cached: &mut KeyState, loaded: Loaded) -> Result<Arc<LessSafeKey>, SecretError> {
        let data = match loaded {
            Ok(Some(data)) => data,
            Ok(None) => {
                *cached = KeyState::Missing {
                    at: std::time::Instant::now(),
                };
                return Err(lost_key());
            }
            Err(error) => {
                tracing::warn!(%error, "the OS keychain holding the vault key is unavailable");
                *cached = KeyState::Failed {
                    at: std::time::Instant::now(),
                    error: error.clone(),
                };
                return Err(error);
            }
        };
        let key = Arc::new(aes(&data.0)?);
        *cached = KeyState::Ready(Arc::clone(&key));
        Ok(key)
    }

    /// The record-key material from the header, read once per daemon. Only
    /// writes (`create`) make slot keys:
    /// - no header: a new vault (a slot key if the slot is empty, a header);
    /// - a header and a slot key: the first header that opens under it (see
    ///   `open_any`). If none does, it is refused and kept, since a new one
    ///   would orphan every record;
    /// - a header but an empty slot: a read is refused as a lost key. A write
    ///   asks the slot again, making nothing, and a key that came back opens a
    ///   header (the same vault); a slot still empty gets a new vault
    ///   (`replace_vault`), with the old header archived, never deleted.
    fn record_keys(&self, create: bool) -> Result<Arc<hkdf::Prk>, SecretError> {
        let mut cached = self.header.lock();
        if let Some(keys) = &*cached {
            return Ok(Arc::clone(keys));
        }
        // A header that cannot be read is refused like one that does not
        // open: in this step only a write may fail as `Unavailable`.
        let header = self
            .inner
            .get(self.header_id())
            .map_err(|_| SecretError::SecureStorage("the vault header cannot be read".into()))?;
        let keys = match header {
            None if create => self.new_vault(&*self.key(true)?)?,
            None => {
                return Err(SecretError::Invalid(
                    "the vault header this record was sealed with is missing".into(),
                ));
            }
            // Never `key(true)` while the slot holds a key: a new one cannot
            // open this header.
            Some(text) => match self.key(false) {
                Ok(kek) => match self.open_any(&kek, text.expose())? {
                    Some(keys) => keys,
                    // An earlier process's ephemeral header: that key is gone.
                    None if self.keys.ephemeral() => {
                        if !create {
                            return Err(lost_key());
                        }
                        self.new_vault(&kek)?
                    }
                    None => {
                        return Err(SecretError::SecureStorage(
                            "the vault header is corrupt or does not match the OS keychain's key"
                                .into(),
                        ));
                    }
                },
                // `Invalid` is the slot's definite "no key"; locked or
                // unanswered is `SecureStorage`, and never starts a new vault.
                Err(SecretError::Invalid(_)) if create => {
                    // Ask once more, making nothing: a key that came back
                    // opens a header (the same vault), and one that opens none
                    // is refused like any foreign key.
                    match self.ask(Request::Load { create: false }) {
                        Ok(kek) => self.open_any(&kek, text.expose())?.ok_or_else(|| {
                            SecretError::SecureStorage(
                                "the vault header does not match the OS keychain's key".into(),
                            )
                        })?,
                        Err(SecretError::Invalid(_)) => {
                            tracing::warn!(
                                "the OS keychain no longer holds the vault key: starting a new vault; the old header is kept as vault-header.lost-*"
                            );
                            self.replace_vault(text.expose())?
                        }
                        Err(error) => return Err(error),
                    }
                }
                Err(error) => return Err(error),
            },
        };
        let keys = Arc::new(keys);
        *cached = Some(Arc::clone(&keys));
        Ok(keys)
    }

    /// The header entry this vault uses (ephemeral keys have their own).
    fn header_id(&self) -> &'static str {
        if self.keys.ephemeral() {
            EPHEMERAL_HEADER_ID
        } else {
            HEADER_ID
        }
    }

    /// The keys of the first header that opens under `kek`: `current`, a
    /// pending one (put in place here, finishing a recovery cut short after
    /// its key was stored), then the archived ones.
    fn open_any(&self, kek: &LessSafeKey, current: &str) -> Result<Option<hkdf::Prk>, SecretError> {
        let unreadable =
            |_| SecretError::SecureStorage("the archived vault headers cannot be read".into());
        if let Ok((_, keys)) = open_header(kek, current) {
            return Ok(Some(keys));
        }
        if let Some(pending) = self.inner.get(PENDING_HEADER_ID).map_err(unreadable)?
            && let Ok((_, keys)) = open_header(kek, pending.expose())
        {
            self.archive(current)?;
            self.inner.put(self.header_id(), &pending)?;
            // Left behind, it would only be tried again and opened.
            let _ = self.inner.delete(PENDING_HEADER_ID);
            return Ok(Some(keys));
        }
        let lost = self.inner.lost_headers().map_err(unreadable)?;
        Ok(lost
            .iter()
            .find_map(|text| open_header(kek, text.expose()).ok().map(|(_, keys)| keys)))
    }

    /// Starts a new vault under a new slot key, keeping `current` archived.
    /// The new header is written aside before its key is stored, and put in
    /// place after: a failure before the store leaves the slot empty (the
    /// next write starts over), and one after leaves a pending header that
    /// the stored key opens (`open_any` finishes it). No step ever leaves a
    /// key without a header it opens, and nothing marks "recovery" that a
    /// foreign key could pass for.
    fn replace_vault(&self, current: &str) -> Result<hkdf::Prk, SecretError> {
        self.archive(current)?;
        let key = SlotKey::generate()?;
        let (text, keys) = new_header(&aes(&key.0)?)?;
        let text = Secret::new(text);
        self.inner.put(PENDING_HEADER_ID, &text)?;
        self.ask(Request::Store(key))?;
        self.inner.put(self.header_id(), &text)?;
        let _ = self.inner.delete(PENDING_HEADER_ID);
        tracing::info!("created the vault header");
        Ok(keys)
    }

    /// Copies `header` aside as a lost header, once.
    fn archive(&self, header: &str) -> Result<(), SecretError> {
        if self.archived(header)? {
            return Ok(());
        }
        self.inner
            .put(&lost_header_id(header), &Secret::new(header))
    }

    /// Whether `header` is archived. An archive that cannot be read is
    /// refused like the header: in this step only a write is `Unavailable`.
    fn archived(&self, header: &str) -> Result<bool, SecretError> {
        let archived = self.inner.get(&lost_header_id(header)).map_err(|_| {
            SecretError::SecureStorage("the archived vault headers cannot be read".into())
        })?;
        Ok(archived.is_some_and(|archived| archived.expose() == header))
    }

    /// The keys a legacy record (plaintext, or `v1`) is rewritten under.
    /// Reading the record needs them (Canopy's policy): a locked keychain, or
    /// a header that cannot be read or does not open, refuses it and keeps
    /// the file. Only a failed write (making the header on a full disk) defers
    /// the rewrite: the keychain answered and nothing failed authentication,
    /// so the value is served and the rewrite tried again at its next read.
    fn legacy_keys(&self) -> Result<Option<Arc<hkdf::Prk>>, SecretError> {
        // An ephemeral vault would lose a moved value at the next start.
        if self.keys.ephemeral() {
            return Ok(None);
        }
        match self.record_keys(true) {
            Ok(keys) => Ok(Some(keys)),
            Err(error @ SecretError::Unavailable(_)) => {
                tracing::warn!(%error, "writing the vault header failed; sealing a legacy record waits for its next read");
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Writes a new header under `kek`, over the current one (which an
    /// earlier step archived if it had records).
    fn new_vault(&self, kek: &LessSafeKey) -> Result<hkdf::Prk, SecretError> {
        let (text, keys) = new_header(kek)?;
        self.inner.put(self.header_id(), &Secret::new(text))?;
        tracing::info!("created the vault header");
        Ok(keys)
    }

    /// Seals `value`, read as `stored` from `from`, into `id` as v2: in place
    /// (`from == id`), or moved from a legacy id, whose file is then deleted.
    /// It runs only if `from` still holds what was read, so it never undoes a
    /// concurrent write or delete. A failed write keeps the files as they
    /// are, and the next read tries again.
    fn reseal(
        &self,
        keys: Option<&hkdf::Prk>,
        from: &str,
        id: &str,
        stored: &Secret,
        value: &Secret,
    ) {
        let Some(keys) = keys else {
            return;
        };
        let rewritten = (|| {
            let sealed = seal_record(keys, id, value.expose())?;
            let _writes = self.writes.lock();
            let unchanged = self
                .inner
                .get(from)?
                .is_some_and(|current| current == *stored);
            if unchanged {
                self.inner.put(id, &sealed)?;
                if from != id {
                    self.inner.delete(from)?;
                }
            }
            Ok::<_, SecretError>(unchanged)
        })();
        match rewritten {
            Ok(true) => tracing::info!(entry = id, "sealed a vault record as v2"),
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(entry = id, %error, "sealing a vault record as v2 failed; retried at its next read");
            }
        }
    }
}

fn lost_key() -> SecretError {
    SecretError::Invalid("the key this record was sealed with is not in the OS keychain".into())
}

fn unanswered() -> SecretError {
    SecretError::SecureStorage(
        "the OS keychain did not answer (a permission prompt may be waiting)".into(),
    )
}

/// Stored MCP static values live under [`MOVED_PREFIX`], which is only ever
/// sealed. Daemons before every entry was sealed kept them in plaintext under
/// [`LEGACY_PREFIX`], and such a daemon (after a downgrade) takes whatever it
/// finds there as the credential itself, so nothing sealed is ever put there.
const MOVED_PREFIX: &str = "mcp-value/";
const LEGACY_PREFIX: &str = "mcp/";

/// Where an older daemon kept `id`'s value, for an id that moved.
fn legacy_id(id: &str) -> Option<String> {
    id.strip_prefix(MOVED_PREFIX)
        .map(|rest| format!("{LEGACY_PREFIX}{rest}"))
}

/// The namespaces a daemon before sealing kept as plaintext JSON: the only
/// ones a plaintext record is sealed in place in. Anywhere else (`mcp-value/`,
/// `canopy/`, later families) plaintext is an unknown format, refused.
pub(super) fn plaintext_before_sealing(id: &str) -> bool {
    id.starts_with("mcp-oauth/") || id.starts_with("mcp-oauth-registration/")
}

/// Refuses the vault's own entry and the legacy ids to callers.
fn caller_id(id: &str) -> Result<(), SecretError> {
    if id.starts_with(HEADER_ID) || id.starts_with(LEGACY_PREFIX) {
        return Err(SecretError::Invalid(format!(
            "`{id}` is reserved for the vault"
        )));
    }
    Ok(())
}

fn aes(key: &[u8]) -> Result<LessSafeKey, SecretError> {
    UnboundKey::new(&AES_256_GCM, key)
        .map(LessSafeKey::new)
        .map_err(|_| SecretError::SecureStorage("invalid vault key".into()))
}

/// AES-256-GCM, as base64url of nonce ‖ ciphertext ‖ tag.
fn seal(key: &LessSafeKey, aad: &[u8], plaintext: &[u8]) -> Result<String, SecretError> {
    let nonce = random::<NONCE_LEN>()?;
    // Holds the plaintext until it is sealed in place (and if sealing fails).
    let mut body = Zeroizing::new(Vec::with_capacity(plaintext.len() + AES_256_GCM.tag_len()));
    body.extend_from_slice(plaintext);
    key.seal_in_place_append_tag(
        Nonce::assume_unique_for_key(*nonce),
        Aad::from(aad),
        &mut *body,
    )
    .map_err(|_| SecretError::SecureStorage("sealing failed".into()))?;
    let mut sealed = Vec::with_capacity(NONCE_LEN + body.len());
    sealed.extend_from_slice(&*nonce);
    sealed.extend_from_slice(&body);
    Ok(BASE64URL_NOPAD.encode(&sealed))
}

/// Decodes a base64url sealed payload for `1..=max_plaintext` plaintext bytes.
pub(super) fn decode_sealed_payload(body: &str, max_plaintext: usize) -> Option<Vec<u8>> {
    let raw = BASE64URL_NOPAD.decode(body.as_bytes()).ok()?;
    let oh = NONCE_LEN + AES_256_GCM.tag_len();
    (oh + 1..=oh.saturating_add(max_plaintext))
        .contains(&raw.len())
        .then_some(raw)
}

/// Validates a non-header vault record's structure without the OS keychain.
#[cfg(windows)]
pub(super) fn parse_record_structure(text: &str, max_plaintext: usize, allow_json: bool) -> bool {
    if let Some(body) = text
        .strip_prefix(SEALED_PREFIX)
        .or_else(|| text.strip_prefix(SEALED_V1_PREFIX))
    {
        return decode_sealed_payload(body, max_plaintext).is_some();
    }
    allow_json
        && text.starts_with('{')
        && text.len() <= max_plaintext
        && serde_json::from_str::<serde_json::Value>(text).is_ok_and(|v| v.is_object())
}

/// Opens [`seal`]'s form, into a buffer wiped when dropped; `None` when it
/// fails authentication.
fn open(key: &LessSafeKey, aad: &[u8], body: &str) -> Option<Zeroizing<Vec<u8>>> {
    let mut bytes = decode_sealed_payload(body, usize::MAX)?;
    let mut sealed = Zeroizing::new(bytes.split_off(NONCE_LEN));
    let nonce = Nonce::try_assume_unique_for_key(&bytes).ok()?;
    let len = key
        .open_in_place(nonce, Aad::from(aad), &mut sealed[..])
        .ok()?
        .len();
    sealed.truncate(len);
    Some(sealed)
}

/// Canopy's slot pattern, `^[a-z0-9][a-z0-9-]{0,63}$`.
fn is_vault_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && !id.starts_with('-')
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// A new header, `fleet-vault-header:v2:<vault id>:<wrapped data key>`, and
/// its record-key material.
fn new_header(kek: &LessSafeKey) -> Result<(String, hkdf::Prk), SecretError> {
    let vault_id = HEXLOWER.encode(&*random::<16>()?);
    let data_key = random::<KEY_LEN>()?;
    let wrapped = seal(kek, vault_id.as_bytes(), &*data_key)?;
    let keys = header_keys(&vault_id, &*data_key);
    Ok((format!("{HEADER_PREFIX}{vault_id}:{wrapped}"), keys))
}

/// Validates a vault header's prefix, vault id, and wrapped-key length without a KEK.
pub(super) fn parse_header_structure(text: &str) -> Option<(&str, &str)> {
    let (vault_id, wrapped) = text.strip_prefix(HEADER_PREFIX)?.split_once(':')?;
    if !is_vault_id(vault_id) {
        return None;
    }
    let raw = BASE64URL_NOPAD.decode(wrapped.as_bytes()).ok()?;
    (raw.len() == NONCE_LEN + KEY_LEN + AES_256_GCM.tag_len()).then_some((vault_id, wrapped))
}

/// The vault id a header names, and the record-key material from its data
/// key, unwrapped with the KEK. The data key itself never leaves here.
fn open_header<'a>(kek: &LessSafeKey, text: &'a str) -> Result<(&'a str, hkdf::Prk), SecretError> {
    parse_header_structure(text)
        .and_then(|(vault_id, wrapped)| {
            let data_key = open(kek, vault_id.as_bytes(), wrapped)?;
            (data_key.len() == KEY_LEN).then(|| (vault_id, header_keys(vault_id, &data_key)))
        })
        .ok_or_else(|| {
            SecretError::SecureStorage(
                "the vault header is corrupt or does not match the OS keychain's key".into(),
            )
        })
}

/// HKDF-SHA256 extract of the data key, salted with the vault id.
fn header_keys(vault_id: &str, data_key: &[u8]) -> hkdf::Prk {
    hkdf::Salt::new(hkdf::HKDF_SHA256, vault_id.as_bytes()).extract(data_key)
}

/// The record key for `id`: HKDF-SHA256 expand with the format and the
/// entry id as info.
fn record_key(keys: &hkdf::Prk, id: &str) -> Result<Zeroizing<[u8; KEY_LEN]>, SecretError> {
    let mut key = Zeroizing::new([0; KEY_LEN]);
    keys.expand(&[SEALED_PREFIX.as_bytes(), id.as_bytes()], &AES_256_GCM)
        .and_then(|okm| okm.fill(&mut *key))
        .map_err(|_| SecretError::SecureStorage("deriving a record key failed".into()))?;
    Ok(key)
}

/// Every record's associated data: its entry id.
fn aad(id: &str) -> Vec<u8> {
    format!("fleet-vault:{id}").into_bytes()
}

fn seal_record(keys: &hkdf::Prk, id: &str, plaintext: &str) -> Result<Secret, SecretError> {
    let key = aes(record_key(keys, id)?.as_slice())?;
    let sealed = seal(&key, &aad(id), plaintext.as_bytes())?;
    Ok(Secret::new(format!("{SEALED_PREFIX}{sealed}")))
}

fn open_record(key: &LessSafeKey, id: &str, body: &str) -> Result<Secret, SecretError> {
    open(key, &aad(id), body)
        .and_then(|bytes| std::str::from_utf8(&bytes).ok().map(Secret::new))
        .ok_or_else(|| SecretError::Invalid("sealed vault record failed authentication".into()))
}

impl<V: Vault> Vault for SealedVault<V> {
    fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
        caller_id(id)?;
        let limit = plaintext_limit(id);
        if value.expose().is_empty() || value.expose().len() > limit {
            return Err(SecretError::Invalid(format!(
                "vault value must contain 1 to {limit} bytes"
            )));
        }
        let sealed = seal_record(&*self.record_keys(true)?, id, value.expose())?;
        let _writes = self.writes.lock();
        self.inner.put(id, &sealed)?;
        // A legacy file left behind would read as newer than this value.
        match legacy_id(id) {
            Some(legacy) => self.inner.delete(&legacy),
            None => Ok(()),
        }
    }

    fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
        caller_id(id)?;
        // A legacy file is always newer than the sealed copy: only an older
        // daemon writes one. Reading it needs the vault's keys
        // (`legacy_keys`), and a refusal keeps the file.
        if let Some(legacy) = legacy_id(id)
            && let Some(stored) = self.inner.get(&legacy)?
        {
            let keys = self.legacy_keys()?;
            self.reseal(keys.as_deref(), &legacy, id, &stored, &stored);
            return Ok(Some(stored));
        }
        let Some(stored) = self.inner.get(id)? else {
            return Ok(None);
        };
        let text = stored.expose();
        if let Some(body) = text.strip_prefix(SEALED_PREFIX) {
            let key = aes(record_key(&*self.record_keys(false)?, id)?.as_slice())?;
            return open_record(&key, id, body).map(Some);
        }
        let opened = match text.strip_prefix(SEALED_V1_PREFIX) {
            Some(body) => Some(open_record(&*self.key(false)?, id, body)?),
            // Plaintext JSON only where a daemon before sealing kept it.
            None if text.starts_with('{') && plaintext_before_sealing(id) => None,
            None => {
                return Err(SecretError::Invalid(
                    "vault record has a format this fleet does not know".into(),
                ));
            }
        };
        let keys = self.legacy_keys()?;
        let value = opened.unwrap_or_else(|| stored.clone());
        self.reseal(keys.as_deref(), id, id, &stored, &value);
        Ok(Some(value))
    }

    fn delete(&self, id: &str) -> Result<(), SecretError> {
        caller_id(id)?;
        let _writes = self.writes.lock();
        // The legacy file first: left alone, it would move back at a read.
        if let Some(legacy) = legacy_id(id) {
            self.inner.delete(&legacy)?;
        }
        self.inner.delete(id)
    }

    fn key_ready(&self) -> bool {
        // Called from async code: a caller waiting on the keychain holds the
        // lock for up to the load timeout, and then the key is not ready yet.
        let Some(mut cached) = self.key.try_lock() else {
            return false;
        };
        let answered = match &*cached {
            KeyState::Pending { result, .. } => result.try_recv().ok(),
            _ => None,
        };
        if let Some(loaded) = answered {
            let _ = Self::settle(&mut cached, loaded);
        }
        matches!(&*cached, KeyState::Ready(_))
    }

    fn unsealed_entries(&self) -> Result<usize, SecretError> {
        self.inner.unsealed_entries()
    }

    fn writable(&self, id: &str) -> Result<(), SecretError> {
        caller_id(id)?;
        self.record_keys(true)?;
        self.inner.writable(id)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_ephemeral_store_holds_its_key_before_any_vault_asks() {
        // Two vaults that both found no key would each create and store their
        // own; a seeded store gives every vault the same key from the start.
        let store = super::seeded_memory_store();
        let first = store.load().unwrap().expect("a key from the start");
        let second = store.load().unwrap().expect("the same key");
        assert_eq!(first.0, second.0);
    }

    use super::*;
    use crate::secrets::vault::FileVault;

    const TOKEN: &str =
        r#"{"access":"plain-access-token-value","refresh":"plain-refresh-token-value"}"#;
    const ID: &str = "mcp-oauth/demo";

    struct Rig {
        _root: tempfile::TempDir,
        dir: std::path::PathBuf,
        keys: Arc<MemoryKeyStore>,
    }

    impl Rig {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("secrets");
            FileVault::open(&dir).unwrap();
            Self {
                _root: root,
                dir,
                keys: Arc::new(MemoryKeyStore::default()),
            }
        }

        /// A fresh vault: a new daemon start (the key is read again).
        fn vault(&self) -> SealedVault<FileVault> {
            SealedVault::new(FileVault::open(&self.dir).unwrap(), self.keys.clone())
                .with_retry_after(std::time::Duration::ZERO)
        }

        fn raw(&self, id: &str) -> String {
            std::fs::read_to_string(self.dir.join(FileVault::filename(id))).unwrap()
        }

        fn write_raw(&self, id: &str, text: &str) {
            FileVault::open(&self.dir)
                .unwrap()
                .put(id, &Secret::new(text))
                .unwrap();
        }

        /// Every byte of every file in the vault directory, temp files included.
        fn grep(&self, needle: &str) -> bool {
            std::fs::read_dir(&self.dir).unwrap().any(|entry| {
                let bytes = std::fs::read(entry.unwrap().path()).unwrap();
                bytes
                    .windows(needle.len())
                    .any(|window| window == needle.as_bytes())
            })
        }
    }

    fn assert_private_file(rig: &Rig, id: &str) {
        let path = rig.dir.join(FileVault::filename(id));
        #[cfg(unix)]
        {
            let mode = std::os::unix::fs::PermissionsExt::mode(
                &std::fs::metadata(&path).unwrap().permissions(),
            ) & 0o777;
            assert_eq!(mode, 0o600);
        }
        #[cfg(windows)]
        {
            let file = fleet_core::win_ipc_acl::open_private_read(&path).unwrap();
            crate::win_fs::verify_private_handle(&file, false, true).unwrap();
        }
    }

    #[test]
    fn every_entry_is_sealed_with_one_slot_read_per_daemon() {
        let rig = Rig::new();
        let vault = rig.vault();
        let entries = [
            (ID, TOKEN),
            (
                "mcp-oauth-registration/x",
                r#"{"client_secret":"reg-secret"}"#,
            ),
            ("mcp-value/demo/env/KEY", "static-api-key"),
            ("canopy/example.com/api-key", "csk_later-phase-key"),
        ];
        for (id, value) in entries {
            vault.put(id, &Secret::new(value)).unwrap();
            assert!(rig.raw(id).starts_with(SEALED_PREFIX), "{id}");
            assert_private_file(&rig, id);
        }
        for needle in [
            "plain-access-token-value",
            "reg-secret",
            "static-api-key",
            "csk_",
        ] {
            assert!(!rig.grep(needle), "{needle}");
        }
        assert!(rig.raw(HEADER_ID).starts_with(HEADER_PREFIX));
        assert_private_file(&rig, HEADER_ID);
        // A restart reads the slot once however many entries it opens.
        let vault = rig.vault();
        for _ in 0..3 {
            for (id, value) in entries {
                assert_eq!(vault.get(id).unwrap().unwrap().expose(), value);
            }
        }
        vault.put(ID, &Secret::new(TOKEN)).unwrap();
        assert_eq!(rig.keys.loads(), 2, "one slot read per daemon start");
        vault.delete(ID).unwrap();
        assert!(vault.get(ID).unwrap().is_none());
        // The header is the vault's, never a caller's.
        assert!(matches!(vault.get(HEADER_ID), Err(SecretError::Invalid(_))));
        assert!(vault.put(HEADER_ID, &Secret::new("x")).is_err());
        assert!(vault.delete(HEADER_ID).is_err());
        assert!(rig.raw(HEADER_ID).starts_with(HEADER_PREFIX));
    }

    // Known-answer vectors, computed independently with Node's `crypto`
    // (OpenSSL) from: KEK = 00..1f, data key = 20..3f, vault id
    // `kat-vault-0001`, header nonce 40..4b, v2 record nonce 50..5b, v1 record
    // nonce 60..6b, entry `mcp-value/demo/header/x-key`, value `kat-static-value`.
    const KAT_ID: &str = "mcp-value/demo/header/x-key";
    const KAT_VALUE: &str = "kat-static-value";
    const KAT_VAULT_ID: &str = "kat-vault-0001";
    const KAT_HEADER: &str = "fleet-vault-header:v2:kat-vault-0001:QEFCQ0RFRkdISUpLwpiMAAIZoSTl7T0dt0k9dEn3YG-DADkUT3503qsu0-QZfGXaWND8_L5dY3p7eXE4";
    const KAT_RECORD_KEY: &str = "708c88d2c83b53707e52ae79c74afff1737d452969c86e61cfa245662f94d6bc";
    const KAT_V2: &str =
        "fleet-sealed:v2:UFFSU1RVVldYWVpbMF8IF-htuMGvHF5xe1h4TMFw_6ZIosC4I6P1WjCTfNQ";
    const KAT_V1: &str =
        "fleet-sealed:v1:YGFiY2RlZmdoaWprgbrveMg04hsVddRdE-G0JrUXAawuBqMpBQkLfVMw-Nk";

    fn seq<const N: usize>(start: u8) -> [u8; N] {
        std::array::from_fn(|i| start + u8::try_from(i).unwrap())
    }

    /// A rig whose slot holds the KAT's KEK.
    fn kat_rig() -> Rig {
        let rig = Rig::new();
        rig.keys.store(&SlotKey(seq(0x00))).unwrap();
        rig
    }

    #[test]
    fn v2_known_answers_for_the_kek_unwrap_the_record_key_and_a_record() {
        let kek = aes(&seq::<32>(0x00)).unwrap();
        let (vault_id, keys) = open_header(&kek, KAT_HEADER).unwrap();
        assert_eq!(vault_id, KAT_VAULT_ID);
        // The unwrapped data key is 20..3f: both derive the known record key.
        let record_key_hex =
            |keys: &hkdf::Prk| HEXLOWER.encode(record_key(keys, KAT_ID).unwrap().as_slice());
        assert_eq!(record_key_hex(&keys), KAT_RECORD_KEY);
        assert_eq!(
            record_key_hex(&header_keys(KAT_VAULT_ID, &seq::<32>(0x20))),
            KAT_RECORD_KEY
        );
        // The whole chain through the vault: slot, header file, record file.
        let rig = kat_rig();
        rig.write_raw(HEADER_ID, KAT_HEADER);
        rig.write_raw(KAT_ID, KAT_V2);
        assert_eq!(
            rig.vault().get(KAT_ID).unwrap().unwrap().expose(),
            KAT_VALUE
        );
        assert_eq!(rig.raw(KAT_ID), KAT_V2, "a v2 record is not rewritten");
        // What fleet seals itself opens under the same derivation.
        let sealed = seal_record(&keys, KAT_ID, KAT_VALUE).unwrap();
        let body = sealed.expose().strip_prefix(SEALED_PREFIX).unwrap();
        let key = aes(&HEXLOWER.decode(KAT_RECORD_KEY.as_bytes()).unwrap()).unwrap();
        assert_eq!(open_record(&key, KAT_ID, body).unwrap().expose(), KAT_VALUE);
    }

    #[test]
    fn a_v1_record_reads_and_is_rewritten_as_v2() {
        let rig = kat_rig();
        rig.write_raw(KAT_ID, KAT_V1);
        let vault = rig.vault();
        assert_eq!(vault.get(KAT_ID).unwrap().unwrap().expose(), KAT_VALUE);
        assert!(rig.raw(KAT_ID).starts_with(SEALED_PREFIX));
        // The header was made for the rewrite, wrapped under the same slot key.
        let kek = aes(&seq::<32>(0x00)).unwrap();
        let header = rig.raw(HEADER_ID);
        let (vault_id, _) = open_header(&kek, &header).unwrap();
        assert!(is_vault_id(vault_id) && vault_id.len() == 32);
        assert_private_file(&rig, HEADER_ID);
        let restarted = rig.vault();
        assert_eq!(restarted.get(KAT_ID).unwrap().unwrap().expose(), KAT_VALUE);
        assert_eq!(rig.keys.loads(), 2, "one slot read per daemon start");
    }

    #[test]
    fn a_record_moved_to_another_entry_or_vault_does_not_open() {
        let rig = Rig::new();
        rig.vault().put(KAT_ID, &Secret::new(KAT_VALUE)).unwrap();
        let sealed = rig.raw(KAT_ID);
        rig.write_raw("mcp-value/demo/header/other", &sealed);
        assert!(matches!(
            rig.vault().get("mcp-value/demo/header/other"),
            Err(SecretError::Invalid(_))
        ));
        // Another vault under the same slot key (a second `$FLEET_HOME`, or a
        // header that was replaced) has another data key and vault id.
        let other = Rig {
            keys: rig.keys.clone(),
            ..Rig::new()
        };
        other
            .vault()
            .put("mcp-value/x/env/K", &Secret::new("x"))
            .unwrap();
        assert_ne!(other.raw(HEADER_ID), rig.raw(HEADER_ID));
        other.write_raw(KAT_ID, &sealed);
        assert!(matches!(
            other.vault().get(KAT_ID),
            Err(SecretError::Invalid(_))
        ));
        assert_eq!(other.raw(KAT_ID), sealed, "kept as it was");
    }

    #[test]
    fn a_corrupt_or_foreign_header_is_unavailable_storage_and_never_replaced() {
        let rig = Rig::new();
        rig.vault().put(KAT_ID, &Secret::new(KAT_VALUE)).unwrap();
        let header = rig.raw(HEADER_ID);
        let mut flipped = header.clone().into_bytes();
        let last = flipped.len() - 2;
        flipped[last] = if flipped[last] == b'A' { b'B' } else { b'A' };
        let flipped = String::from_utf8(flipped).unwrap();
        let (vault_id, wrapped) = header
            .strip_prefix(HEADER_PREFIX)
            .unwrap()
            .split_once(':')
            .unwrap();
        // Another valid vault id: the wrapped key is bound to this one.
        let other_id = format!("{HEADER_PREFIX}{vault_id}-0:{wrapped}");
        for corrupt in [
            "garbage",
            flipped.as_str(),
            other_id.as_str(),
            "fleet-vault-header:v2:Upper-Case:AAAA",
            KAT_HEADER,
        ] {
            rig.write_raw(HEADER_ID, corrupt);
            let vault = rig.vault();
            let refused =
                |r: Result<(), SecretError>| matches!(r, Err(SecretError::SecureStorage(_)));
            assert!(refused(vault.get(KAT_ID).map(drop)), "{corrupt}");
            assert!(
                refused(vault.put("mcp-value/new/env/K", &Secret::new("v"))),
                "{corrupt}"
            );
            assert!(refused(vault.writable("mcp-value/new/env/K")), "{corrupt}");
            assert_eq!(rig.raw(HEADER_ID), corrupt, "never a new key");
            assert!(
                !rig.dir
                    .join(FileVault::filename("mcp-value/new/env/K"))
                    .exists()
            );
        }
        // Restoring the header restores every record.
        rig.write_raw(HEADER_ID, &header);
        assert_eq!(
            rig.vault().get(KAT_ID).unwrap().unwrap().expose(),
            KAT_VALUE
        );
    }

    #[test]
    fn tampered_or_moved_records_are_rejected_and_kept() {
        let rig = Rig::new();
        let vault = rig.vault();
        vault.put(ID, &Secret::new(TOKEN)).unwrap();
        let sealed = rig.raw(ID);
        let mut tampered = sealed.clone().into_bytes();
        let last = tampered.len() - 2;
        tampered[last] = if tampered[last] == b'A' { b'B' } else { b'A' };
        rig.write_raw(ID, std::str::from_utf8(&tampered).unwrap());
        assert!(matches!(vault.get(ID), Err(SecretError::Invalid(_))));
        assert_eq!(
            rig.raw(ID).as_bytes(),
            tampered.as_slice(),
            "kept for repair"
        );
        // The same ciphertext under another server's id does not open.
        rig.write_raw("mcp-oauth/other", &sealed);
        assert!(matches!(
            vault.get("mcp-oauth/other"),
            Err(SecretError::Invalid(_))
        ));
        rig.write_raw(ID, &format!("{SEALED_PREFIX}AAAA"));
        assert!(vault.get(ID).is_err());
    }

    #[test]
    fn plaintext_records_are_sealed_on_first_read() {
        let rig = Rig::new();
        rig.write_raw(ID, TOKEN);
        assert!(rig.grep("plain-access-token-value"));
        let vault = rig.vault();
        assert_eq!(vault.get(ID).unwrap().unwrap().expose(), TOKEN);
        assert!(rig.raw(ID).starts_with(SEALED_PREFIX));
        assert!(!rig.grep("plain-access-token-value"));
        assert!(!rig.grep("plain-refresh-token-value"));
        assert_eq!(rig.vault().get(ID).unwrap().unwrap().expose(), TOKEN);
    }

    /// Where main's daemon kept [`KAT_ID`]'s value, in plaintext.
    const LEGACY: &str = "mcp/demo/header/x-key";
    /// A raw credential, not JSON, with bytes a trim would lose.
    const RAW: &str = " raw-static-credential\twith tabs\n";

    /// What a daemon from before the move reads for the slot: main's
    /// `is_sealed_id` passes `mcp/` ids through, so the file is the credential.
    fn older_daemon_reads(rig: &Rig) -> Option<String> {
        FileVault::open(&rig.dir)
            .unwrap()
            .get(LEGACY)
            .unwrap()
            .map(|value| value.expose().to_owned())
    }

    #[test]
    fn a_legacy_static_value_moves_sealed_with_its_exact_bytes() {
        let rig = Rig::new();
        rig.write_raw(LEGACY, RAW);
        let vault = rig.vault();
        assert_eq!(vault.get(KAT_ID).unwrap().unwrap().expose(), RAW);
        assert!(rig.raw(KAT_ID).starts_with(SEALED_PREFIX));
        assert!(!rig.grep("raw-static-credential"));
        // A downgrade finds no value, so the server is skipped; it never
        // receives the sealed record as its credential.
        assert_eq!(older_daemon_reads(&rig), None);
        assert_eq!(rig.vault().get(KAT_ID).unwrap().unwrap().expose(), RAW);
        // This daemon never puts anything where an older one would read it.
        for refused in [
            vault.put(LEGACY, &Secret::new("x")),
            vault.get(LEGACY).map(drop),
            vault.delete(LEGACY),
        ] {
            assert!(matches!(refused, Err(SecretError::Invalid(_))));
        }
        // A write drops a legacy file that would otherwise read as newer.
        rig.write_raw(LEGACY, RAW);
        vault.put(KAT_ID, &Secret::new("newer")).unwrap();
        assert_eq!(older_daemon_reads(&rig), None);
        assert_eq!(vault.get(KAT_ID).unwrap().unwrap().expose(), "newer");
    }

    #[test]
    fn a_legacy_file_written_after_the_move_or_left_by_a_crash_wins() {
        let rig = Rig::new();
        rig.vault()
            .put(KAT_ID, &Secret::new("sealed-copy"))
            .unwrap();
        // An older daemon (after a downgrade) set the slot again.
        rig.write_raw(LEGACY, RAW);
        assert_eq!(rig.vault().get(KAT_ID).unwrap().unwrap().expose(), RAW);
        assert_eq!(older_daemon_reads(&rig), None);
        // A crash between the sealed write and the delete leaves both; the
        // next read repeats the move.
        rig.write_raw(LEGACY, RAW);
        assert_eq!(rig.vault().get(KAT_ID).unwrap().unwrap().expose(), RAW);
        assert_eq!(older_daemon_reads(&rig), None);
        assert_eq!(rig.vault().get(KAT_ID).unwrap().unwrap().expose(), RAW);
    }

    #[test]
    fn deleting_a_moved_value_leaves_neither_id() {
        let rig = Rig::new();
        rig.vault()
            .put(KAT_ID, &Secret::new("sealed-copy"))
            .unwrap();
        rig.write_raw(LEGACY, RAW);
        // Deletes need no keychain.
        rig.keys.set_unavailable(Some("keychain locked"));
        rig.vault().delete(KAT_ID).unwrap();
        for id in [KAT_ID, LEGACY] {
            assert!(!rig.dir.join(FileVault::filename(id)).exists(), "{id}");
        }
        rig.keys.set_unavailable(None);
        assert!(rig.vault().get(KAT_ID).unwrap().is_none());
    }

    /// Fails `put` while armed, like a full disk mid-migration.
    #[derive(Debug)]
    struct FailingPuts(FileVault, std::sync::atomic::AtomicBool);

    impl Vault for FailingPuts {
        fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
            if self.1.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(SecretError::Unavailable("disk full".into()));
            }
            self.0.put(id, value)
        }
        fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
            self.0.get(id)
        }
        fn delete(&self, id: &str) -> Result<(), SecretError> {
            self.0.delete(id)
        }
    }

    #[test]
    fn an_interrupted_migration_keeps_the_grant_and_finishes_later() {
        let rig = Rig::new();
        rig.write_raw(ID, TOKEN);
        // A crash between the temp write and the rename leaves a sealed temp
        // file and the plaintext original.
        let vault = rig.vault();
        let sealed = seal_record(&vault.record_keys(true).unwrap(), ID, TOKEN).unwrap();
        std::fs::write(rig.dir.join(".tmp-interrupted"), sealed.expose()).unwrap();
        // A failed rewrite still returns the grant and leaves the file as it was.
        let failing = SealedVault::new(
            FailingPuts(
                FileVault::open(&rig.dir).unwrap(),
                std::sync::atomic::AtomicBool::new(true),
            ),
            rig.keys.clone(),
        );
        assert_eq!(failing.get(ID).unwrap().unwrap().expose(), TOKEN);
        assert_eq!(rig.raw(ID), TOKEN);
        failing
            .inner()
            .1
            .store(false, std::sync::atomic::Ordering::Relaxed);
        // The next start (with the key already in the keychain) finishes it.
        assert_eq!(rig.vault().get(ID).unwrap().unwrap().expose(), TOKEN);
        assert!(!rig.grep("plain-access-token-value"));
        assert_eq!(rig.vault().get(ID).unwrap().unwrap().expose(), TOKEN);
    }

    /// Fails writes of the vault header while armed, like a full disk right
    /// after a new slot key was stored.
    #[derive(Debug)]
    struct FailingHeaderPut(FileVault, std::sync::atomic::AtomicBool);

    impl Vault for FailingHeaderPut {
        fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
            if id == HEADER_ID && self.1.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(SecretError::Unavailable("disk full".into()));
            }
            self.0.put(id, value)
        }
        fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
            self.0.get(id)
        }
        fn delete(&self, id: &str) -> Result<(), SecretError> {
            self.0.delete(id)
        }
        fn lost_headers(&self) -> Result<Vec<Secret>, SecretError> {
            self.0.lost_headers()
        }
    }

    /// Returns a stale plaintext value on its first read, as if a write
    /// replaced the file between the migration's read and its rewrite.
    #[derive(Debug)]
    struct StaleFirstRead(FileVault, std::sync::atomic::AtomicBool);

    impl Vault for StaleFirstRead {
        fn put(&self, id: &str, value: &Secret) -> Result<(), SecretError> {
            self.0.put(id, value)
        }
        fn get(&self, id: &str) -> Result<Option<Secret>, SecretError> {
            if self.1.swap(false, std::sync::atomic::Ordering::Relaxed) {
                return Ok(Some(Secret::new(TOKEN)));
            }
            self.0.get(id)
        }
        fn delete(&self, id: &str) -> Result<(), SecretError> {
            self.0.delete(id)
        }
    }

    #[test]
    fn a_migration_never_restores_a_record_replaced_meanwhile() {
        let rig = Rig::new();
        rig.vault()
            .put(ID, &Secret::new(r#"{"access":"newer"}"#))
            .unwrap();
        let newer = rig.raw(ID);
        let vault = SealedVault::new(
            StaleFirstRead(
                FileVault::open(&rig.dir).unwrap(),
                std::sync::atomic::AtomicBool::new(true),
            ),
            rig.keys.clone(),
        );
        assert_eq!(vault.get(ID).unwrap().unwrap().expose(), TOKEN);
        assert_eq!(rig.raw(ID), newer, "the newer record was not overwritten");
        assert_eq!(
            rig.vault().get(ID).unwrap().unwrap().expose(),
            r#"{"access":"newer"}"#
        );
    }

    #[test]
    fn unavailable_key_store_refuses_writes_and_reads_without_touching_files() {
        let rig = Rig::new();
        rig.write_raw(ID, TOKEN);
        rig.write_raw(LEGACY, RAW);
        rig.vault()
            .put("mcp-oauth/sealed", &Secret::new(TOKEN))
            .unwrap();
        rig.vault()
            .put("mcp-value/demo/env/KEY", &Secret::new("static"))
            .unwrap();
        rig.keys.set_unavailable(Some("keychain locked"));
        let vault = rig.vault();
        let refused = |r: Result<_, SecretError>| matches!(r, Err(SecretError::SecureStorage(_)));
        // Static values are sealed too (O15): no keychain, no stored values.
        for id in ["mcp-oauth/new", "mcp-value/new/env/KEY"] {
            assert!(refused(vault.put(id, &Secret::new(TOKEN))), "{id}");
            assert!(refused(vault.writable(id)), "{id}");
            assert!(!rig.dir.join(FileVault::filename(id)).exists(), "{id}");
        }
        for id in [ID, KAT_ID, "mcp-oauth/sealed", "mcp-value/demo/env/KEY"] {
            assert!(refused(vault.get(id).map(drop)), "{id}");
        }
        assert_eq!(rig.raw(ID), TOKEN, "the legacy grant is preserved");
        assert_eq!(rig.raw(LEGACY), RAW, "and the legacy static value");
        // Deletes do not need the keychain.
        vault.delete("mcp-oauth/sealed").unwrap();
        // Recovery needs no restart.
        rig.keys.set_unavailable(None);
        assert_eq!(vault.get(ID).unwrap().unwrap().expose(), TOKEN);
        assert_eq!(vault.get(KAT_ID).unwrap().unwrap().expose(), RAW);
        assert_eq!(
            vault
                .get("mcp-value/demo/env/KEY")
                .unwrap()
                .unwrap()
                .expose(),
            "static"
        );
        assert!(!rig.grep("plain-access-token-value"));
        assert!(!rig.grep("raw-static-credential"));
    }

    #[cfg(unix)]
    #[test]
    fn a_plaintext_temporary_left_before_the_upgrade_is_removed() {
        let rig = Rig::new();
        rig.write_raw(LEGACY, RAW);
        // An older daemon crashed between writing a value and renaming it.
        let temporary = rig.dir.join(".tmp-0123456789abcdef");
        std::fs::write(&temporary, "plain-temporary-credential").unwrap();
        let vault = rig.vault();
        assert!(!temporary.exists());
        assert_eq!(vault.get(KAT_ID).unwrap().unwrap().expose(), RAW);
        assert!(!rig.grep("plain-temporary-credential"));
        assert!(!rig.grep("raw-static-credential"));
    }

    #[test]
    fn plaintext_is_sealed_in_place_only_where_it_was_once_stored() {
        let rig = Rig::new();
        rig.vault().put(ID, &Secret::new(TOKEN)).unwrap();
        let forged = r#"{"access":"forged"}"#;
        for id in [KAT_ID, "canopy/example.com/api-key"] {
            rig.write_raw(id, forged);
            assert!(
                matches!(rig.vault().get(id), Err(SecretError::Invalid(_))),
                "{id}"
            );
            assert_eq!(rig.raw(id), forged, "kept as it was");
        }
        let registration = "mcp-oauth-registration/x";
        rig.write_raw(registration, r#"{"client_secret":"reg"}"#);
        assert_eq!(
            rig.vault().get(registration).unwrap().unwrap().expose(),
            r#"{"client_secret":"reg"}"#
        );
        assert!(rig.raw(registration).starts_with(SEALED_PREFIX));
    }

    #[test]
    fn a_corrupt_header_refuses_legacy_records_with_the_keychain_open() {
        let rig = Rig::new();
        rig.vault().put(ID, &Secret::new(TOKEN)).unwrap();
        let v1 = format!(
            "{SEALED_V1_PREFIX}{}",
            seal(
                &rig.vault().key(false).unwrap(),
                &aad("mcp-oauth/v1"),
                TOKEN.as_bytes()
            )
            .unwrap()
        );
        let legacy = [
            (LEGACY, RAW.to_owned()),
            ("mcp-oauth/plain", TOKEN.to_owned()),
            ("mcp-oauth/v1", v1),
        ];
        for (id, text) in &legacy {
            rig.write_raw(id, text);
        }
        rig.write_raw(HEADER_ID, "fleet-vault-header:v2:corrupt");
        let vault = rig.vault();
        for id in [KAT_ID, "mcp-oauth/plain", "mcp-oauth/v1"] {
            assert!(
                matches!(vault.get(id), Err(SecretError::SecureStorage(_))),
                "{id}"
            );
        }
        for (id, text) in &legacy {
            assert_eq!(&rig.raw(id), text, "{id} kept");
        }
    }

    #[cfg(unix)]
    #[test]
    fn an_unreadable_header_never_lets_legacy_plaintext_skip_the_keychain() {
        use std::os::unix::fs::PermissionsExt as _;
        let rig = Rig::new();
        rig.vault().put(ID, &Secret::new(TOKEN)).unwrap();
        std::fs::set_permissions(
            rig.dir.join(HEADER_ID),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        rig.write_raw(LEGACY, RAW);
        rig.write_raw("mcp-oauth/legacy", TOKEN);
        rig.keys.set_unavailable(Some("keychain locked"));
        let vault = rig.vault();
        for id in [KAT_ID, "mcp-oauth/legacy"] {
            assert!(
                matches!(vault.get(id), Err(SecretError::SecureStorage(_))),
                "{id}"
            );
        }
        assert_eq!(rig.raw(LEGACY), RAW, "kept");
        assert_eq!(rig.raw("mcp-oauth/legacy"), TOKEN, "kept");
    }

    #[test]
    fn an_unavailable_keychain_is_asked_once_per_cool_down() {
        let rig = Rig::new();
        rig.keys.set_unavailable(Some("prompt denied"));
        let vault = SealedVault::new(FileVault::open(&rig.dir).unwrap(), rig.keys.clone());
        for server in ["a", "b", "c"] {
            assert!(vault.writable(&format!("mcp-oauth/{server}")).is_err());
        }
        rig.keys.set_unavailable(None);
        assert!(vault.writable(ID).is_err(), "still cooling down");
        assert_eq!(rig.keys.loads(), 1, "one keychain request for all three");
        let vault = vault.with_retry_after(std::time::Duration::ZERO);
        vault.writable(ID).unwrap();
        assert_eq!(rig.keys.loads(), 2);
    }

    /// Blocks every load until released, like an unanswered macOS prompt.
    #[derive(Debug)]
    struct Prompt {
        keys: MemoryKeyStore,
        answered: std::sync::Mutex<bool>,
        answer: std::sync::Condvar,
    }

    impl KeyStore for Prompt {
        fn load(&self) -> Result<Option<SlotKey>, SecretError> {
            let guard = self.answered.lock().unwrap();
            drop(
                self.answer
                    .wait_while(guard, |answered| !*answered)
                    .unwrap(),
            );
            self.keys.load()
        }
        fn store(&self, key: &SlotKey) -> Result<(), SecretError> {
            self.keys.store(key)
        }
    }

    #[test]
    fn an_unanswered_prompt_does_not_block_and_is_asked_only_once() {
        let rig = Rig::new();
        let prompt = Arc::new(Prompt {
            keys: MemoryKeyStore::default(),
            answered: std::sync::Mutex::new(false),
            answer: std::sync::Condvar::new(),
        });
        let vault = SealedVault::new(FileVault::open(&rig.dir).unwrap(), prompt.clone())
            .with_load_timeout(std::time::Duration::from_millis(50));
        let started = std::time::Instant::now();
        for server in ["a", "b", "c"] {
            assert!(matches!(
                vault.writable(&format!("mcp-oauth/{server}")),
                Err(SecretError::SecureStorage(_))
            ));
        }
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        *prompt.answered.lock().unwrap() = true;
        prompt.answer.notify_all();
        // The answered request is collected, not asked again: one load.
        let vault = vault.with_retry_after(std::time::Duration::ZERO);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while vault.writable(ID).is_err() {
            assert!(
                std::time::Instant::now() < deadline,
                "the answer was never collected"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(prompt.keys.loads(), 1);
        vault.put(ID, &Secret::new(TOKEN)).unwrap();
        assert_eq!(vault.get(ID).unwrap().unwrap().expose(), TOKEN);
    }

    #[test]
    fn a_lost_key_or_newer_format_is_refused_and_never_rewritten() {
        let rig = Rig::new();
        rig.vault().put(ID, &Secret::new(TOKEN)).unwrap();
        let sealed = rig.raw(ID);
        rig.keys.forget();
        assert!(matches!(rig.vault().get(ID), Err(SecretError::Invalid(_))));
        assert_eq!(rig.keys.loads(), 2);
        assert_eq!(rig.raw(ID), sealed);
        rig.write_raw(ID, "fleet-sealed:v3:future");
        assert!(matches!(rig.vault().get(ID), Err(SecretError::Invalid(_))));
        assert_eq!(rig.raw(ID), "fleet-sealed:v3:future");
    }

    #[test]
    fn a_lost_slot_key_starts_a_new_vault_at_the_next_write() {
        const OTHER: &str = "mcp-value/x/env/K";
        let rig = Rig::new();
        rig.vault().put(KAT_ID, &Secret::new(KAT_VALUE)).unwrap();
        let (old_header, old_record) = (rig.raw(HEADER_ID), rig.raw(KAT_ID));
        let original = rig.keys.load().unwrap().unwrap();
        rig.keys.forget();
        // A read reports the lost key and changes nothing.
        assert!(matches!(
            rig.vault().get(KAT_ID),
            Err(SecretError::Invalid(_))
        ));
        assert_eq!(rig.raw(HEADER_ID), old_header);
        // A locked slot is not a lost one: a write is refused and starts nothing.
        rig.keys.set_unavailable(Some("keychain locked"));
        assert!(matches!(
            rig.vault().writable(OTHER),
            Err(SecretError::SecureStorage(_))
        ));
        assert_eq!(rig.raw(HEADER_ID), old_header);
        rig.keys.set_unavailable(None);
        // A write starts a new vault, as a lost key did before the header,
        // even when the first attempt stops after making the new key. The old
        // header is archived first and never deleted.
        let failing = SealedVault::new(
            FailingHeaderPut(
                FileVault::open(&rig.dir).unwrap(),
                std::sync::atomic::AtomicBool::new(true),
            ),
            rig.keys.clone(),
        );
        assert!(failing.put(OTHER, &Secret::new("after")).is_err());
        assert!(rig.keys.load().unwrap().is_some(), "the new key was stored");
        assert_eq!(rig.raw(HEADER_ID), old_header);
        assert_eq!(rig.raw(&lost_header_id(&old_header)), old_header);
        assert!(rig.dir.join(PENDING_HEADER_ID).exists());
        // The next write finishes it, through the pending header the stored
        // key opens; the record under the lost key stays refused and kept.
        rig.vault().put(OTHER, &Secret::new("after")).unwrap();
        assert_ne!(rig.raw(HEADER_ID), old_header);
        assert!(!rig.dir.join(PENDING_HEADER_ID).exists());
        let restarted = rig.vault();
        assert_eq!(restarted.get(OTHER).unwrap().unwrap().expose(), "after");
        assert!(matches!(
            restarted.get(KAT_ID),
            Err(SecretError::Invalid(_))
        ));
        assert_eq!(rig.raw(KAT_ID), old_record);
        // When the original key comes back, its archived header opens and
        // the old records with it.
        let replacement = rig.keys.load().unwrap().unwrap();
        rig.keys.store(&original).unwrap();
        assert_eq!(
            rig.vault().get(KAT_ID).unwrap().unwrap().expose(),
            KAT_VALUE
        );
        rig.keys.store(&replacement).unwrap();
        // A legacy value read after a lost key moves into that new vault.
        rig.keys.forget();
        rig.write_raw(LEGACY, RAW);
        assert_eq!(rig.vault().get(KAT_ID).unwrap().unwrap().expose(), RAW);
        assert_eq!(older_daemon_reads(&rig), None);
        assert_eq!(rig.vault().get(KAT_ID).unwrap().unwrap().expose(), RAW);
    }

    /// Answers "no key" once, then holds the key again: a transient miss.
    #[derive(Debug)]
    struct MissesOnce(Arc<MemoryKeyStore>, std::sync::atomic::AtomicBool);

    impl KeyStore for MissesOnce {
        fn load(&self) -> Result<Option<SlotKey>, SecretError> {
            if !self.1.swap(true, std::sync::atomic::Ordering::Relaxed) {
                return Ok(None);
            }
            self.0.load()
        }
        fn store(&self, key: &SlotKey) -> Result<(), SecretError> {
            self.0.store(key)
        }
    }

    #[test]
    fn a_key_back_on_the_second_read_keeps_the_vault() {
        let rig = Rig::new();
        rig.vault().put(KAT_ID, &Secret::new(KAT_VALUE)).unwrap();
        let header = rig.raw(HEADER_ID);
        let flaky = MissesOnce(rig.keys.clone(), std::sync::atomic::AtomicBool::new(false));
        let vault = SealedVault::new(FileVault::open(&rig.dir).unwrap(), Arc::new(flaky))
            .with_retry_after(std::time::Duration::ZERO);
        vault.put(ID, &Secret::new(TOKEN)).unwrap();
        assert_eq!(rig.raw(HEADER_ID), header, "no new data key was made");
        assert_eq!(vault.get(KAT_ID).unwrap().unwrap().expose(), KAT_VALUE);
        // A foreign key is refused, not given a new vault, even beside an
        // archived copy of the current header (left by a recovery cut short).
        rig.keys.store(&SlotKey(seq(0x80))).unwrap();
        rig.write_raw(&lost_header_id(&header), &header);
        assert!(matches!(
            rig.vault().put(ID, &Secret::new(TOKEN)),
            Err(SecretError::SecureStorage(_))
        ));
        assert_eq!(rig.raw(HEADER_ID), header);
    }

    #[test]
    fn a_key_back_for_an_archived_header_leaves_no_recovery_marker() {
        let rig = Rig::new();
        rig.vault().put(KAT_ID, &Secret::new(KAT_VALUE)).unwrap();
        let original = rig.keys.load().unwrap().unwrap();
        // The key went missing once: the old header is archived, a new one
        // is current.
        rig.keys.forget();
        rig.vault().put(ID, &Secret::new(TOKEN)).unwrap();
        let current = rig.raw(HEADER_ID);
        // The original key comes back, on the second read of a write.
        rig.keys.store(&original).unwrap();
        let flaky = MissesOnce(rig.keys.clone(), std::sync::atomic::AtomicBool::new(false));
        let vault = SealedVault::new(FileVault::open(&rig.dir).unwrap(), Arc::new(flaky))
            .with_retry_after(std::time::Duration::ZERO);
        vault.put("mcp-value/x/env/K", &Secret::new("v")).unwrap();
        assert_eq!(vault.get(KAT_ID).unwrap().unwrap().expose(), KAT_VALUE);
        // A foreign key is refused, not taken for a recovery.
        rig.keys.store(&SlotKey(seq(0x80))).unwrap();
        assert!(matches!(
            rig.vault().put(ID, &Secret::new(TOKEN)),
            Err(SecretError::SecureStorage(_))
        ));
        assert_eq!(rig.raw(HEADER_ID), current);
    }

    #[cfg(unix)]
    #[test]
    fn an_unreadable_archive_never_lets_legacy_plaintext_through() {
        let rig = Rig::new();
        rig.vault().put(ID, &Secret::new(TOKEN)).unwrap();
        let corrupt = "fleet-vault-header:v2:corrupt";
        rig.write_raw(HEADER_ID, corrupt);
        // Not a regular file, so the archive listing skips it and the
        // archived check is the one that meets it.
        let target = rig.dir.join("elsewhere");
        std::fs::write(&target, corrupt).unwrap();
        std::os::unix::fs::symlink(&target, rig.dir.join(lost_header_id(corrupt))).unwrap();
        rig.write_raw(LEGACY, RAW);
        assert!(matches!(
            rig.vault().get(KAT_ID),
            Err(SecretError::SecureStorage(_))
        ));
        assert_eq!(rig.raw(LEGACY), RAW, "kept");
    }

    #[test]
    fn an_ephemeral_key_after_a_restart_starts_a_new_vault() {
        let rig = Rig::new();
        let process = |keys: MemoryKeyStore| {
            SealedVault::new(FileVault::open(&rig.dir).unwrap(), Arc::new(keys))
        };
        // A real vault in the same home, whose header ephemeral mode never
        // touches.
        rig.vault().put(ID, &Secret::new(TOKEN)).unwrap();
        let real = rig.raw(HEADER_ID);
        process(seeded_memory_store())
            .put(KAT_ID, &Secret::new(KAT_VALUE))
            .unwrap();
        let header = rig.raw(EPHEMERAL_HEADER_ID);
        // The next process has its own key: the old records are lost, and
        // reads say so without touching the header; writes work again.
        let restarted = process(seeded_memory_store());
        assert!(matches!(
            restarted.get(KAT_ID),
            Err(SecretError::Invalid(_))
        ));
        assert_eq!(rig.raw(EPHEMERAL_HEADER_ID), header);
        restarted.put(KAT_ID, &Secret::new("again")).unwrap();
        assert_ne!(rig.raw(EPHEMERAL_HEADER_ID), header);
        assert_eq!(restarted.get(KAT_ID).unwrap().unwrap().expose(), "again");
        // Legacy plaintext is served, never moved into a vault that dies
        // with the process.
        rig.write_raw(LEGACY, RAW);
        assert_eq!(restarted.get(KAT_ID).unwrap().unwrap().expose(), RAW);
        assert_eq!(older_daemon_reads(&rig).as_deref(), Some(RAW));
        // The real vault still opens.
        assert_eq!(rig.raw(HEADER_ID), real);
        assert_eq!(rig.vault().get(ID).unwrap().unwrap().expose(), TOKEN);
    }

    #[test]
    fn size_limits_count_plaintext_and_fit_the_file_vault() {
        let rig = Rig::new();
        let vault = rig.vault();
        let big = format!("{{\"a\":\"{}\"}}", "x".repeat(OAUTH_PLAINTEXT_LIMIT - 8));
        assert_eq!(big.len(), OAUTH_PLAINTEXT_LIMIT);
        vault.put(ID, &Secret::new(big.as_str())).unwrap();
        assert_eq!(vault.get(ID).unwrap().unwrap().expose(), big);
        assert!(rig.raw(ID).len() <= sealed_len(OAUTH_PLAINTEXT_LIMIT));
        let over = format!("{big} ");
        assert!(matches!(
            vault.put(ID, &Secret::new(over.as_str())),
            Err(SecretError::Invalid(_))
        ));
        let reg = "x".repeat(MAX_SECRET_BYTES);
        vault
            .put("mcp-oauth-registration/x", &Secret::new(reg.as_str()))
            .unwrap();
    }

    #[test]
    fn keys_encode_as_hex_and_malformed_items_are_unavailable() {
        let key = SlotKey::generate().unwrap();
        assert_eq!(SlotKey::decode(key.encode().as_bytes()).unwrap(), key);
        let hex = key.encode();
        let mut bad_tail = hex.as_bytes().to_vec();
        bad_tail[KEY_LEN * 2 - 1] = b'g';
        for malformed in [
            &b"short"[..],
            &hex.as_bytes()[..KEY_LEN * 2 - 2],
            &[b'0'; KEY_LEN * 2 + 2][..],
            &bad_tail[..],
            hex.to_ascii_uppercase().as_bytes(),
        ] {
            assert!(matches!(
                SlotKey::decode(malformed),
                Err(SecretError::SecureStorage(_))
            ));
        }
        assert_eq!(format!("{key:?}"), "SlotKey(..)");
        let a = OsKeychain::for_vault(Path::new("/a/secrets"));
        assert_ne!(
            a.account(),
            OsKeychain::for_vault(Path::new("/b/secrets")).account()
        );
        assert!(a.account().starts_with("vault-key-"));
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("secrets");
        std::fs::create_dir(&dir).unwrap();
        let dotted = root.path().join("x").join("..").join("secrets");
        std::fs::create_dir(root.path().join("x")).unwrap();
        assert_eq!(
            OsKeychain::for_vault(&dir).account(),
            OsKeychain::for_vault(&dotted).account()
        );
    }

    #[test]
    fn ephemeral_vault_keys_never_use_os_keychain() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("secrets");
        FileVault::open(&dir).unwrap();
        let store = VaultKeys::Ephemeral.store_for(&dir);
        assert!(store.ephemeral());
        let vault = SealedVault::new(FileVault::open(&dir).unwrap(), store);
        vault.put(ID, &Secret::new(TOKEN)).unwrap();
        assert_eq!(vault.get(ID).unwrap().unwrap().expose(), TOKEN);
    }

    #[cfg(windows)]
    #[test]
    fn windows_target_name_and_utf16_encoding_validate_bounds() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("secrets");
        std::fs::create_dir(&dir).unwrap();
        let keychain = OsKeychain::for_vault(&dir);
        let target = windows_cred::target_name(keychain.account());
        assert!(
            target.starts_with("fleet Safe Storage/vault-key-"),
            "{target}"
        );
        let wide = windows_cred::encode_target_wide(&target).unwrap();
        assert_eq!(wide.last().copied(), Some(0));
        let decoded = String::from_utf16(&wide[..wide.len() - 1]).unwrap();
        assert_eq!(decoded, target);

        assert!(matches!(
            windows_cred::encode_target_wide(""),
            Err(SecretError::SecureStorage(_))
        ));
        assert!(matches!(
            windows_cred::encode_target_wide("fleet Safe Storage/vault\0bad"),
            Err(SecretError::SecureStorage(_))
        ));
        let oversized = "a".repeat(32_767);
        assert!(matches!(
            windows_cred::encode_target_wide(&oversized),
            Err(SecretError::SecureStorage(_))
        ));
    }

    #[cfg(windows)]
    #[test]
    fn windows_error_and_blob_mapping_are_value_free() {
        use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_NOT_FOUND};

        assert!(
            windows_cred::map_read_error(ERROR_NOT_FOUND)
                .unwrap()
                .is_none()
        );
        windows_cred::map_delete_error(ERROR_NOT_FOUND).unwrap();

        let err = windows_cred::map_read_error(ERROR_ACCESS_DENIED).unwrap_err();
        let msg = err.to_string();
        assert!(matches!(err, SecretError::SecureStorage(_)));
        assert!(msg.contains("error 5"), "{msg}");

        let key = SlotKey::generate().unwrap();
        let hex = key.encode();
        assert_eq!(windows_cred::decode_blob(hex.as_bytes()).unwrap(), key);

        for bad in [
            b"".as_slice(),
            b"not-a-key".as_slice(),
            &vec![b'a'; windows_cred::max_blob_size() + 1],
        ] {
            let err = windows_cred::decode_blob(bad).unwrap_err();
            let rendered = err.to_string();
            assert!(matches!(err, SecretError::SecureStorage(_)));
            assert!(!rendered.contains("not-a-key"), "{rendered}");
        }
    }

    #[cfg(all(windows, feature = "live"))]
    #[test]
    #[ignore = "requires FLEET_LIVE_TESTS=1 and live Windows Credential Manager"]
    fn windows_credential_manager_round_trips_and_cleans_up() {
        struct CredCleanup(OsKeychain);
        impl Drop for CredCleanup {
            fn drop(&mut self) {
                let _ = self.0.delete();
            }
        }
        if std::env::var("FLEET_LIVE_TESTS").as_deref() != Ok("1") {
            return;
        }

        let suffix = HEXLOWER.encode(&*random::<8>().unwrap());
        let keychain = OsKeychain {
            account: format!("vault-key-test-{}-{suffix}", std::process::id()),
        };
        assert_eq!(keychain.load().unwrap(), None);
        let guard = CredCleanup(keychain);

        let first = SlotKey::generate().unwrap();
        let second = SlotKey::generate().unwrap();
        assert_ne!(first, second);

        guard.0.store(&first).unwrap();
        assert_eq!(guard.0.load().unwrap(), Some(first));

        guard.0.store(&second).unwrap();
        assert_eq!(guard.0.load().unwrap(), Some(second));

        guard.0.delete().unwrap();
        assert_eq!(guard.0.load().unwrap(), None);
        guard.0.delete().unwrap();
    }
}
