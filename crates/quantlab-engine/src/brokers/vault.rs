use anyhow::{anyhow, bail, Result};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::fmt;

pub const KEYRING_SERVICE_NAME: &str = "quantlab-broker";

/// Opaque metadata describing a broker/alert credential profile stored in SQLite.
/// Strictly contains NO plaintext secrets — actual keys/secrets live exclusively in `SecretVault`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CredentialProfileMeta {
    pub id: String,
    pub label: String,
    pub provider: String,
    pub is_testnet: bool,
    #[serde(default)]
    pub account_hint: String,
    pub has_api_key: bool,
    pub has_api_secret: bool,
    pub has_passphrase: bool,
    pub updated_at: String,
}

/// In-memory broker credentials resolved at session deploy time from `SecretVault`.
/// `Debug` strictly redacts every secret field to prevent accidental leakage into logs.
#[derive(Clone, Default)]
pub struct BrokerCredentials {
    pub api_key: String,
    pub api_secret: String,
    pub passphrase: Option<String>,
}

impl fmt::Debug for BrokerCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrokerCredentials")
            .field(
                "api_key",
                &if self.api_key.is_empty() {
                    "<empty>"
                } else {
                    "[REDACTED]"
                },
            )
            .field(
                "api_secret",
                &if self.api_secret.is_empty() {
                    "<empty>"
                } else {
                    "[REDACTED]"
                },
            )
            .field(
                "passphrase",
                &match &self.passphrase {
                    Some(p) if !p.is_empty() => "[REDACTED]",
                    _ => "<none>",
                },
            )
            .finish()
    }
}

/// Validates opaque profile IDs before constructing keyring slot keys.
pub fn validate_profile_id(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        bail!("Credential profile id must be 1..=64 characters");
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    {
        bail!("Credential profile id may only contain ASCII letters, digits, '-', '_', '.'");
    }
    Ok(trimmed.to_string())
}

fn slot_key(profile_id: &str, field: &str) -> Result<String> {
    let clean_id = validate_profile_id(profile_id)?;
    let clean_field = validate_profile_id(field)?;
    Ok(format!("{clean_id}:{clean_field}"))
}

/// Abstract secret storage backend (production OS Keyring + deterministic in-memory test vault).
pub trait SecretVault: Send + Sync {
    fn set_secret(&self, profile_id: &str, field: &str, value: &str) -> Result<()>;
    fn get_secret(&self, profile_id: &str, field: &str) -> Result<Option<String>>;
    fn delete_secret(&self, profile_id: &str, field: &str) -> Result<()>;

    fn store_broker_credentials(&self, profile_id: &str, creds: &BrokerCredentials) -> Result<()> {
        if !creds.api_key.trim().is_empty() {
            self.set_secret(profile_id, "api_key", creds.api_key.trim())?;
        }
        if !creds.api_secret.trim().is_empty() {
            self.set_secret(profile_id, "api_secret", creds.api_secret.trim())?;
        }
        if let Some(pp) = creds
            .passphrase
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.set_secret(profile_id, "passphrase", pp)?;
        }
        Ok(())
    }

    fn load_broker_credentials(&self, profile_id: &str) -> Result<BrokerCredentials> {
        let api_key = self
            .get_secret(profile_id, "api_key")?
            .ok_or_else(|| anyhow!("Missing api_key in secret vault for profile '{profile_id}'"))?;
        let api_secret = self.get_secret(profile_id, "api_secret")?.ok_or_else(|| {
            anyhow!("Missing api_secret in secret vault for profile '{profile_id}'")
        })?;
        let passphrase = self.get_secret(profile_id, "passphrase")?;
        Ok(BrokerCredentials {
            api_key,
            api_secret,
            passphrase,
        })
    }

    fn delete_profile_secrets(&self, profile_id: &str) -> Result<()> {
        let _ = self.delete_secret(profile_id, "api_key");
        let _ = self.delete_secret(profile_id, "api_secret");
        let _ = self.delete_secret(profile_id, "passphrase");
        let _ = self.delete_secret(profile_id, "webhook_url");
        let _ = self.delete_secret(profile_id, "bot_token");
        Ok(())
    }
}

/// Production OS Keyring backend using:
/// - Windows Credential Manager
/// - macOS Keychain
/// - Linux Kernel Keyring (`linux-native`)
///
/// Never writes secrets to SQLite, TOML, or JSON files on disk.
#[derive(Default)]
pub struct OsKeyringVault {
    service: &'static str,
}

impl OsKeyringVault {
    pub fn new() -> Self {
        Self {
            service: KEYRING_SERVICE_NAME,
        }
    }
}

impl SecretVault for OsKeyringVault {
    fn set_secret(&self, profile_id: &str, field: &str, value: &str) -> Result<()> {
        let key = slot_key(profile_id, field)?;
        let entry = keyring::Entry::new(self.service, &key)
            .map_err(|e| anyhow!("OS Keyring entry init failed for '{key}': {e}"))?;
        entry
            .set_password(value)
            .map_err(|e| anyhow!("OS Keyring write failed for '{key}': {e}"))?;
        Ok(())
    }

    fn get_secret(&self, profile_id: &str, field: &str) -> Result<Option<String>> {
        let key = slot_key(profile_id, field)?;
        let entry = keyring::Entry::new(self.service, &key)
            .map_err(|e| anyhow!("OS Keyring entry init failed for '{key}': {e}"))?;
        match entry.get_password() {
            Ok(pw) => Ok(Some(pw)),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(e) => Err(anyhow!("OS Keyring read failed for '{key}': {e}")),
        }
    }

    fn delete_secret(&self, profile_id: &str, field: &str) -> Result<()> {
        let key = slot_key(profile_id, field)?;
        let entry = keyring::Entry::new(self.service, &key)
            .map_err(|e| anyhow!("OS Keyring entry init failed for '{key}': {e}"))?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(e) => Err(anyhow!("OS Keyring delete failed for '{key}': {e}")),
        }
    }
}

/// Deterministic in-memory `SecretVault` for unit/E2E testing without mutating host OS keyrings.
#[derive(Default)]
pub struct InMemoryVault {
    entries: DashMap<String, String>,
}

impl InMemoryVault {
    pub fn new() -> Self {
        Self::default()
    }
}

impl SecretVault for InMemoryVault {
    fn set_secret(&self, profile_id: &str, field: &str, value: &str) -> Result<()> {
        let key = slot_key(profile_id, field)?;
        self.entries.insert(key, value.to_string());
        Ok(())
    }

    fn get_secret(&self, profile_id: &str, field: &str) -> Result<Option<String>> {
        let key = slot_key(profile_id, field)?;
        Ok(self.entries.get(&key).map(|v| v.clone()))
    }

    fn delete_secret(&self, profile_id: &str, field: &str) -> Result<()> {
        let key = slot_key(profile_id, field)?;
        self.entries.remove(&key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vault_isolates_profiles_redacts_debug_and_rejects_bad_ids() {
        let vault = InMemoryVault::new();
        let creds = BrokerCredentials {
            api_key: "super-secret-api-key".into(),
            api_secret: "super-secret-hmac-secret".into(),
            passphrase: Some("ultra-secret-pass".into()),
        };
        let dbg = format!("{creds:?}");
        assert!(!dbg.contains("super-secret-api-key"));
        assert!(!dbg.contains("super-secret-hmac-secret"));
        assert!(!dbg.contains("ultra-secret-pass"));
        assert!(dbg.contains("[REDACTED]"));

        vault
            .store_broker_credentials("binance-test-1", &creds)
            .unwrap();
        let loaded = vault.load_broker_credentials("binance-test-1").unwrap();
        assert_eq!(loaded.api_key, "super-secret-api-key");
        assert_eq!(loaded.api_secret, "super-secret-hmac-secret");
        assert_eq!(loaded.passphrase.as_deref(), Some("ultra-secret-pass"));

        assert!(vault.store_broker_credentials("../bad", &creds).is_err());
        assert!(vault.store_broker_credentials("a:b", &creds).is_err());

        vault.delete_profile_secrets("binance-test-1").unwrap();
        assert!(vault.load_broker_credentials("binance-test-1").is_err());
    }
}
