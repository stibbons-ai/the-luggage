use std::{
    collections::BTreeMap,
    env, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
};

use axum::http::uri::Authority;
use luggage_domain::{DomainError, EffectStatus, ErrorCode, Retryability, VaultName};
use serde::{Deserialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

const DEFAULT_LISTEN: &str = "127.0.0.1:7414";
const DEFAULT_OLLAMA: &str = "http://127.0.0.1:11434";
const DEFAULT_QDRANT: &str = "http://127.0.0.1:6333";

pub struct ClientConfig {
    pub url: reqwest::Url,
    pub token: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ClientFile {
    url: Option<String>,
    token_file: Option<PathBuf>,
    token_env: Option<String>,
}

impl ClientConfig {
    pub fn load(path: Option<PathBuf>, operation: &'static str) -> Result<Self, DomainError> {
        let file: ClientFile = read_config(path, "client.toml", operation)?;
        let url = file
            .url
            .unwrap_or_else(|| format!("http://{DEFAULT_LISTEN}/mcp"));
        let url = luggage_local_http::loopback_url(&url)
            .ok_or_else(|| config_error(operation, "invalid_loopback_url"))?;
        let token = load_token(
            file.token_file.as_deref(),
            file.token_env.as_deref(),
            operation,
        )?;
        Ok(Self { url, token })
    }
}

pub struct ServerPaths {
    pub roots: Vec<PathBuf>,
    pub token: [u8; 32],
}

pub struct ServerConfig {
    pub listen: SocketAddr,
    pub allowed_hosts: Option<Vec<String>>,
    pub token: String,
    pub server_paths: Option<ServerPaths>,
    pub vault: VaultName,
    pub vault_path: PathBuf,
    pub ollama_url: reqwest::Url,
    pub qdrant_url: reqwest::Url,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerFile {
    listen: Option<SocketAddr>,
    allowed_hosts: Option<Vec<String>>,
    ollama_url: Option<String>,
    qdrant_url: Option<String>,
    token_file: Option<PathBuf>,
    token_env: Option<String>,
    vaults: BTreeMap<String, VaultFile>,
    server_paths: Option<ServerPathsFile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServerPathsFile {
    roots: Vec<PathBuf>,
    token_file: Option<PathBuf>,
    token_env: Option<String>,
}

impl ServerPathsFile {
    fn validate(self, main: &str) -> Result<ServerPaths, DomainError> {
        if self.roots.is_empty() {
            return Err(config_error("serve", "empty_server_path_roots"));
        }
        if self.roots.iter().any(|root| !root.is_absolute()) {
            return Err(config_error("serve", "server_path_root_not_absolute"));
        }
        let token = load_token(
            self.token_file.as_deref(),
            self.token_env.as_deref(),
            "serve",
        )?;
        let token = Sha256::digest(token.as_bytes());
        if bool::from(
            token
                .as_slice()
                .ct_eq(Sha256::digest(main.as_bytes()).as_slice()),
        ) {
            return Err(config_error("serve", "server_path_token_matches_main"));
        }
        Ok(ServerPaths {
            roots: self.roots,
            token: token.into(),
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct VaultFile {
    path: PathBuf,
}

impl ServerConfig {
    pub fn load(path: Option<PathBuf>) -> Result<Self, DomainError> {
        let file: ServerFile = read_config(path, "server.toml", "serve")?;
        Self::validate(file)
    }

    fn validate(file: ServerFile) -> Result<Self, DomainError> {
        if file.vaults.len() != 1 {
            return Err(config_error("serve", "expected_one_vault"));
        }
        let (name, vault) = file.vaults.into_iter().next().expect("one vault");
        let name =
            VaultName::new(name).ok_or_else(|| config_error("serve", "invalid_vault_name"))?;
        if !vault.path.is_absolute() {
            return Err(config_error("serve", "vault_path_not_absolute"));
        }
        if file.allowed_hosts.as_ref().is_some_and(|hosts| {
            hosts.is_empty()
                || hosts.iter().any(|entry| {
                    entry.contains('@')
                        || (entry.parse::<std::net::IpAddr>().is_err()
                            && entry.parse::<Authority>().is_err())
                })
        }) {
            return Err(config_error("serve", "invalid_allowed_hosts"));
        }
        let token = load_token(
            file.token_file.as_deref(),
            file.token_env.as_deref(),
            "serve",
        )?;
        Ok(Self {
            listen: file
                .listen
                .unwrap_or_else(|| DEFAULT_LISTEN.parse().expect("valid default address")),
            allowed_hosts: file.allowed_hosts,
            server_paths: file
                .server_paths
                .map(|paths| paths.validate(&token))
                .transpose()?,
            token,
            vault: name,
            vault_path: vault.path,
            ollama_url: luggage_local_http::loopback_origin(
                file.ollama_url.as_deref().unwrap_or(DEFAULT_OLLAMA),
            )
            .ok_or_else(|| config_error("serve", "invalid_ollama_url"))?,
            qdrant_url: luggage_local_http::loopback_origin(
                file.qdrant_url.as_deref().unwrap_or(DEFAULT_QDRANT),
            )
            .ok_or_else(|| config_error("serve", "invalid_qdrant_url"))?,
        })
    }
}

fn read_config<T: DeserializeOwned>(
    path: Option<PathBuf>,
    name: &str,
    operation: &'static str,
) -> Result<T, DomainError> {
    let path = match path {
        Some(path) => path,
        None => PathBuf::from(
            env::var_os("HOME").ok_or_else(|| config_error(operation, "home_unavailable"))?,
        )
        .join(".config/luggage")
        .join(name),
    };
    let text =
        fs::read_to_string(path).map_err(|_| config_error(operation, "config_unreadable"))?;
    parse_config(&text, operation)
}

fn parse_config<T: DeserializeOwned>(
    text: &str,
    operation: &'static str,
) -> Result<T, DomainError> {
    // TOML diagnostics can include the offending line, including an inline token.
    toml::from_str(text).map_err(|_| config_error(operation, "invalid_config"))
}

fn load_token(
    file: Option<&Path>,
    variable: Option<&str>,
    operation: &'static str,
) -> Result<String, DomainError> {
    let error = |cause| config_error(operation, cause);
    let mut token = match (file, variable) {
        (Some(path), None) if path.is_absolute() => {
            fs::read_to_string(path).map_err(|_| error("token_file_unreadable"))?
        }
        (Some(_), None) => return Err(error("token_path_not_absolute")),
        (None, Some(name)) if !name.is_empty() && !name.contains(['=', '\0']) => {
            env::var(name).map_err(|_| error("token_env_unavailable"))?
        }
        (None, Some(_)) => return Err(error("invalid_token_env")),
        _ => return Err(error("expected_one_token_reference")),
    };
    if token.ends_with('\n') {
        token.pop();
        if token.ends_with('\r') {
            token.pop();
        }
    }
    if token.is_empty() || !token.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(error("invalid_token"));
    }
    Ok(token)
}

fn config_error(operation: &'static str, cause: &'static str) -> DomainError {
    DomainError::new(
        ErrorCode::ConfigurationFailed,
        operation,
        cause,
        Retryability::Permanent,
        EffectStatus::NotApplied,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_and_strict_token_references() {
        let dir = tempfile::tempdir().unwrap();
        let token_path = dir.path().join("token");
        let token_file = format!("token_file = '{}'\n", token_path.display());
        let parse = |fields: &str| {
            parse_config::<ServerFile>(
                &format!("{fields}\n[vaults.work]\npath='/tmp/vault.sqlite'\n"),
                "serve",
            )
            .and_then(ServerConfig::validate)
        };
        fs::write(&token_path, "secret-file-value\r\n").unwrap();
        let config = parse(&token_file).ok().unwrap();
        assert_eq!(config.listen.to_string(), "127.0.0.1:7414");
        assert_eq!(config.ollama_url.as_str(), "http://127.0.0.1:11434/");
        assert_eq!(config.qdrant_url.as_str(), "http://127.0.0.1:6333/");
        assert_eq!(config.token, "secret-file-value");
        let explicit = parse(&format!(
            "{token_file}ollama_url='http://localhost:49152/'\nqdrant_url='http://[::1]:49153/'"
        ))
        .ok()
        .unwrap();
        assert_eq!(explicit.ollama_url.port(), Some(49152));
        assert_eq!(explicit.qdrant_url.port(), Some(49153));
        let client_path = dir.path().join("client.toml");
        fs::write(&client_path, &token_file).unwrap();
        let client = ClientConfig::load(Some(client_path), "job").ok().unwrap();
        assert_eq!(client.url.as_str(), "http://127.0.0.1:7414/mcp");
        let inline = parse("token='never-echo-inline-secret'").err().unwrap();
        assert_eq!(inline.cause, "invalid_config");
        assert_eq!(inline.retryability, Retryability::Permanent);
        assert_eq!(inline.effect, EffectStatus::NotApplied);
        assert!(!inline.to_string().contains("never-echo-inline-secret"));
        for fields in [String::new(), format!("{token_file}token_env='TOKEN'\n")] {
            assert_eq!(
                parse(&fields).err().unwrap().cause,
                "expected_one_token_reference"
            );
        }
        for invalid in ["\n", "é", "contains space", "line\nbreak"] {
            fs::write(&token_path, invalid).unwrap();
            assert_eq!(parse(&token_file).err().unwrap().cause, "invalid_token");
        }
    }

    #[test]
    fn server_paths_require_absolute_roots_and_a_distinct_token() {
        let dir = tempfile::tempdir().unwrap();
        let main = dir.path().join("main");
        let local = dir.path().join("local");
        fs::write(&main, "main-token\n").unwrap();
        fs::write(&local, "local-token\n").unwrap();
        let parse = |roots: &str, token: &Path| {
            parse_config::<ServerFile>(
                &format!(
                    "token_file='{}'\n[vaults.work]\npath='/tmp/vault'\n\
                    [server_paths]\nroots={roots}\ntoken_file='{}'",
                    main.display(),
                    token.display()
                ),
                "serve",
            )
            .and_then(ServerConfig::validate)
        };
        for (roots, token, cause) in [
            ("[]", &local, "empty_server_path_roots"),
            (
                "['private-relative']",
                &local,
                "server_path_root_not_absolute",
            ),
            (
                "['/missing-mount']",
                &main,
                "server_path_token_matches_main",
            ),
        ] {
            let error = parse(roots, token).err().unwrap();
            assert_eq!(error.code, ErrorCode::ConfigurationFailed);
            assert_eq!(error.cause, cause);
        }
        let config = parse("['/missing-mount']", &local).ok().unwrap();
        assert_eq!(
            config.server_paths.unwrap().roots,
            [Path::new("/missing-mount")]
        );
    }

    #[test]
    fn invalid_server_settings_have_safe_causes() {
        let dir = tempfile::tempdir().unwrap();
        let token = dir.path().join("token");
        fs::write(&token, "secret").unwrap();
        let token = format!("token_file='{}'", token.display());
        let vault = "[vaults.work]\npath='/private-vault'";
        let long = "n".repeat(129);
        for (contents, cause) in [
            (
                format!("{token}\n[vaults.work]\npath='private-vault'"),
                "vault_path_not_absolute",
            ),
            (format!("{token}\n[vaults]"), "expected_one_vault"),
            (
                format!("{token}\nollama_url='https://localhost:11434'\n{vault}"),
                "invalid_ollama_url",
            ),
            (
                format!("{token}\nqdrant_url='http://private-remote.example:6333'\n{vault}"),
                "invalid_qdrant_url",
            ),
            (
                format!("{token}\nollama_url='http://localhost:49152/private-path'\n{vault}"),
                "invalid_ollama_url",
            ),
            (
                format!("{token}\nollama_url='http://localhost:49152/?private-query'\n{vault}"),
                "invalid_ollama_url",
            ),
            (
                format!("{token}\nqdrant_url='http://[::1]:49153/private-path'\n{vault}"),
                "invalid_qdrant_url",
            ),
            (
                format!("{token}\nqdrant_url='http://[::1]:49153/?private-query'\n{vault}"),
                "invalid_qdrant_url",
            ),
            (
                format!("{token}\n{vault}\n[vaults.private-other]\npath='/other'"),
                "expected_one_vault",
            ),
            (
                format!("{token}\n[vaults.' ']\npath='/private-vault'"),
                "invalid_vault_name",
            ),
            (
                format!("{token}\n[vaults.\"private-\\n\"]\npath='/private-vault'"),
                "invalid_vault_name",
            ),
            (
                format!("{token}\n[vaults.{long}]\npath='/private-vault'"),
                "invalid_vault_name",
            ),
            (
                format!("{token}\nallowed_hosts=[]\n{vault}"),
                "invalid_allowed_hosts",
            ),
            (
                format!("{token}\nallowed_hosts=['private-user@host']\n{vault}"),
                "invalid_allowed_hosts",
            ),
            (
                format!("{token}\nallowed_hosts=['private-host/path']\n{vault}"),
                "invalid_allowed_hosts",
            ),
            (
                format!("token_file='private-token'\n{vault}"),
                "token_path_not_absolute",
            ),
            (
                format!("token_file='/private-missing/token'\n{vault}"),
                "token_file_unreadable",
            ),
            (format!("token_env=''\n{vault}"), "invalid_token_env"),
            (
                format!("token_env='private-A=B'\n{vault}"),
                "invalid_token_env",
            ),
            (
                format!("token_env='private-unset'\n{vault}"),
                "token_env_unavailable",
            ),
        ] {
            let error = parse_config::<ServerFile>(&contents, "serve")
                .and_then(ServerConfig::validate)
                .err()
                .unwrap();
            assert_eq!(error.cause, cause, "{contents}");
            assert_eq!(error.code, ErrorCode::ConfigurationFailed);
            assert!(!error.to_string().contains("private-"));
        }
        let missing = ServerConfig::load(Some(dir.path().join("missing")));
        assert_eq!(missing.err().unwrap().cause, "config_unreadable");
    }
}
