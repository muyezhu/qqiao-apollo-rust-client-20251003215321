//! Cache for the Apollo client.
//!
//! This module provides configuration caching functionality with event notification support.
//! Event listeners can be registered to be notified whenever configuration changes are detected.

use crate::client_config::ClientConfig;
use async_std::sync::RwLock;
use base64::display::Base64Display;
use cfg_if::cfg_if;
use chrono::Utc;
use hmac::{Hmac, Mac};
use log::{debug, trace};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha1::Sha1;
use std::collections::HashMap;
use std::sync::Arc;
use url::{ParseError, Url};
use wasm_bindgen::prelude::*;

/// Represents the type of change that occurred to a configuration key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[wasm_bindgen]
pub enum ChangeType {
    /// A new configuration key was added.
    Added,
    /// An existing configuration key's value was modified.
    Modified,
    /// A configuration key was deleted.
    Deleted,
}

/// Represents a single change in configuration.
///
/// This struct captures detailed information about what changed in a configuration,
/// including the key name, the type of change (added/modified/deleted), and both
/// the old and new values.
#[wasm_bindgen]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConfigChange {
    key: String,
    change_type: ChangeType,
    old_value: Option<String>,
    new_value: Option<String>,
}

#[wasm_bindgen]
impl ConfigChange {
    /// Returns the key of the configuration that changed.
    #[wasm_bindgen(getter)]
    pub fn key(&self) -> String {
        self.key.clone()
    }

    /// Returns the type of change (Added, Modified, or Deleted).
    #[wasm_bindgen(getter)]
    pub fn change_type(&self) -> ChangeType {
        self.change_type.clone()
    }

    /// Returns the old value of the configuration.
    #[wasm_bindgen(getter)]
    pub fn old_value(&self) -> Option<String> {
        self.old_value.clone()
    }

    /// Returns the new value of the configuration.
    #[wasm_bindgen(getter)]
    pub fn new_value(&self) -> Option<String> {
        self.new_value.clone()
    }
}

cfg_if! {
    if #[cfg(target_arch = "wasm32")] {
        /// Type alias for the event listener function in a WebAssembly environment.
        ///
        /// In WASM, listeners are JavaScript functions that receive an array of ConfigChange objects.
        pub type Listener = js_sys::Function;
    } else {
        /// Type alias for the event listener closure in a native environment.
        ///
        /// In native Rust, listeners are boxed closures that receive a slice of ConfigChange objects.
        /// The closure must be Send + Sync to allow thread-safe sharing across tasks.
        pub type Listener = Box<dyn Fn(&[ConfigChange]) + Send + Sync>;
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Serde error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("Key not found: {0}")]
    KeyNotFound(String),
    #[error("Reqwest error: {0}")]
    Reqwest(#[from] reqwest::Error),
    #[error("Url parse error: {0}")]
    UrlParse(#[from] url::ParseError),
    #[error("Already loading")]
    AlreadyLoading,
    #[error("Already checking cache")]
    AlreadyCheckingCache,
}

/// A cache for a given namespace.
///
/// This cache stores configuration data for a specific namespace and provides
/// event notification capabilities when configurations change.
#[derive(Clone)]
#[wasm_bindgen]
pub struct Cache {
    client_config: ClientConfig,
    namespace: String,
    loading: Arc<RwLock<bool>>,
    checking_cache: Arc<RwLock<bool>>,
    memory_cache: Arc<RwLock<Option<Value>>>,
    /// Registry of event listeners that will be notified when configuration changes occur.
    /// Uses a HashMap with numeric IDs for efficient listener management.
    #[wasm_bindgen(skip)]
    listeners: Arc<RwLock<HashMap<u32, Listener>>>,
    /// Counter for generating unique listener IDs.
    listener_id_counter: Arc<RwLock<u32>>,

    #[cfg(not(target_arch = "wasm32"))]
    file_path: std::path::PathBuf,
}

impl Cache {
    /// Create a new cache.
    ///
    /// # Arguments
    ///
    /// * `client_config` - The configuration for the Apollo client.
    /// * `namespace` - The namespace to get the cache for.
    ///
    /// # Returns
    ///
    /// A new cache for the given namespace.
    pub(crate) fn new(client_config: ClientConfig, namespace: &str) -> Self {
        let mut file_name = namespace.to_string();
        if let Some(ip) = &client_config.ip {
            file_name.push_str(&format!("_{}", ip));
        }
        if let Some(label) = &client_config.label {
            file_name.push_str(&format!("_{}", label));
        }

        cfg_if! {
            if #[cfg(not(target_arch = "wasm32"))] {
                let file_path = client_config
                    .get_cache_dir()
                    .join(format!("{}.cache.json", file_name));
            }
        }

        Self {
            client_config,
            namespace: namespace.to_string(),

            loading: Arc::new(RwLock::new(false)),
            checking_cache: Arc::new(RwLock::new(false)),
            memory_cache: Arc::new(RwLock::new(None)),
            listeners: Arc::new(RwLock::new(HashMap::new())),
            listener_id_counter: Arc::new(RwLock::new(0)),

            #[cfg(not(target_arch = "wasm32"))]
            file_path,
        }
    }

    /// Get a property from the cache.
    ///
    /// # Arguments
    ///
    /// * `key` - The key to get the property for.
    ///
    /// # Returns
    ///
    /// The property for the given key as a string.
    pub async fn get_property<T: std::str::FromStr>(&self, key: &str) -> Option<T> {
        debug!("Getting property for key {}", key);
        let value = self.get_value(key).await.ok()?;

        value.as_str().and_then(|s| s.parse::<T>().ok())
    }

    /// Get a configuration from the cache.
    ///
    /// # Arguments
    ///
    /// * `key` - The key to get the configuration for.
    ///
    /// # Returns
    ///
    /// The configuration for the given key.
    ///
    /// This method attempts to retrieve a configuration value associated with the given `key`.
    /// The process involves several steps:
    ///
    /// 1.  **In-Memory Cache Check**: It first checks an in-memory cache (`self.memory_cache`).
    ///     If the value is found, it's returned immediately. `self.memory_cache` is protected by an `RwLock`
    ///     to allow concurrent reads and exclusive writes.
    ///
    /// 2.  **File-Based Cache Check (non-wasm32 targets only)**: If the value is not in the memory cache
    ///     and the target architecture is not wasm32, it attempts to load the cache from a local file.
    ///     The file path is determined by the `client_config` and namespace. If the file exists, its
    ///     contents are parsed, and the in-memory cache is updated.
    ///
    /// 3.  **Refresh Operation**: If the value is not found in either the in-memory cache or the
    ///     file-based cache (or if on wasm32 where file cache is not used), a `self.refresh()`
    ///     operation is triggered to fetch the latest configuration from the Apollo server.
    ///     The in-memory cache (and file cache on non-wasm32) will be updated by the `refresh` method.
    ///
    /// To prevent multiple concurrent attempts to initialize or check the cache from the file system
    /// or via refresh, this method uses an `RwLock` named `self.checking_cache`.
    /// If another task is already performing this check/initialization, the current task will return
    /// `Err(Error::AlreadyCheckingCache)`. This indicates that a cache lookup or population is
    /// already in progress, and the caller should typically retry shortly.
    async fn get_value(&self, key: &str) -> Result<Value, Error> {
        debug!("Getting value for key {}", key);

        // Check if the cache file exists
        let mut checking_cache = self.checking_cache.write().await;
        if *checking_cache {
            return Err(Error::AlreadyCheckingCache);
        }
        *checking_cache = true;

        // First we check memory cache
        let memory_cache = self.memory_cache.read().await;
        if let Some(value) = memory_cache.as_ref() {
            debug!("Memory cache found, using memory cache for key {}", key);
            if let Some(v) = value.get(key) {
                *checking_cache = false;
                return Ok(v.clone());
            }
        }
        drop(memory_cache);
        debug!("No memory cache found");

        cfg_if! {
            if #[cfg(not(target_arch = "wasm32"))] {
                let file_path = self.file_path.clone();
                if file_path.exists() {
                    trace!("Cache file {} exists, using file cache", file_path.display());
                    let file = match std::fs::File::open(file_path) {
                        Ok(file) => file,
                        Err(e) => {
                            *checking_cache = false;
                            return Err(Error::Io(e));
                        }
                    };
                    let config: Value = serde_json::from_reader(file)?;
                    self.memory_cache.write().await.replace(config.clone());
                } else {
                    trace!("Cache file {} doesn't exist, refreshing cache", file_path.display());
                    match self.refresh().await {
                        Ok(_) => (),
                        Err(e) => {
                            *checking_cache = false;
                            return Err(e);
                        }
                    }
                }
            } else {
                match self.refresh().await {
                    Ok(_) => (),
                    Err(e) => {
                        *checking_cache = false;
                        return Err(e);
                    }
                }
            }
        }

        let memory_cache = self.memory_cache.read().await;
        if let Some(value) = memory_cache.as_ref() {
            if let Some(v) = value.get(key) {
                *checking_cache = false;
                Ok(v.clone())
            } else {
                *checking_cache = false;
                Err(Error::KeyNotFound(key.to_string()))
            }
        } else {
            *checking_cache = false;
            Err(Error::KeyNotFound(key.to_string()))
        }
    }

    /// Refreshes the cache by fetching the latest configuration from the Apollo server.
    ///
    /// This method performs the following steps to update the cache for the current namespace:
    ///
    /// 1.  **Construct URL**: It constructs the request URL for the Apollo configuration service
    ///     based on `client_config` (server address, app ID, cluster) and the current namespace.
    /// 2.  **Add Query Parameters**: If `client_config.ip` or `client_config.label` are set,
    ///     they are added as query parameters (`ip` and `label` respectively) to the request URL.
    ///     This is often used for grayscale release rules.
    /// 3.  **Authentication Headers (if secret is present)**:
    ///     *   If `client_config.secret` is provided, it generates a signature using the `sign` function.
    ///     *   The current `timestamp` (in milliseconds) and an `Authorization` header
    ///         (e.g., `Apollo <app_id>:<signature>`) are added to the HTTP request.
    /// 4.  **Send HTTP GET Request**: It sends an HTTP GET request to the constructed URL.
    /// 5.  **Update Caches**:
    ///     *   On a successful response, the response body (JSON configuration) is parsed.
    ///     *   For non-wasm32 targets, the fetched configuration is written to a local file cache
    ///         (path determined by `client_config.cache_dir` and namespace details).
    ///     *   The in-memory cache (`self.memory_cache`) is updated with the new configuration.
    ///
    /// To prevent multiple concurrent refresh operations for the same cache instance, this method
    /// uses an `RwLock` named `self.loading`. If another task is already refreshing this cache,
    /// the current task will return `Err(Error::AlreadyLoading)`. This indicates that a refresh
    /// is already in progress, and the caller should typically wait for the ongoing refresh to
    /// complete rather than initiating a new one.
    pub(crate) async fn refresh(&self) -> Result<(), Error> {
        let mut loading = self.loading.write().await;
        if *loading {
            return Err(Error::AlreadyLoading);
        }
        *loading = true;

        trace!("Refreshing cache for namespace {}", self.namespace);
        let url = format!(
            "{}/configfiles/json/{}/{}/{}",
            self.client_config.config_server,
            self.client_config.app_id,
            self.client_config.cluster,
            self.namespace
        );

        let mut url = match Url::parse(&url) {
            Ok(u) => u,
            Err(e) => {
                *loading = false;
                return Err(Error::UrlParse(e));
            }
        };
        if let Some(ip) = &self.client_config.ip {
            url.query_pairs_mut().append_pair("ip", ip);
        }
        if let Some(label) = &self.client_config.label {
            url.query_pairs_mut().append_pair("label", label);
        }

        trace!("Url {} for namespace {}", url, self.namespace);

        let mut client = reqwest::Client::new().get(url.as_str());
        if self.client_config.secret.is_some() {
            let timestamp = Utc::now().timestamp_millis();
            let signature = sign(
                timestamp,
                url.as_str(),
                self.client_config.secret.as_ref().unwrap(),
            )?;
            client = client.header("timestamp", timestamp.to_string());
            client = client.header(
                "Authorization",
                format!("Apollo {}:{}", &self.client_config.app_id, signature),
            );
        }

        let response = match client.send().await {
            Ok(r) => r,
            Err(e) => {
                *loading = false;
                return Err(Error::Reqwest(e));
            }
        };

        let body = match response.text().await {
            Ok(b) => b,
            Err(e) => {
                *loading = false;
                return Err(Error::Reqwest(e));
            }
        };

        trace!("Response body {} for namespace {}", body, self.namespace);
        cfg_if! {
            if #[cfg(not(target_arch = "wasm32"))] {
                debug!("writing cache file {}", self.file_path.display());
                 // Create parent directories if they don't exist
                if let Some(parent) = self.file_path.parent() {
                    match std::fs::create_dir_all(parent) {
                        Ok(_) => (),
                        Err(e) => {
                            *loading = false;
                            return Err(Error::Io(e));
                        }
                    }
                }
                match std::fs::write(&self.file_path, body.clone()) {
                    Ok(_) => {
                        trace!("Wrote cache file {} for namespace {}", self.file_path.display(), self.namespace);
                    },
                    Err(e) => {
                        *loading = false;
                        return Err(Error::Io(e));
                    }
                }
            }
        }

        let new_config: Value = match serde_json::from_str(&body) {
            Ok(c) => c,
            Err(e) => {
                *loading = false;
                debug!("error parsing config: {}", e);
                return Err(Error::Serde(e));
            }
        };
        trace!("parsed config: {:?}", new_config);

        // Compute delta between old and new configurations
        let changes = {
            let old_config_opt = self.memory_cache.read().await;
            compute_delta(
                old_config_opt.as_ref().unwrap_or(&Value::Null),
                &new_config,
            )
        };

        // Update the memory cache with new configuration
        self.memory_cache.write().await.replace(new_config);

        // Notify all registered listeners if there are changes
        if !changes.is_empty() {
            let listeners = self.listeners.read().await;
            for listener in listeners.values() {
                cfg_if! {
                    if #[cfg(target_arch = "wasm32")] {
                        use wasm_bindgen::JsValue;
                        // Convert changes to JavaScript value for WASM listeners
                        let changes_js = match JsValue::from_serde(&changes) {
                            Ok(js_val) => js_val,
                            Err(e) => {
                                log::error!("Failed to serialize changes to JsValue: {}", e);
                                continue;
                            }
                        };
                        // Call the JavaScript listener function
                        if let Err(e) = listener.call1(&JsValue::NULL, &changes_js) {
                            log::error!("Failed to call listener: {:?}", e);
                        }
                    } else {
                        // Call native Rust listener closure
                        listener(&changes);
                    }
                }
            }
        }

        trace!("Refreshed cache for namespace {}", self.namespace);
        *loading = false;

        Ok(())
    }

    /// Adds an event listener to the cache.
    ///
    /// This method registers a new event listener that will be called whenever
    /// configuration changes are detected during a refresh operation. The listener
    /// will receive an array of `ConfigChange` objects describing what changed.
    ///
    /// # Arguments
    ///
    /// * `listener` - The listener closure to add.
    ///
    /// # Returns
    ///
    /// The ID of the newly added listener. This ID can be used later to remove
    /// the listener using `remove_listener`.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// // Note: Cache is created via Client::namespace(), not directly
    /// let cache = client.namespace("application").await;
    ///
    /// // Register a listener
    /// let listener_id = cache.add_listener(Box::new(|changes| {
    ///     for change in changes {
    ///         println!("Config changed: {:?}", change);
    ///     }
    /// })).await;
    /// ```
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn add_listener(&self, listener: Listener) -> u32 {
        let mut counter = self.listener_id_counter.write().await;
        let id = *counter;
        *counter += 1;
        self.listeners.write().await.insert(id, listener);
        id
    }

    /// Removes an event listener from the cache.
    ///
    /// This method unregisters a previously added event listener using its ID.
    /// After removal, the listener will no longer be called when configuration changes occur.
    ///
    /// # Arguments
    ///
    /// * `listener_id` - The ID of the listener to remove (returned by `add_listener`).
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// // Note: Cache is created via Client::namespace(), not directly
    /// let listener_id = cache.add_listener(Box::new(|_| {})).await;
    /// // ... later ...
    /// cache.remove_listener(listener_id).await;
    /// ```
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn remove_listener(&self, listener_id: u32) {
        self.listeners.write().await.remove(&listener_id);
    }
}

/// Computes the delta between two configurations.
///
/// This function analyzes the differences between an old and new configuration,
/// identifying which keys were added, modified, or deleted. It returns a vector
/// of `ConfigChange` objects describing each change.
///
/// # Arguments
///
/// * `old_config` - The previous configuration state.
/// * `new_config` - The new configuration state.
///
/// # Returns
///
/// A vector of `ConfigChange` objects, one for each detected change.
pub(crate) fn compute_delta(old_config: &Value, new_config: &Value) -> Vec<ConfigChange> {
    let mut changes = Vec::new();

    let empty_map_for_old = serde_json::Map::new();
    let empty_map_for_new = serde_json::Map::new();

    let old_map = old_config.as_object().unwrap_or(&empty_map_for_old);
    let new_map = new_config.as_object().unwrap_or(&empty_map_for_new);

    // Collect all unique keys from both configurations
    let mut all_keys: std::collections::HashSet<_> = old_map.keys().collect();
    all_keys.extend(new_map.keys());

    for key in all_keys {
        let old_value = old_map
            .get(key)
            .and_then(|v| v.as_str().map(String::from));
        let new_value = new_map
            .get(key)
            .and_then(|v| v.as_str().map(String::from));

        // Determine the type of change and create ConfigChange if values differ
        let (change_type, changed) = match (&old_value, &new_value) {
            (None, Some(_)) => (ChangeType::Added, true),
            (Some(_), None) => (ChangeType::Deleted, true),
            (Some(old), Some(new)) if old != new => (ChangeType::Modified, true),
            _ => (ChangeType::Added, false), // No change, won't be added
        };

        if changed {
            changes.push(ConfigChange {
                key: key.clone(),
                change_type,
                old_value,
                new_value,
            });
        }
    }

    changes
}

#[wasm_bindgen]
impl Cache {
    /// Get a property from the cache as a string.
    ///
    /// # Arguments
    ///
    /// * `key` - The key to get the property for.
    ///
    /// # Returns
    ///
    /// The property for the given key as a string.
    pub async fn get_string(&self, key: &str) -> Option<String> {
        self.get_property::<String>(key).await
    }

    /// Get a property from the cache as an integer.
    ///
    /// # Arguments
    ///
    /// * `key` - The key to get the property for.
    ///
    /// # Returns
    ///
    /// The property for the given key as an integer.
    pub async fn get_int(&self, key: &str) -> Option<i64> {
        self.get_property::<i64>(key).await
    }

    /// Get a property from the cache as a float.
    ///
    /// # Arguments
    ///
    /// * `key` - The key to get the property for.
    ///
    /// # Returns
    ///
    /// The property for the given key as a float.
    pub async fn get_float(&self, key: &str) -> Option<f64> {
        debug!("Getting property for key {}", key);
        let value = self.get_value(key).await.ok()?;

        value.as_str().and_then(|s| s.parse::<f64>().ok())
    }

    /// Get a property from the cache as a boolean.
    ///
    /// # Arguments
    ///
    /// * `key` - The key to get the property for.
    ///
    /// # Returns
    ///
    /// The property for the given key as a boolean.
    pub async fn get_bool(&self, key: &str) -> Option<bool> {
        debug!("Getting property for key {}", key);
        let value = self.get_value(key).await.ok()?;

        value.as_str().and_then(|s| s.parse::<bool>().ok())
    }
}

cfg_if! {
    if #[cfg(target_arch = "wasm32")] {
        #[wasm_bindgen]
        impl Cache {
            /// Adds an event listener to the cache (WASM/JavaScript version).
            ///
            /// This method registers a JavaScript function as an event listener that will be
            /// called whenever configuration changes are detected. The listener function
            /// receives an array of change objects.
            ///
            /// # Arguments
            ///
            /// * `listener` - The JavaScript function to call when changes occur.
            ///
            /// # Returns
            ///
            /// The ID of the newly added listener. Use this ID to remove the listener later.
            ///
            /// # JavaScript Example
            ///
            /// ```javascript
            /// const cache = await client.namespace("application");
            /// const listenerId = await cache.addListener(function(changes) {
            ///     for (const change of changes) {
            ///         console.log(`${change.change_type}: ${change.key}`);
            ///         console.log(`  Old: ${change.old_value}, New: ${change.new_value}`);
            ///     }
            /// });
            /// ```
            #[wasm_bindgen(js_name = addListener)]
            pub async fn add_listener_wasm(&self, listener: Listener) -> u32 {
                let mut counter = self.listener_id_counter.write().await;
                let id = *counter;
                *counter += 1;
                self.listeners.write().await.insert(id, listener);
                id
            }

            /// Removes an event listener from the cache (WASM/JavaScript version).
            ///
            /// This method unregisters a previously added event listener using its ID.
            ///
            /// # Arguments
            ///
            /// * `listener_id` - The ID of the listener to remove.
            ///
            /// # JavaScript Example
            ///
            /// ```javascript
            /// await cache.removeListener(listenerId);
            /// ```
            #[wasm_bindgen(js_name = removeListener)]
            pub async fn remove_listener_wasm(&self, listener_id: u32) {
                self.listeners.write().await.remove(&listener_id);
            }
        }
    }
}

/// Generates a signature for Apollo API authentication using HMAC-SHA1.
///
/// This function takes a timestamp, the request URL (or its path and query), and an Apollo secret key
/// to create a Base64 encoded signature. This signature is typically used in the `Authorization`
/// header when making requests to the Apollo configuration service.
///
/// # Arguments
///
/// * `timestamp` - The current timestamp in milliseconds since the Unix epoch. This is used as part of the message to be signed.
/// * `url` - The URL being requested. This can be a full URL or just the path and query string.
/// * `secret` - The Apollo secret key used for generating the HMAC-SHA1 signature.
///
/// # Returns
///
/// A `Result` which is:
/// * `Ok(String)`: A Base64 encoded string representing the signature.
/// * `Err(Error)`: An error if URL parsing fails.
pub(crate) fn sign(timestamp: i64, url: &str, secret: &str) -> Result<String, Error> {
    let u = match Url::parse(url) {
        Ok(u) => u,
        Err(e) => match e {
            ParseError::RelativeUrlWithoutBase => {
                let base_url = Url::parse("http://localhost:8080").unwrap();
                base_url.join(url).unwrap()
            }
            _ => {
                return Err(Error::UrlParse(e));
            }
        },
    };
    let mut path_and_query = String::from(u.path());
    if let Some(query) = u.query() {
        path_and_query.push_str(&format!("?{}", query));
    }
    let input = format!("{}\n{}", timestamp, path_and_query);
    trace!("input for signing: {}", input);

    type HmacSha1 = Hmac<Sha1>;
    let mut mac = HmacSha1::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(input.as_bytes());
    let result: [u8; 20] = mac.finalize().into_bytes().into();

    // Convert the result to a string using base64
    let code = Base64Display::new(&result, &base64::engine::general_purpose::STANDARD);
    Ok(code.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::setup;
    use std::sync::Mutex;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn test_sign_with_path() {
        let url = "/configs/100004458/default/application?ip=10.0.0.1";
        let secret = "df23df3f59884980844ff3dada30fa97";
        let signature = sign(1576478257344, url, secret).unwrap();
        assert_eq!(signature, "EoKyziXvKqzHgwx+ijDJwgVTDgE=");
    }

    #[test]
    fn test_sign_url() {
        setup();
        let url = "http://localhost:8080/configs/100004458/default/application?ip=10.0.0.1";
        let secret = "df23df3f59884980844ff3dada30fa97";
        let signature = sign(1576478257344, url, secret).unwrap();
        assert_eq!(signature, "EoKyziXvKqzHgwx+ijDJwgVTDgE=");
    }

    #[test]
    fn test_compute_delta_added_keys() {
        setup();
        let old_config = serde_json::json!({ "a": "1" });
        let new_config = serde_json::json!({ "a": "1", "b": "2" });

        let changes = compute_delta(&old_config, &new_config);

        assert_eq!(changes.len(), 1);
        assert!(changes.contains(&ConfigChange {
            key: "b".to_string(),
            change_type: ChangeType::Added,
            old_value: None,
            new_value: Some("2".to_string()),
        }));
    }

    #[test]
    fn test_compute_delta_modified_keys() {
        setup();
        let old_config = serde_json::json!({ "a": "1", "b": "2" });
        let new_config = serde_json::json!({ "a": "1_new", "b": "2" });

        let changes = compute_delta(&old_config, &new_config);

        assert_eq!(changes.len(), 1);
        assert!(changes.contains(&ConfigChange {
            key: "a".to_string(),
            change_type: ChangeType::Modified,
            old_value: Some("1".to_string()),
            new_value: Some("1_new".to_string()),
        }));
    }

    #[test]
    fn test_compute_delta_deleted_keys() {
        setup();
        let old_config = serde_json::json!({ "a": "1", "b": "2" });
        let new_config = serde_json::json!({ "a": "1" });

        let changes = compute_delta(&old_config, &new_config);

        assert_eq!(changes.len(), 1);
        assert!(changes.contains(&ConfigChange {
            key: "b".to_string(),
            change_type: ChangeType::Deleted,
            old_value: Some("2".to_string()),
            new_value: None,
        }));
    }

    #[test]
    fn test_compute_delta_mixed_changes() {
        setup();
        let old_config = serde_json::json!({ "a": "1", "b": "2" });
        let new_config = serde_json::json!({ "b": "2_new", "c": "3" });

        let changes = compute_delta(&old_config, &new_config);

        assert_eq!(changes.len(), 3);
        assert!(changes.contains(&ConfigChange {
            key: "a".to_string(),
            change_type: ChangeType::Deleted,
            old_value: Some("1".to_string()),
            new_value: None,
        }));
        assert!(changes.contains(&ConfigChange {
            key: "b".to_string(),
            change_type: ChangeType::Modified,
            old_value: Some("2".to_string()),
            new_value: Some("2_new".to_string()),
        }));
        assert!(changes.contains(&ConfigChange {
            key: "c".to_string(),
            change_type: ChangeType::Added,
            old_value: None,
            new_value: Some("3".to_string()),
        }));
    }

    #[test]
    fn test_compute_delta_no_changes() {
        setup();
        let config = serde_json::json!({ "a": "1", "b": "2" });

        let changes = compute_delta(&config, &config);

        assert_eq!(changes.len(), 0);
    }

    #[tokio::test]
    #[cfg(not(target_arch = "wasm32"))]
    async fn test_event_notification_with_changes() {
        setup();

        let server = MockServer::start().await;
        server.reset().await;
        let client_config = ClientConfig {
            config_server: server.uri(),
            app_id: "test_app".to_string(),
            cluster: "default".to_string(),
            cache_dir: Some("/tmp/apollo-test".to_string()),
            ..Default::default()
        };

        let cache = Cache::new(client_config.clone(), "application");
        let changes_received = Arc::new(Mutex::new(Vec::new()));
        let changes_clone = changes_received.clone();

        // Register an event listener
        cache
            .add_listener(Box::new(move |changes| {
                let mut guard = changes_clone.lock().unwrap();
                guard.append(&mut changes.to_vec());
            }))
            .await;

        // Initial configuration
        let initial_config = serde_json::json!({
            "key1": "value1",
            "key2": "value2"
        });
        Mock::given(method("GET"))
            .and(path("/configfiles/json/test_app/default/application"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&initial_config))
            .mount(&server)
            .await;

        cache.refresh().await.unwrap();

        // Verify initial changes were detected (both keys added)
        {
            let changes = changes_received.lock().unwrap();
            assert_eq!(changes.len(), 2);
            assert!(changes.iter().any(|c| c.key == "key1" && c.change_type == ChangeType::Added));
            assert!(changes.iter().any(|c| c.key == "key2" && c.change_type == ChangeType::Added));
        }

        // Update configuration
        let updated_config = serde_json::json!({
            "key1": "value1_updated",
            "key3": "value3"
        });

        server.reset().await;
        Mock::given(method("GET"))
            .and(path("/configfiles/json/test_app/default/application"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&updated_config))
            .mount(&server)
            .await;

        cache.refresh().await.unwrap();

        // Verify updated changes: key1 modified, key2 deleted, key3 added
        let changes = changes_received.lock().unwrap();
        assert_eq!(changes.len(), 5); // 2 from initial + 3 from update
        assert!(changes.iter().any(|c| c.key == "key1" 
            && c.change_type == ChangeType::Modified 
            && c.old_value == Some("value1".to_string())
            && c.new_value == Some("value1_updated".to_string())));
        assert!(changes.iter().any(|c| c.key == "key2" && c.change_type == ChangeType::Deleted));
        assert!(changes.iter().any(|c| c.key == "key3" && c.change_type == ChangeType::Added));
    }

    #[tokio::test]
    #[cfg(not(target_arch = "wasm32"))]
    async fn test_multiple_listeners() {
        setup();

        let server = MockServer::start().await;
        let client_config = ClientConfig {
            config_server: server.uri(),
            app_id: "test_app".to_string(),
            cluster: "default".to_string(),
            cache_dir: Some("/tmp/apollo-test".to_string()),
            ..Default::default()
        };

        let cache = Cache::new(client_config, "application");
        
        let counter1 = Arc::new(Mutex::new(0));
        let counter2 = Arc::new(Mutex::new(0));
        
        let c1 = counter1.clone();
        let c2 = counter2.clone();

        // Register two listeners
        cache.add_listener(Box::new(move |_changes| {
            *c1.lock().unwrap() += 1;
        })).await;

        cache.add_listener(Box::new(move |_changes| {
            *c2.lock().unwrap() += 1;
        })).await;

        let config = serde_json::json!({ "key": "value" });
        Mock::given(method("GET"))
            .and(path("/configfiles/json/test_app/default/application"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&config))
            .mount(&server)
            .await;

        cache.refresh().await.unwrap();

        // Both listeners should have been called
        assert_eq!(*counter1.lock().unwrap(), 1);
        assert_eq!(*counter2.lock().unwrap(), 1);
    }

    #[tokio::test]
    #[cfg(not(target_arch = "wasm32"))]
    async fn test_remove_listener() {
        setup();

        let server = MockServer::start().await;
        let client_config = ClientConfig {
            config_server: server.uri(),
            app_id: "test_app".to_string(),
            cluster: "default".to_string(),
            cache_dir: Some("/tmp/apollo-test".to_string()),
            ..Default::default()
        };

        let cache = Cache::new(client_config, "application");
        
        let counter = Arc::new(Mutex::new(0));
        let c = counter.clone();

        // Register a listener
        let listener_id = cache.add_listener(Box::new(move |_changes| {
            *c.lock().unwrap() += 1;
        })).await;

        let config = serde_json::json!({ "key": "value" });
        Mock::given(method("GET"))
            .and(path("/configfiles/json/test_app/default/application"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&config))
            .mount(&server)
            .await;

        cache.refresh().await.unwrap();
        assert_eq!(*counter.lock().unwrap(), 1);

        // Remove the listener
        cache.remove_listener(listener_id).await;

        // Refresh again with different config
        server.reset().await;
        let config2 = serde_json::json!({ "key": "value2" });
        Mock::given(method("GET"))
            .and(path("/configfiles/json/test_app/default/application"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&config2))
            .mount(&server)
            .await;

        cache.refresh().await.unwrap();

        // Counter should still be 1 (listener was removed)
        assert_eq!(*counter.lock().unwrap(), 1);
    }

    #[tokio::test]
    #[cfg(not(target_arch = "wasm32"))]
    async fn test_no_notification_when_no_changes() {
        setup();

        let server = MockServer::start().await;
        let client_config = ClientConfig {
            config_server: server.uri(),
            app_id: "test_app".to_string(),
            cluster: "default".to_string(),
            cache_dir: Some("/tmp/apollo-test".to_string()),
            ..Default::default()
        };

        let cache = Cache::new(client_config, "application");
        
        let counter = Arc::new(Mutex::new(0));
        let c = counter.clone();

        cache.add_listener(Box::new(move |changes| {
            if !changes.is_empty() {
                *c.lock().unwrap() += 1;
            }
        })).await;

        let config = serde_json::json!({ "key": "value" });
        Mock::given(method("GET"))
            .and(path("/configfiles/json/test_app/default/application"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&config))
            .mount(&server)
            .await;

        // First refresh - should notify (key added)
        cache.refresh().await.unwrap();
        assert_eq!(*counter.lock().unwrap(), 1);

        // Second refresh with same config - should NOT notify
        cache.refresh().await.unwrap();
        assert_eq!(*counter.lock().unwrap(), 1);
    }

    #[cfg(target_arch = "wasm32")]
    #[wasm_bindgen_test::wasm_bindgen_test]
    fn test_compute_delta_wasm() {
        setup();
        let old_config = serde_json::json!({ "a": "1", "b": "2" });
        let new_config = serde_json::json!({ "b": "2_new", "c": "3" });

        let changes = compute_delta(&old_config, &new_config);

        assert_eq!(changes.len(), 3);
        assert!(changes.iter().any(|c| c.key == "a" && c.change_type == ChangeType::Deleted));
        assert!(changes.iter().any(|c| c.key == "b" && c.change_type == ChangeType::Modified));
        assert!(changes.iter().any(|c| c.key == "c" && c.change_type == ChangeType::Added));
    }
}
