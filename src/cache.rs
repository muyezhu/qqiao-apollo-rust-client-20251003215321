//! Cache for the Apollo client.

use crate::client_config::ClientConfig;
use async_std::sync::RwLock;
use base64::display::Base64Display;
use cfg_if::cfg_if;
use chrono::Utc;
use hmac::{Hmac, Mac};
use log::{debug, trace};
use serde_json::Value;
use sha1::Sha1;
use std::collections::HashMap;
use std::sync::Arc;
use url::{ParseError, Url};
use wasm_bindgen::prelude::*;

cfg_if! {
    if #[cfg(target_arch = "wasm32")] {
        use js_sys;
    }
}

/// Represents the type of change that occurred to a configuration key.
#[derive(Debug, Clone, PartialEq)]
pub enum ChangeType {
    /// A new key was added.
    Added,
    /// An existing key was modified.
    Modified,
    /// An existing key was deleted.
    Deleted,
}

/// Represents a single configuration change.
#[derive(Debug, Clone)]
pub struct ConfigChange {
    /// The configuration key that changed.
    pub key: String,
    /// The type of change that occurred.
    pub change_type: ChangeType,
    /// The old value (None for Added changes).
    pub old_value: Option<String>,
    /// The new value (None for Deleted changes).
    pub new_value: Option<String>,
}

/// Represents a collection of configuration changes for a namespace.
#[derive(Debug, Clone)]
pub struct ConfigDelta {
    /// The namespace that was updated.
    pub namespace: String,
    /// The list of changes that occurred.
    pub changes: Vec<ConfigChange>,
}

cfg_if! {
    if #[cfg(target_arch = "wasm32")] {
        /// Event listener function type for WASM targets.
        /// 
        /// This is a JavaScript function that will be called when configuration changes occur.
        /// The function receives a ConfigDelta object containing the changes.
        pub type EventListener = js_sys::Function;
    } else {
        use std::future::Future;
        use std::pin::Pin;
        
        /// Event listener function type for native Rust targets.
        /// 
        /// This is a boxed async closure that receives a ConfigDelta and can perform
        /// asynchronous operations in response to configuration changes.
        pub type EventListenerFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
        pub type EventListener = Box<dyn Fn(ConfigDelta) -> EventListenerFuture + Send + Sync>;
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
#[derive(Clone)]
#[wasm_bindgen]
pub struct Cache {
    client_config: ClientConfig,
    namespace: String,
    loading: Arc<RwLock<bool>>,
    checking_cache: Arc<RwLock<bool>>,
    memory_cache: Arc<RwLock<Option<Value>>>,
    /// Registry of event listeners that will be notified when configuration changes occur.
    event_listeners: Arc<RwLock<Vec<Arc<EventListener>>>>,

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
    pub fn new(client_config: ClientConfig, namespace: &str) -> Self {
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
            event_listeners: Arc::new(RwLock::new(Vec::new())),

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

        let config: Value = match serde_json::from_str(&body) {
            Ok(c) => c,
            Err(e) => {
                *loading = false;
                debug!("error parsing config: {}", e);
                return Err(Error::Serde(e));
            }
        };
        trace!("parsed config: {:?}", config);

        // Calculate delta before updating the cache
        let old_config = {
            let memory_cache = self.memory_cache.read().await;
            memory_cache.as_ref().cloned()
        };

        let delta = self.calculate_delta(old_config.as_ref(), &config);
        
        // Update the memory cache
        self.memory_cache.write().await.replace(config);

        // Notify listeners if there are any changes
        if !delta.changes.is_empty() {
            debug!("Configuration changes detected in namespace {}: {} changes", 
                   self.namespace, delta.changes.len());
            self.notify_listeners(delta).await;
        } else {
            trace!("No configuration changes detected in namespace {}", self.namespace);
        }

        trace!("Refreshed cache for namespace {}", self.namespace);
        *loading = false;

        Ok(())
    }

    /// Adds an event listener that will be called when configuration changes occur.
    ///
    /// Event listeners are functions or closures that receive a `ConfigDelta` containing
    /// information about what configuration keys changed, their old and new values,
    /// and the type of change (added, modified, or deleted).
    ///
    /// # Arguments
    ///
    /// * `listener` - The event listener function to add to the registry.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// use apollo_rust_client::cache::{Cache, ChangeType, EventListener, EventListenerFuture};
    /// use apollo_rust_client::client_config::ClientConfig;
    /// use std::pin::Pin;
    /// use std::future::Future;
    /// 
    /// # async fn example() {
    /// let config = ClientConfig {
    ///     app_id: "test".to_string(),
    ///     cluster: "default".to_string(),
    ///     config_server: "http://localhost:8080".to_string(),
    ///     label: None,
    ///     secret: None,
    ///     cache_dir: None,
    ///     ip: None,
    /// };
    /// let cache = Cache::new(config, "application");
    /// 
    /// // Add a listener that logs configuration changes
    /// let listener: EventListener = Box::new(|delta| {
    ///     Box::pin(async move {
    ///         println!("Configuration changed in namespace: {}", delta.namespace);
    ///         for change in delta.changes {
    ///             println!("  {} key '{}': {:?} -> {:?}", 
    ///                 match change.change_type {
    ///                     ChangeType::Added => "Added",
    ///                     ChangeType::Modified => "Modified", 
    ///                     ChangeType::Deleted => "Deleted",
    ///                 },
    ///                 change.key,
    ///                 change.old_value,
    ///                 change.new_value
    ///             );
    ///         }
    ///     }) as EventListenerFuture
    /// });
    /// cache.add_event_listener(listener).await;
    /// # }
    /// ```
    pub async fn add_event_listener(&self, listener: EventListener) {
        let mut listeners = self.event_listeners.write().await;
        listeners.push(Arc::new(listener));
    }

    /// Removes all event listeners from the registry.
    ///
    /// This method clears all registered event listeners. After calling this method,
    /// no notifications will be sent when configuration changes occur until new
    /// listeners are added.
    pub async fn clear_event_listeners(&self) {
        let mut listeners = self.event_listeners.write().await;
        listeners.clear();
    }

    /// Returns the number of currently registered event listeners.
    ///
    /// # Returns
    ///
    /// The count of registered event listeners.
    pub async fn event_listener_count(&self) -> usize {
        let listeners = self.event_listeners.read().await;
        listeners.len()
    }

    /// Calculates the delta between two configuration values.
    ///
    /// This method compares the old and new configuration objects and identifies
    /// what keys were added, modified, or deleted. It returns a `ConfigDelta`
    /// containing all the changes.
    ///
    /// # Arguments
    ///
    /// * `old_config` - The previous configuration state (None if this is the first load).
    /// * `new_config` - The new configuration state.
    ///
    /// # Returns
    ///
    /// A `ConfigDelta` containing all the changes between the old and new configurations.
    fn calculate_delta(&self, old_config: Option<&Value>, new_config: &Value) -> ConfigDelta {
        let mut changes = Vec::new();

        // Convert configurations to flat string maps for easier comparison
        let old_map = old_config.map(|config| self.flatten_config(config)).unwrap_or_default();
        let new_map = self.flatten_config(new_config);

        // Find added and modified keys
        for (key, new_value) in &new_map {
            match old_map.get(key) {
                Some(old_value) if old_value != new_value => {
                    // Key was modified
                    changes.push(ConfigChange {
                        key: key.clone(),
                        change_type: ChangeType::Modified,
                        old_value: Some(old_value.clone()),
                        new_value: Some(new_value.clone()),
                    });
                }
                None => {
                    // Key was added
                    changes.push(ConfigChange {
                        key: key.clone(),
                        change_type: ChangeType::Added,
                        old_value: None,
                        new_value: Some(new_value.clone()),
                    });
                }
                _ => {
                    // Key exists and is unchanged, do nothing
                }
            }
        }

        // Find deleted keys
        for (key, old_value) in &old_map {
            if !new_map.contains_key(key) {
                changes.push(ConfigChange {
                    key: key.clone(),
                    change_type: ChangeType::Deleted,
                    old_value: Some(old_value.clone()),
                    new_value: None,
                });
            }
        }

        ConfigDelta {
            namespace: self.namespace.clone(),
            changes,
        }
    }

    /// Flattens a nested JSON configuration into a flat key-value map.
    ///
    /// This method converts a potentially nested JSON object into a flat HashMap
    /// where nested keys are represented using dot notation (e.g., "parent.child").
    ///
    /// # Arguments
    ///
    /// * `config` - The JSON configuration to flatten.
    ///
    /// # Returns
    ///
    /// A HashMap with flattened key-value pairs where all values are strings.
    fn flatten_config(&self, config: &Value) -> HashMap<String, String> {
        let mut result = HashMap::new();
        self.flatten_config_recursive(config, String::new(), &mut result);
        result
    }

    /// Recursively flattens a JSON value into a flat key-value map.
    ///
    /// This is a helper method for `flatten_config` that handles the recursive
    /// traversal of nested JSON objects and arrays.
    ///
    /// # Arguments
    ///
    /// * `value` - The JSON value to flatten.
    /// * `prefix` - The current key prefix for nested values.
    /// * `result` - The HashMap to store the flattened key-value pairs.
    fn flatten_config_recursive(&self, value: &Value, prefix: String, result: &mut HashMap<String, String>) {
        match value {
            Value::Object(obj) => {
                for (key, val) in obj {
                    let new_key = if prefix.is_empty() {
                        key.clone()
                    } else {
                        format!("{}.{}", prefix, key)
                    };
                    self.flatten_config_recursive(val, new_key, result);
                }
            }
            Value::Array(arr) => {
                for (index, val) in arr.iter().enumerate() {
                    let new_key = format!("{}[{}]", prefix, index);
                    self.flatten_config_recursive(val, new_key, result);
                }
            }
            _ => {
                let value_str = match value {
                    Value::String(s) => s.clone(),
                    Value::Number(n) => n.to_string(),
                    Value::Bool(b) => b.to_string(),
                    Value::Null => "null".to_string(),
                    _ => value.to_string(),
                };
                result.insert(prefix, value_str);
            }
        }
    }

    /// Notifies all registered event listeners about configuration changes.
    ///
    /// This method is called internally when configuration changes are detected.
    /// It iterates through all registered event listeners and calls them with
    /// the provided delta information.
    ///
    /// # Arguments
    ///
    /// * `delta` - The configuration changes to notify listeners about.
    async fn notify_listeners(&self, delta: ConfigDelta) {
        let listeners = self.event_listeners.read().await;
        
        if listeners.is_empty() {
            trace!("No event listeners registered for namespace {}", self.namespace);
            return;
        }

        debug!("Notifying {} event listeners about changes in namespace {}", 
               listeners.len(), self.namespace);

        cfg_if! {
            if #[cfg(target_arch = "wasm32")] {
                // For WASM, we need to convert the delta to a JavaScript object
                // and call the JavaScript function
                for listener in listeners.iter() {
                    if let Err(e) = self.call_js_listener(listener, &delta) {
                        log::error!("Failed to call JavaScript event listener: {:?}", e);
                    }
                }
            } else {
                // For native Rust, we can call the async closures directly
                for listener in listeners.iter() {
                    let delta_clone = delta.clone();
                    let future = listener(delta_clone);
                    // Spawn the future to avoid blocking
                    async_std::task::spawn(async move {
                        future.await;
                    });
                }
            }
        }
    }

    cfg_if! {
        if #[cfg(target_arch = "wasm32")] {
            /// Calls a JavaScript event listener with the configuration delta.
            ///
            /// This method converts the Rust ConfigDelta struct into a JavaScript object
            /// and calls the provided JavaScript function.
            ///
            /// # Arguments
            ///
            /// * `listener` - The JavaScript function to call.
            /// * `delta` - The configuration changes to pass to the listener.
            ///
            /// # Returns
            ///
            /// A Result indicating success or failure of the JavaScript function call.
            fn call_js_listener(&self, listener: &EventListener, delta: &ConfigDelta) -> Result<(), JsValue> {
                // Convert ConfigDelta to JavaScript object
                let js_delta = js_sys::Object::new();
                
                // Set namespace
                js_sys::Reflect::set(
                    &js_delta,
                    &JsValue::from_str("namespace"),
                    &JsValue::from_str(&delta.namespace),
                )?;

                // Convert changes to JavaScript array
                let js_changes = js_sys::Array::new();
                for change in &delta.changes {
                    let js_change = js_sys::Object::new();
                    
                    js_sys::Reflect::set(
                        &js_change,
                        &JsValue::from_str("key"),
                        &JsValue::from_str(&change.key),
                    )?;
                    
                    let change_type_str = match change.change_type {
                        ChangeType::Added => "added",
                        ChangeType::Modified => "modified",
                        ChangeType::Deleted => "deleted",
                    };
                    js_sys::Reflect::set(
                        &js_change,
                        &JsValue::from_str("changeType"),
                        &JsValue::from_str(change_type_str),
                    )?;
                    
                    let old_value = change.old_value.as_ref()
                        .map(|v| JsValue::from_str(v))
                        .unwrap_or(JsValue::NULL);
                    js_sys::Reflect::set(
                        &js_change,
                        &JsValue::from_str("oldValue"),
                        &old_value,
                    )?;
                    
                    let new_value = change.new_value.as_ref()
                        .map(|v| JsValue::from_str(v))
                        .unwrap_or(JsValue::NULL);
                    js_sys::Reflect::set(
                        &js_change,
                        &JsValue::from_str("newValue"),
                        &new_value,
                    )?;
                    
                    js_changes.push(&js_change);
                }
                
                js_sys::Reflect::set(
                    &js_delta,
                    &JsValue::from_str("changes"),
                    &js_changes,
                )?;

                // Call the JavaScript function
                listener.call1(&JsValue::NULL, &js_delta)?;
                Ok(())
            }
        }
    }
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

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen]
impl Cache {
    /// Adds an event listener for WASM targets.
    ///
    /// This method allows JavaScript code to register event listeners that will be
    /// called when configuration changes occur. The listener function will receive
    /// a JavaScript object containing the configuration delta.
    ///
    /// # Arguments
    ///
    /// * `listener` - A JavaScript function that will be called with configuration changes.
    ///
    /// # Example (JavaScript)
    ///
    /// ```javascript
    /// const cache = new Cache(config, "application");
    /// 
    /// // Add an event listener
    /// cache.addEventListener(function(delta) {
    ///     console.log("Configuration changed in namespace:", delta.namespace);
    ///     delta.changes.forEach(function(change) {
    ///         console.log(`${change.changeType} key '${change.key}': ${change.oldValue} -> ${change.newValue}`);
    ///     });
    /// });
    /// ```
    #[wasm_bindgen(js_name = "addEventListener")]
    pub async fn add_event_listener_js(&self, listener: js_sys::Function) {
        self.add_event_listener(listener).await;
    }

    /// Removes all event listeners for WASM targets.
    ///
    /// This method clears all registered event listeners. After calling this method,
    /// no notifications will be sent when configuration changes occur until new
    /// listeners are added.
    #[wasm_bindgen(js_name = "clearEventListeners")]
    pub async fn clear_event_listeners_js(&self) {
        self.clear_event_listeners().await;
    }

    /// Returns the number of currently registered event listeners for WASM targets.
    ///
    /// # Returns
    ///
    /// The count of registered event listeners.
    #[wasm_bindgen(js_name = "eventListenerCount")]
    pub async fn event_listener_count_js(&self) -> usize {
        self.event_listener_count().await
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use serde_json::json;
    
    #[cfg(not(target_arch = "wasm32"))]
    use super::{EventListener, EventListenerFuture};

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
    fn test_flatten_config_simple() {
        setup();
        let config = json!({
            "key1": "value1",
            "key2": "value2",
            "key3": 42
        });

        let cache = create_test_cache();
        let flattened = cache.flatten_config(&config);

        assert_eq!(flattened.get("key1"), Some(&"value1".to_string()));
        assert_eq!(flattened.get("key2"), Some(&"value2".to_string()));
        assert_eq!(flattened.get("key3"), Some(&"42".to_string()));
        assert_eq!(flattened.len(), 3);
    }

    #[test]
    fn test_flatten_config_nested() {
        setup();
        let config = json!({
            "parent": {
                "child1": "value1",
                "child2": {
                    "grandchild": "value2"
                }
            },
            "array": [1, 2, 3],
            "simple": "value"
        });

        let cache = create_test_cache();
        let flattened = cache.flatten_config(&config);

        assert_eq!(flattened.get("parent.child1"), Some(&"value1".to_string()));
        assert_eq!(flattened.get("parent.child2.grandchild"), Some(&"value2".to_string()));
        assert_eq!(flattened.get("array[0]"), Some(&"1".to_string()));
        assert_eq!(flattened.get("array[1]"), Some(&"2".to_string()));
        assert_eq!(flattened.get("array[2]"), Some(&"3".to_string()));
        assert_eq!(flattened.get("simple"), Some(&"value".to_string()));
    }

    #[test]
    fn test_calculate_delta_no_changes() {
        setup();
        let config = json!({
            "key1": "value1",
            "key2": "value2"
        });

        let cache = create_test_cache();
        let delta = cache.calculate_delta(Some(&config), &config);

        assert_eq!(delta.namespace, "test");
        assert_eq!(delta.changes.len(), 0);
    }

    #[test]
    fn test_calculate_delta_added_keys() {
        setup();
        let old_config = json!({
            "key1": "value1"
        });
        let new_config = json!({
            "key1": "value1",
            "key2": "value2",
            "key3": "value3"
        });

        let cache = create_test_cache();
        let delta = cache.calculate_delta(Some(&old_config), &new_config);

        assert_eq!(delta.namespace, "test");
        assert_eq!(delta.changes.len(), 2);

        let added_keys: Vec<&str> = delta.changes.iter()
            .filter(|c| c.change_type == ChangeType::Added)
            .map(|c| c.key.as_str())
            .collect();
        assert!(added_keys.contains(&"key2"));
        assert!(added_keys.contains(&"key3"));

        for change in &delta.changes {
            if change.change_type == ChangeType::Added {
                assert!(change.old_value.is_none());
                assert!(change.new_value.is_some());
            }
        }
    }

    #[test]
    fn test_calculate_delta_modified_keys() {
        setup();
        let old_config = json!({
            "key1": "old_value1",
            "key2": "value2",
            "key3": "old_value3"
        });
        let new_config = json!({
            "key1": "new_value1",
            "key2": "value2",
            "key3": "new_value3"
        });

        let cache = create_test_cache();
        let delta = cache.calculate_delta(Some(&old_config), &new_config);

        assert_eq!(delta.namespace, "test");
        assert_eq!(delta.changes.len(), 2);

        let modified_keys: Vec<&str> = delta.changes.iter()
            .filter(|c| c.change_type == ChangeType::Modified)
            .map(|c| c.key.as_str())
            .collect();
        assert!(modified_keys.contains(&"key1"));
        assert!(modified_keys.contains(&"key3"));

        for change in &delta.changes {
            if change.change_type == ChangeType::Modified {
                assert!(change.old_value.is_some());
                assert!(change.new_value.is_some());
                assert_ne!(change.old_value, change.new_value);
            }
        }
    }

    #[test]
    fn test_calculate_delta_deleted_keys() {
        setup();
        let old_config = json!({
            "key1": "value1",
            "key2": "value2",
            "key3": "value3"
        });
        let new_config = json!({
            "key1": "value1"
        });

        let cache = create_test_cache();
        let delta = cache.calculate_delta(Some(&old_config), &new_config);

        assert_eq!(delta.namespace, "test");
        assert_eq!(delta.changes.len(), 2);

        let deleted_keys: Vec<&str> = delta.changes.iter()
            .filter(|c| c.change_type == ChangeType::Deleted)
            .map(|c| c.key.as_str())
            .collect();
        assert!(deleted_keys.contains(&"key2"));
        assert!(deleted_keys.contains(&"key3"));

        for change in &delta.changes {
            if change.change_type == ChangeType::Deleted {
                assert!(change.old_value.is_some());
                assert!(change.new_value.is_none());
            }
        }
    }

    #[test]
    fn test_calculate_delta_mixed_changes() {
        setup();
        let old_config = json!({
            "unchanged": "same_value",
            "modified": "old_value",
            "deleted": "will_be_deleted"
        });
        let new_config = json!({
            "unchanged": "same_value",
            "modified": "new_value",
            "added": "new_key"
        });

        let cache = create_test_cache();
        let delta = cache.calculate_delta(Some(&old_config), &new_config);

        assert_eq!(delta.namespace, "test");
        assert_eq!(delta.changes.len(), 3);

        let change_types: std::collections::HashMap<&str, ChangeType> = delta.changes.iter()
            .map(|c| (c.key.as_str(), c.change_type.clone()))
            .collect();

        assert_eq!(change_types.get("modified"), Some(&ChangeType::Modified));
        assert_eq!(change_types.get("deleted"), Some(&ChangeType::Deleted));
        assert_eq!(change_types.get("added"), Some(&ChangeType::Added));
        assert!(!change_types.contains_key("unchanged"));
    }

    #[test]
    fn test_calculate_delta_first_load() {
        setup();
        let new_config = json!({
            "key1": "value1",
            "key2": "value2"
        });

        let cache = create_test_cache();
        let delta = cache.calculate_delta(None, &new_config);

        assert_eq!(delta.namespace, "test");
        assert_eq!(delta.changes.len(), 2);

        for change in &delta.changes {
            assert_eq!(change.change_type, ChangeType::Added);
            assert!(change.old_value.is_none());
            assert!(change.new_value.is_some());
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn test_event_listener_registration() {
        setup();
        let cache = create_test_cache();

        assert_eq!(cache.event_listener_count().await, 0);

        // Add first listener
        let counter1 = Arc::new(AtomicUsize::new(0));
        let counter1_clone = counter1.clone();
        let listener1: EventListener = Box::new(move |_delta: ConfigDelta| {
            let counter = counter1_clone.clone();
            Box::pin(async move {
                counter.fetch_add(1, Ordering::SeqCst);
            }) as EventListenerFuture
        });
        cache.add_event_listener(listener1).await;
        assert_eq!(cache.event_listener_count().await, 1);

        // Add second listener
        let counter2 = Arc::new(AtomicUsize::new(0));
        let counter2_clone = counter2.clone();
        let listener2: EventListener = Box::new(move |_delta: ConfigDelta| {
            let counter = counter2_clone.clone();
            Box::pin(async move {
                counter.fetch_add(1, Ordering::SeqCst);
            }) as EventListenerFuture
        });
        cache.add_event_listener(listener2).await;
        assert_eq!(cache.event_listener_count().await, 2);

        // Clear all listeners
        cache.clear_event_listeners().await;
        assert_eq!(cache.event_listener_count().await, 0);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn test_event_listener_notification() {
        setup();
        let cache = create_test_cache();

        let notification_count = Arc::new(AtomicUsize::new(0));
        let received_delta = Arc::new(async_std::sync::RwLock::new(None::<ConfigDelta>));

        let count_clone = notification_count.clone();
        let delta_clone = received_delta.clone();
        let listener: EventListener = Box::new(move |delta: ConfigDelta| {
            let count = count_clone.clone();
            let delta_store = delta_clone.clone();
            Box::pin(async move {
                count.fetch_add(1, Ordering::SeqCst);
                *delta_store.write().await = Some(delta);
            }) as EventListenerFuture
        });

        cache.add_event_listener(listener).await;

        // Create a test delta
        let test_delta = ConfigDelta {
            namespace: "test".to_string(),
            changes: vec![
                ConfigChange {
                    key: "test_key".to_string(),
                    change_type: ChangeType::Added,
                    old_value: None,
                    new_value: Some("test_value".to_string()),
                }
            ],
        };

        // Notify listeners
        cache.notify_listeners(test_delta.clone()).await;

        // Give some time for async notification to complete
        async_std::task::sleep(std::time::Duration::from_millis(100)).await;

        // Verify notification was received
        assert_eq!(notification_count.load(Ordering::SeqCst), 1);

        let stored_delta = received_delta.read().await;
        assert!(stored_delta.is_some());
        let delta = stored_delta.as_ref().unwrap();
        assert_eq!(delta.namespace, "test");
        assert_eq!(delta.changes.len(), 1);
        assert_eq!(delta.changes[0].key, "test_key");
        assert_eq!(delta.changes[0].change_type, ChangeType::Added);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn test_multiple_listeners_notification() {
        setup();
        let cache = create_test_cache();

        let count1 = Arc::new(AtomicUsize::new(0));
        let count2 = Arc::new(AtomicUsize::new(0));
        let count3 = Arc::new(AtomicUsize::new(0));

        // Add three listeners
        let count1_clone = count1.clone();
        let listener1: EventListener = Box::new(move |_delta: ConfigDelta| {
            let count = count1_clone.clone();
            Box::pin(async move {
                count.fetch_add(1, Ordering::SeqCst);
            }) as EventListenerFuture
        });

        let count2_clone = count2.clone();
        let listener2: EventListener = Box::new(move |_delta: ConfigDelta| {
            let count = count2_clone.clone();
            Box::pin(async move {
                count.fetch_add(2, Ordering::SeqCst);
            }) as EventListenerFuture
        });

        let count3_clone = count3.clone();
        let listener3: EventListener = Box::new(move |_delta: ConfigDelta| {
            let count = count3_clone.clone();
            Box::pin(async move {
                count.fetch_add(3, Ordering::SeqCst);
            }) as EventListenerFuture
        });

        cache.add_event_listener(listener1).await;
        cache.add_event_listener(listener2).await;
        cache.add_event_listener(listener3).await;

        // Create a test delta
        let test_delta = ConfigDelta {
            namespace: "test".to_string(),
            changes: vec![
                ConfigChange {
                    key: "test_key".to_string(),
                    change_type: ChangeType::Modified,
                    old_value: Some("old_value".to_string()),
                    new_value: Some("new_value".to_string()),
                }
            ],
        };

        // Notify all listeners
        cache.notify_listeners(test_delta).await;

        // Give some time for async notifications to complete
        async_std::task::sleep(std::time::Duration::from_millis(100)).await;

        // Verify all listeners were called
        assert_eq!(count1.load(Ordering::SeqCst), 1);
        assert_eq!(count2.load(Ordering::SeqCst), 2);
        assert_eq!(count3.load(Ordering::SeqCst), 3);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn test_no_notification_when_no_listeners() {
        setup();
        let cache = create_test_cache();

        // Create a test delta
        let test_delta = ConfigDelta {
            namespace: "test".to_string(),
            changes: vec![
                ConfigChange {
                    key: "test_key".to_string(),
                    change_type: ChangeType::Added,
                    old_value: None,
                    new_value: Some("test_value".to_string()),
                }
            ],
        };

        // This should not panic or cause issues even with no listeners
        cache.notify_listeners(test_delta).await;
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn test_no_notification_when_no_changes() {
        setup();
        let cache = create_test_cache();

        let notification_count = Arc::new(AtomicUsize::new(0));
        let count_clone = notification_count.clone();
        let listener: EventListener = Box::new(move |_delta: ConfigDelta| {
            let count = count_clone.clone();
            Box::pin(async move {
                count.fetch_add(1, Ordering::SeqCst);
            }) as EventListenerFuture
        });

        cache.add_event_listener(listener).await;

        // Create a delta with no changes
        let empty_delta = ConfigDelta {
            namespace: "test".to_string(),
            changes: vec![],
        };

        // Notify listeners
        cache.notify_listeners(empty_delta).await;

        // Give some time for async notification to complete
        async_std::task::sleep(std::time::Duration::from_millis(100)).await;

        // Verify notification was still sent (even with empty changes)
        assert_eq!(notification_count.load(Ordering::SeqCst), 1);
    }

    /// Helper function to create a test cache instance
    fn create_test_cache() -> Cache {
        use crate::client_config::ClientConfig;
        
        let config = ClientConfig {
            app_id: "test_app".to_string(),
            cluster: "default".to_string(),
            config_server: "http://localhost:8080".to_string(),
            label: None,
            secret: None,
            cache_dir: Some("/tmp/test".to_string()),
            ip: None,
        };
        
        Cache::new(config, "test")
    }
}
