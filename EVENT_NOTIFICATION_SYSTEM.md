# Event Notification System

This document describes the event notification mechanism added to the Apollo Rust Client, which allows applications to receive real-time notifications when configuration changes occur.

## Overview

The event notification system provides a way to register listeners that are automatically called whenever the Apollo configuration cache is refreshed and changes are detected. The system calculates deltas between the old and new configurations and provides detailed information about what changed.

## Key Features

- **Real-time Change Detection**: Automatically detects when configuration values are added, modified, or deleted
- **Delta Calculation**: Provides detailed information about what changed, including old and new values
- **Multiple Listeners**: Support for registering multiple event listeners per cache
- **Cross-platform**: Works on both native Rust and WebAssembly targets
- **Async Support**: All event listeners are asynchronous and non-blocking
- **Thread Safety**: All components are thread-safe and can be shared across multiple threads

## Architecture

### Core Types

#### `ChangeType`
Represents the type of change that occurred to a configuration key:
- `Added`: A new key was added
- `Modified`: An existing key was modified
- `Deleted`: An existing key was deleted

#### `ConfigChange`
Represents a single configuration change:
```rust
pub struct ConfigChange {
    pub key: String,
    pub change_type: ChangeType,
    pub old_value: Option<String>,
    pub new_value: Option<String>,
}
```

#### `ConfigDelta`
Represents a collection of configuration changes for a namespace:
```rust
pub struct ConfigDelta {
    pub namespace: String,
    pub changes: Vec<ConfigChange>,
}
```

#### `EventListener`
The event listener type varies by target platform:

**Native Rust:**
```rust
pub type EventListenerFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;
pub type EventListener = Box<dyn Fn(ConfigDelta) -> EventListenerFuture + Send + Sync>;
```

**WebAssembly:**
```rust
pub type EventListener = js_sys::Function;
```

### Event Flow

1. **Configuration Refresh**: When `cache.refresh()` is called (either manually or automatically by the client)
2. **Delta Calculation**: The system compares the old configuration with the new one
3. **Change Detection**: Identifies added, modified, and deleted keys
4. **Listener Notification**: All registered listeners are called with the delta information
5. **Async Execution**: Listeners are executed asynchronously without blocking the refresh process

## Usage Examples

### Native Rust

```rust
use apollo_rust_client::{Client, ChangeType, EventListener, EventListenerFuture};
use apollo_rust_client::client_config::ClientConfig;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Create client configuration
    let config = ClientConfig {
        app_id: "my-app".to_string(),
        cluster: "default".to_string(),
        config_server: "http://localhost:8080".to_string(),
        label: None,
        secret: None,
        cache_dir: Some("/tmp/apollo".to_string()),
        ip: None,
    };

    // Create client and get cache for a namespace
    let client = Client::new(config);
    let cache = client.namespace("application").await;

    // Register an event listener
    let listener: EventListener = Box::new(|delta| {
        Box::pin(async move {
            println!("Configuration changed in namespace: {}", delta.namespace);
            for change in delta.changes {
                match change.change_type {
                    ChangeType::Added => {
                        println!("Added key '{}' with value: {:?}", change.key, change.new_value);
                    }
                    ChangeType::Modified => {
                        println!("Modified key '{}': {:?} -> {:?}", 
                            change.key, change.old_value, change.new_value);
                    }
                    ChangeType::Deleted => {
                        println!("Deleted key '{}' (was: {:?})", change.key, change.old_value);
                    }
                }
            }
        }) as EventListenerFuture
    });

    cache.add_event_listener(listener).await;

    // Register multiple listeners
    let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter_clone = counter.clone();
    let counting_listener: EventListener = Box::new(move |delta| {
        let counter = counter_clone.clone();
        Box::pin(async move {
            let count = counter.fetch_add(delta.changes.len(), std::sync::atomic::Ordering::SeqCst);
            println!("Total changes processed: {}", count + delta.changes.len());
        }) as EventListenerFuture
    });

    cache.add_event_listener(counting_listener).await;

    // Start the client to begin receiving updates
    let mut client = client;
    client.start().await?;

    // Keep the application running
    tokio::time::sleep(tokio::time::Duration::from_secs(60)).await;

    Ok(())
}
```

### WebAssembly (JavaScript)

```javascript
import { Client, ClientConfig } from 'apollo-rust-client';

async function main() {
    // Create client configuration
    const config = new ClientConfig("my-app", "http://localhost:8080", "default");
    const client = new Client(config);

    // Get cache for a namespace
    const cache = await client.namespace("application");

    // Register an event listener
    cache.addEventListener(function(delta) {
        console.log("Configuration changed in namespace:", delta.namespace);
        delta.changes.forEach(function(change) {
            switch(change.changeType) {
                case 'added':
                    console.log(`Added key '${change.key}' with value:`, change.newValue);
                    break;
                case 'modified':
                    console.log(`Modified key '${change.key}':`, change.oldValue, '->', change.newValue);
                    break;
                case 'deleted':
                    console.log(`Deleted key '${change.key}' (was:`, change.oldValue, ')');
                    break;
            }
        });
    });

    // Register a counting listener
    let changeCount = 0;
    cache.addEventListener(function(delta) {
        changeCount += delta.changes.length;
        console.log(`Total changes processed: ${changeCount}`);
    });

    // Start the client to begin receiving updates
    await client.start();
}

main().catch(console.error);
```

## API Reference

### Cache Methods

#### `add_event_listener(listener: EventListener)`
Adds an event listener that will be called when configuration changes occur.

**Parameters:**
- `listener`: The event listener function to add to the registry

**Example:**
```rust
let listener: EventListener = Box::new(|delta| {
    Box::pin(async move {
        println!("Changes: {}", delta.changes.len());
    }) as EventListenerFuture
});
cache.add_event_listener(listener).await;
```

#### `clear_event_listeners()`
Removes all event listeners from the registry.

**Example:**
```rust
cache.clear_event_listeners().await;
```

#### `event_listener_count() -> usize`
Returns the number of currently registered event listeners.

**Example:**
```rust
let count = cache.event_listener_count().await;
println!("Registered listeners: {}", count);
```

### WASM-Specific Methods

#### `addEventListener(listener: js_sys::Function)` (JavaScript: `addEventListener`)
Adds an event listener for WASM targets.

#### `clearEventListeners()` (JavaScript: `clearEventListeners`)
Removes all event listeners for WASM targets.

#### `eventListenerCount() -> usize` (JavaScript: `eventListenerCount`)
Returns the number of currently registered event listeners for WASM targets.

## Configuration Flattening

The system flattens nested JSON configurations into dot-notation keys for easier comparison:

**Original JSON:**
```json
{
    "database": {
        "host": "localhost",
        "port": 5432,
        "credentials": {
            "username": "admin",
            "password": "secret"
        }
    },
    "features": ["auth", "logging"]
}
```

**Flattened Keys:**
- `database.host` → `"localhost"`
- `database.port` → `"5432"`
- `database.credentials.username` → `"admin"`
- `database.credentials.password` → `"secret"`
- `features[0]` → `"auth"`
- `features[1]` → `"logging"`

## Error Handling

Event listeners should handle their own errors. If a listener throws an error, it will be logged but will not affect other listeners or the refresh process.

## Performance Considerations

- **Async Execution**: Listeners are executed asynchronously and do not block the refresh cycle
- **Memory Efficiency**: The system only stores references to listeners, not copies
- **Delta Calculation**: Only changed keys are included in the delta, reducing memory usage
- **Thread Safety**: All operations are thread-safe but may involve locking, so listeners should be efficient

## Thread Safety

All components are designed to be thread-safe:
- Event listeners are stored in `Arc<RwLock<Vec<Arc<EventListener>>>>`
- Delta calculation is performed on cloned data
- Listener execution is spawned as separate async tasks

## Testing

The system includes comprehensive tests covering:
- Delta calculation for all change types (added, modified, deleted)
- Event listener registration and removal
- Multiple listener notification
- Configuration flattening
- Thread safety
- WASM compatibility

Run tests with:
```bash
cargo test
```

For WASM-specific tests:
```bash
cargo test --target wasm32-unknown-unknown
```

## Integration with Existing Code

The event notification system is designed to be non-intrusive:
- Existing code continues to work without changes
- Event listeners are optional
- No performance impact when no listeners are registered
- Backward compatibility is maintained

## Future Enhancements

Potential future improvements:
- Filtered listeners (only notify for specific keys)
- Batched notifications (collect multiple changes before notifying)
- Persistent listener configuration
- Metrics and monitoring integration
- Custom serialization for complex data types