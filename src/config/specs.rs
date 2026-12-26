//! The plugin-spec synthesis: [`Config::plugin_specs`] resolves the
//! `PLUGINS` JSON array (or synthesises specs from the legacy
//! `PREFILTER_*` / `REQUEST_LOG*` / `ACCOUNTING_DIR` settings) into the
//! ordered `PluginSpec` list the registry loads.

use super::types::Config;

impl Config {
    /// The prefilter plugin specs to load from the `lpcache-plugins`
    /// registry, in evaluation order:
    /// - when `PLUGINS` is set, its JSON array is parsed and used as-is
    ///   (the legacy `PREFILTER_*` settings are ignored);
    /// - otherwise the specs are synthesized from the legacy settings: a
    ///   `keyword` spec when `PREFILTER_BLOCKLIST` is non-empty and/or a
    ///   `result_cache` spec when `PREFILTER_RESULT_CACHE_DIR` is set
    ///   (blocklist first: a blocked request is rejected with `400` before
    ///   a cache hit could serve it).
    ///
    /// When `REQUEST_LOG` is enabled and the list does not already contain
    /// a `request_log` spec, one is appended (a spec in `PLUGINS` always
    /// wins: its params are used as-is). When `REQUEST_PAYLOAD_DIR` is set
    /// and the list does not already contain a `payload_log` spec, one is
    /// appended the same way. When `ACCOUNTING_DIR` is set and the list
    /// does not already contain an `accounting` spec, one is appended the
    /// same way.
    ///
    /// An empty list means no prefilter and no request logging (the
    /// default). `Err` when `PLUGINS` is set but is not a JSON array of
    /// spec objects (`{"name": "...", "params": {...}}`).
    pub fn plugin_specs(&self) -> Result<Vec<lpcache_plugins::PluginSpec>, String> {
        use lpcache_plugins::PluginSpec;
        let mut specs: Vec<PluginSpec> = if let Some(raw) =
            self.plugins.as_deref().filter(|v| !v.trim().is_empty())
        {
            let arr: Vec<serde_json::Value> =
                serde_json::from_str(raw).map_err(|e| format!("PLUGINS is not valid JSON: {e}"))?;
            arr.into_iter()
                .enumerate()
                .map(|(i, v)| PluginSpec::try_from(&v).map_err(|e| format!("PLUGINS[{i}]: {e}")))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            let mut specs = Vec::new();
            if !self.prefilter_blocklist.is_empty() {
                specs.push(PluginSpec::new(
                    "keyword",
                    serde_json::json!({
                        "keywords": self.prefilter_blocklist,
                        "case_insensitive": self.prefilter_case_insensitive,
                    }),
                ));
            }
            if let Some(dir) = &self.prefilter_result_cache_dir {
                specs.push(PluginSpec::new(
                    "result_cache",
                    serde_json::json!({
                        "dir": dir.to_string_lossy(),
                        "ttl_secs": self.prefilter_result_cache_ttl_secs,
                    }),
                ));
            }
            specs
        };
        if self.request_log_enabled && !specs.iter().any(|s| s.name == "request_log") {
            specs.push(self.request_log_spec());
        }
        if self.request_payload_dir.is_some() && !specs.iter().any(|s| s.name == "payload_log") {
            specs.push(self.payload_log_spec());
        }
        if self.accounting_dir.is_some() && !specs.iter().any(|s| s.name == "accounting") {
            specs.push(self.accounting_spec());
        }
        Ok(specs)
    }

    /// The `request_log` plugin spec synthesized from the `REQUEST_LOG_*`
    /// settings (used by [`Config::plugin_specs`] when `REQUEST_LOG` is
    /// enabled and `PLUGINS` has no `request_log` spec).
    fn request_log_spec(&self) -> lpcache_plugins::PluginSpec {
        use lpcache_plugins::PluginSpec;
        let mut params = serde_json::json!({
            "path": self.request_log_path.to_string_lossy(),
            "max_bytes": self.request_log_max_bytes,
            "keep": self.request_log_keep,
        });
        if !self.request_log_fields.is_empty() {
            params["fields"] = serde_json::json!(self.request_log_fields);
        }
        PluginSpec::new("request_log", params)
    }

    /// The `payload_log` plugin spec synthesized from the
    /// `REQUEST_PAYLOAD_DIR` setting (used by [`Config::plugin_specs`]
    /// when `REQUEST_PAYLOAD_DIR` is set and `PLUGINS` has no
    /// `payload_log` spec).
    fn payload_log_spec(&self) -> lpcache_plugins::PluginSpec {
        use lpcache_plugins::PluginSpec;
        PluginSpec::new(
            "payload_log",
            serde_json::json!({ "dir": self.request_payload_dir.as_ref().expect("set").to_string_lossy() }),
        )
    }

    /// The `accounting` plugin spec synthesized from the
    /// `ACCOUNTING_DIR` / `ACCOUNTING_QUEUE_SIZE` settings (used by
    /// [`Config::plugin_specs`] when `ACCOUNTING_DIR` is set and
    /// `PLUGINS` has no `accounting` spec).
    fn accounting_spec(&self) -> lpcache_plugins::PluginSpec {
        use lpcache_plugins::PluginSpec;
        PluginSpec::new(
            "accounting",
            serde_json::json!({
                "dir": self.accounting_dir.as_ref().expect("set").to_string_lossy(),
                "queue_size": self.accounting_queue_size,
            }),
        )
    }
}
