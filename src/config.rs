use chrono::Duration;
use duration_str::HumanFormat;
use serde::{Deserialize, Serialize};
use shvrpc::client::ClientConfig;

#[derive(Debug, Serialize, Deserialize)]
pub struct Config {
    pub client: ClientConfig,
    pub data_dir: String,
    pub remote_events_mount_point: String,
    #[serde(
        default,
        deserialize_with = "duration_str::deserialize_duration_chrono",
        serialize_with = "serialize_duration_as_string"
    )]
    pub event_expire_duration: chrono::Duration,
    /// ORIS server the events are imported from
    #[serde(default = "default_oris_url")]
    pub oris_url: String,
}

fn default_oris_url() -> String {
    crate::orisimport::DEFAULT_ORIS_URL.to_string()
}

pub fn serialize_duration_as_string<S>(
    duration: &Duration,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    duration.human_format().serialize(serializer)
}

impl Default for Config {
    fn default() -> Self {
        Self {
            client: ClientConfig::default(),
            data_dir: String::from("/tmp/qxeventd"),
            remote_events_mount_point: String::from("test/qx/remotedb"),
            event_expire_duration: chrono::Duration::days(2),
            oris_url: default_oris_url(),
        }
    }
}
