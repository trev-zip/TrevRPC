//! Where a channel keeps backup paths from, which JavaScript sets.

use std::net::IpAddr;

use napi::bindgen_prelude::Result;
use napi_derive::napi;
use trevrpc::client::BackupPaths;
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
use trevrpc::client::Network;
#[cfg(any(target_os = "linux", target_vendor = "apple"))]
use trevrpc_binding::BackupNetworks;

use crate::convert::{invalid, thrown};

/// The backup paths of a channel of JavaScript's, which makes a [`crate::client::NativeChannel`] for
/// each session: they all share these.
#[napi]
#[derive(Default)]
pub struct NativeBackupPaths {
    pub(crate) paths: BackupPaths,
    #[cfg(any(target_os = "linux", target_vendor = "apple"))]
    interfaces: BackupNetworks<String>,
}

#[napi]
impl NativeBackupPaths {
    #[napi(constructor)]
    pub fn new() -> Self {
        Self::default()
    }

    /// Replaces them by paths from these local IP addresses.
    #[napi]
    pub fn set_addresses(&self, addresses: Vec<String>) -> Result<()> {
        let addresses = addresses
            .iter()
            .map(|address| {
                address
                    .parse::<IpAddr>()
                    .map_err(|_| invalid(format!("{address:?} is not an IP address")))
            })
            .collect::<Result<Vec<_>>>()?;
        self.paths
            .set_addrs(addresses)
            .map_err(|error| thrown(&error.into_status()))
    }

    /// Replaces them by paths through the network interfaces of these names. Returns whether the system
    /// can do that.
    #[napi]
    pub fn set_interfaces(&self, names: Vec<String>) -> Result<bool> {
        // An empty name would leave the choice to the system.
        if let Some(name) = names
            .iter()
            .find(|name| name.is_empty() || name.contains('\0'))
        {
            return Err(invalid(format!("{name:?} is not the name of an interface")));
        }
        #[cfg(any(target_os = "linux", target_vendor = "apple"))]
        {
            let network = |name: &String| Network::interface(name.clone());
            self.interfaces
                .set(names, network, |networks| self.paths.set_networks(networks))
                .map_err(|error| thrown(&error.into_status()))?;
            Ok(true)
        }
        #[cfg(not(any(target_os = "linux", target_vendor = "apple")))]
        Ok(false)
    }
}
