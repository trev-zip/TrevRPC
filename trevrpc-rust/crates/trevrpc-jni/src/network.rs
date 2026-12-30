//! Android's networks, by the handles that `Network.getNetworkHandle()` gives.

use std::io;
use std::net::UdpSocket;

use trevrpc::client::Network;

/// The network of `handle`, which sockets are attached to while it lasts.
pub fn of(handle: u64) -> Network {
    Network::new(move |socket| attach(handle, socket))
}

#[cfg(target_os = "android")]
fn attach(handle: u64, socket: &UdpSocket) -> io::Result<()> {
    use std::ffi::c_int;
    use std::os::fd::AsRawFd as _;

    #[link(name = "android")]
    unsafe extern "C" {
        /// From `android/multinetwork.h`, since Android 6.
        fn android_setsocknetwork(network: u64, fd: c_int) -> c_int;
    }

    // SAFETY: the socket is open for as long as it is borrowed, and a handle of a network that is
    // gone, or that is none, is an error.
    let result = unsafe { android_setsocknetwork(handle, socket.as_raw_fd()) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "android"))]
fn attach(_handle: u64, _socket: &UdpSocket) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}
