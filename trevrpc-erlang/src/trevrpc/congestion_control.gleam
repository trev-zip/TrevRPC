//// The congestion controller of QUIC connections, which decides how fast
//// each end sends. A channel and a server each pick their own, in
//// `channel.Config` and `server.Config`; connections over TCP use the
//// kernel's. See "Congestion Control" in the wiki.

pub type CongestionControl {
  /// Cubic (RFC 9438), the default. It grows the window until packets are
  /// lost, then cuts it by 30%.
  Cubic
  /// BBRv3, which is experimental. It measures the path's bandwidth and
  /// round-trip time and paces packets to match them, and is
  /// meant for links that lose packets without being congested, such as
  /// Wi-Fi and cellular.
  Bbr3
}
