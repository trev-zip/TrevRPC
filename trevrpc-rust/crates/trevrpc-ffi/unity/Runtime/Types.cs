#nullable enable

using System;
using System.Collections.Generic;

namespace TrevRpc
{
    /// <summary>The status codes of calls, numbered as gRPC's.</summary>
    public enum StatusCode : uint
    {
        Ok = 0,
        Cancelled = 1,
        Unknown = 2,
        InvalidArgument = 3,
        DeadlineExceeded = 4,
        NotFound = 5,
        AlreadyExists = 6,
        PermissionDenied = 7,
        ResourceExhausted = 8,
        FailedPrecondition = 9,
        Aborted = 10,
        OutOfRange = 11,
        Unimplemented = 12,
        Internal = 13,
        Unavailable = 14,
        DataLoss = 15,
        Unauthenticated = 16,
    }

    /// <summary>The congestion controller of a channel's QUIC connections.</summary>
    public enum CongestionControl : uint
    {
        /// <summary>Cubic, the default.</summary>
        Cubic = 0,

        /// <summary>
        /// BBRv3, which is experimental. It paces packets to the bandwidth it measures, and
        /// is meant for links that lose packets without being congested, such as Wi-Fi and
        /// cellular.
        /// </summary>
        Bbr3 = 1,
    }

    /// <summary>How the messages of a direction travel.</summary>
    public enum Delivery : uint
    {
        /// <summary>In order, none lost.</summary>
        Reliable = 0,

        /// <summary>
        /// Each on a stream of its own, which <see cref="BidiCall.Supersede"/> can abandon: for
        /// state that newer state replaces.
        /// </summary>
        Droppable = 1,

        /// <summary>In datagrams where they fit.</summary>
        Unreliable = 2,
    }

    /// <summary>TREVRPC_TRANSPORT_*, for the native options.</summary>
    internal enum Transport : uint
    {
        Auto = 0,
        Quic = 1,
    }

    /// <summary>TREVRPC_METHOD_KIND_*, for the native options.</summary>
    internal enum MethodKind : uint
    {
        Unary = 0,
        BidirectionalStreaming = 3,
    }

    /// <summary>An encoded protobuf message that a status carries.</summary>
    public readonly struct StatusDetail
    {
        public StatusDetail(string typeName, byte[] value)
        {
            TypeName = typeName;
            Value = value;
        }

        public string TypeName { get; }

        public byte[] Value { get; }
    }

    /// <summary>A call or connection that failed.</summary>
    public sealed class RpcException : Exception
    {
        internal RpcException(
            StatusCode code,
            string message,
            IReadOnlyDictionary<string, byte[]> trailers,
            IReadOnlyList<StatusDetail> details)
            : base(message)
        {
            Code = code;
            Trailers = trailers;
            Details = details;
        }

        internal RpcException(StatusCode code, string message)
            : this(code, message, new Dictionary<string, byte[]>(), Array.Empty<StatusDetail>())
        {
        }

        public StatusCode Code { get; }

        /// <summary>The trailing metadata of the call.</summary>
        public IReadOnlyDictionary<string, byte[]> Trailers { get; }

        public IReadOnlyList<StatusDetail> Details { get; }
    }

    /// <summary>How to connect a channel.</summary>
    public sealed class ChannelOptions
    {
        /// <summary>The name to verify the server's certificate against, instead of the URL's host.</summary>
        public string? ServerName { get; set; }

        /// <summary>PEM certificates to trust besides the Mozilla roots.</summary>
        public byte[]? RootCertificates { get; set; }

        public TimeSpan? ConnectTimeout { get; set; }

        /// <summary>Never falls back to TCP where UDP is blocked.</summary>
        public bool QuicOnly { get; set; }

        /// <summary>
        /// The congestion controller of the channel's QUIC connections, which decides how fast
        /// the client sends.
        /// </summary>
        public CongestionControl CongestionControl { get; set; }

        /// <summary>Metadata that joins every call's own, such as a token.</summary>
        public IReadOnlyDictionary<string, byte[]>? Metadata { get; set; }
    }

    /// <summary>How to make a call.</summary>
    public sealed class CallOptions
    {
        public Delivery Requests { get; set; }

        public Delivery Responses { get; set; }

        public TimeSpan? Timeout { get; set; }

        /// <summary>The call's metadata, which wins over the channel's.</summary>
        public IReadOnlyDictionary<string, byte[]>? Metadata { get; set; }
    }

    /// <summary>What a message is, for <see cref="BidiCall.Supersede"/>.</summary>
    public struct MessageOptions
    {
        /// <summary>Which run of messages it belongs to, such as the game's tick. Groups should increase.</summary>
        public ulong Group;

        /// <summary>How little the other messages need it.</summary>
        public byte Layer;

        /// <summary>From 0, the most urgent, to 7, instead of the call's.</summary>
        public byte? Urgency;
    }

    /// <summary>Reads a message, whose bytes are gone once it returns.</summary>
    public delegate void MessageHandler(ReadOnlySpan<byte> message);
}
