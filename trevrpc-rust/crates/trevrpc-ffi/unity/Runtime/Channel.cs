#nullable enable

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using TrevRpc.Native;

namespace TrevRpc
{
    /// <summary>A connection to a server, made by <see cref="Client.ConnectAsync"/>.</summary>
    public sealed unsafe class Channel
    {
        private readonly Client client;
        private readonly ulong handle;

        internal Channel(Client client, ulong handle)
        {
            this.client = client;
            this.handle = handle;
        }

        /// <summary>Makes a unary call with an encoded request, and returns the encoded response.</summary>
        /// <exception cref="RpcException">The call failed.</exception>
        public Task<byte[]> UnaryAsync(string method, byte[] request, CallOptions? options = null)
        {
            ulong call = client.StartCall(handle, method, request, options, bidi: false);
            var sink = new UnaryCall(client, call);
            client.Add(call, sink);
            return sink.Response;
        }

        /// <summary>Starts a bidirectional-streaming call. Set its handlers before the next poll.</summary>
        public BidiCall Bidi(string method, CallOptions? options = null)
        {
            ulong call = client.StartCall(handle, method, null, options, bidi: true);
            var bidi = new BidiCall(client, call);
            client.Add(call, bidi.Sink);
            return bidi;
        }

        /// <summary>Replaces the metadata that joins every call, for the calls that start from now on.</summary>
        public void SetMetadata(IReadOnlyDictionary<string, byte[]>? metadata)
        {
            using var arena = new Arena();
            TrevrpcMetadata* entries = arena.Metadata(metadata, out nuint count);
            Client.Check(NativeMethods.trevrpc_channel_set_metadata(client.Runtime, handle, entries, count));
        }

        /// <summary>Closes the channel, which fails its calls.</summary>
        public void Close() => NativeMethods.trevrpc_channel_close(client.Runtime, handle);
    }

    internal sealed unsafe class ChannelSink : EventSink
    {
        private readonly Client client;
        private readonly ulong handle;
        private readonly TaskCompletionSource<Channel> connected = new TaskCompletionSource<Channel>();

        internal ChannelSink(Client client, ulong handle)
        {
            this.client = client;
            this.handle = handle;
        }

        internal Task<Channel> Connected => connected.Task;

        internal override void Handle(TrevrpcEvent* received)
        {
            if (received->kind == TrevrpcEventKind.ChannelConnected)
            {
                connected.TrySetResult(new Channel(client, handle));
                return;
            }

            client.Remove(handle);
            RpcException failure = received->code == 0
                ? new RpcException(StatusCode.Cancelled, "the channel was closed")
                : Failure(received);
            connected.TrySetException(failure);
        }

        internal override void Abandon() => connected.TrySetException(Disposed());
    }

    internal sealed unsafe class UnaryCall : EventSink
    {
        private readonly Client client;
        private readonly ulong handle;
        private readonly TaskCompletionSource<byte[]> response = new TaskCompletionSource<byte[]>();
        private byte[] body = Array.Empty<byte>();

        internal UnaryCall(Client client, ulong handle)
        {
            this.client = client;
            this.handle = handle;
        }

        internal Task<byte[]> Response => response.Task;

        internal override void Handle(TrevrpcEvent* received)
        {
            switch (received->kind)
            {
                case TrevrpcEventKind.Message:
                    body = new ReadOnlySpan<byte>(received->data, (int)received->len).ToArray();
                    break;
                case TrevrpcEventKind.CallEnded:
                    client.Remove(handle);
                    if (received->code == 0)
                    {
                        response.TrySetResult(body);
                    }
                    else
                    {
                        response.TrySetException(Failure(received));
                    }

                    break;
            }
        }

        internal override void Abandon() => response.TrySetException(Disposed());
    }
}
