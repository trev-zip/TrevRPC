#nullable enable

using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using TrevRpc.Native;

namespace TrevRpc
{
    /// <summary>
    /// A TrevRPC client. Create it, use it and everything that comes from it, and dispose it on
    /// one thread, such as Unity's main thread, and call <see cref="Poll"/> there every frame:
    /// that runs every handler and completes every task.
    /// </summary>
    public sealed unsafe class Client : IDisposable
    {
        private const int Batch = 32;
        private const int MaxBatches = 16;

        private readonly Dictionary<ulong, EventSink> sinks = new Dictionary<ulong, EventSink>();
        private readonly int thread = Thread.CurrentThread.ManagedThreadId;
        private TrevrpcRuntime* runtime;

        public Client(int networkThreads = 1)
        {
            if (NativeMethods.trevrpc_abi_version() != NativeMethods.TREVRPC_ABI_VERSION)
            {
                throw new InvalidOperationException("The trevrpc_ffi library is of another version.");
            }

            runtime = NativeMethods.trevrpc_runtime_new((uint)networkThreads);
            if (runtime == null)
            {
                throw new InvalidOperationException("The system gave the client no threads.");
            }
        }

        internal TrevrpcRuntime* Runtime
        {
            get
            {
                if (Thread.CurrentThread.ManagedThreadId != thread)
                {
                    throw new InvalidOperationException("A TrevRPC client belongs to the thread that made it.");
                }

                if (runtime == null)
                {
                    throw new ObjectDisposedException(nameof(Client));
                }

                return runtime;
            }
        }

        /// <summary>
        /// Handles what arrived, without waiting for more. An exception of a handler comes out of
        /// here once the events that arrived with it are handled.
        /// </summary>
        public void Poll()
        {
            TrevrpcEvent* events = stackalloc TrevrpcEvent[Batch];
            ExceptionDispatchInfo? failure = null;

            // Bounded, so that a server that sends without pause cannot hold up the frame.
            for (int batch = 0; batch < MaxBatches && failure == null; batch++)
            {
                nuint count;
                Check(NativeMethods.trevrpc_runtime_poll(Runtime, events, Batch, 0, &count));
                for (nuint i = 0; i < count; i++)
                {
                    try
                    {
                        // A handler may dispose the client, which leaves no sinks.
                        if (sinks.TryGetValue(events[i].handle, out EventSink? sink))
                        {
                            sink.Handle(&events[i]);
                        }
                    }
                    catch (Exception exception)
                    {
                        failure ??= ExceptionDispatchInfo.Capture(exception);
                    }
                    finally
                    {
                        NativeMethods.trevrpc_event_release(&events[i]);
                    }
                }

                if (count < Batch || runtime == null)
                {
                    break;
                }
            }

            failure?.Throw();
        }

        /// <summary>Connects to <c>https://host:port</c>. The channel then reconnects by itself.</summary>
        public Task<Channel> ConnectAsync(string url, ChannelOptions? options = null)
        {
            options ??= new ChannelOptions();
            using var arena = new Arena();
            var native = new TrevrpcChannelOptions
            {
                url = arena.Text(url),
                server_name = arena.Text(options.ServerName),
                root_certificates = arena.Bytes(options.RootCertificates),
                connect_timeout_ms = Milliseconds(options.ConnectTimeout),
                quic_only = options.QuicOnly ? 1u : 0u,
                congestion_control = (uint)options.CongestionControl,
                metadata = arena.Metadata(options.Metadata, out nuint metadata),
                metadata_len = metadata,
            };
            ulong handle;
            Check(NativeMethods.trevrpc_channel_connect(Runtime, &native, &handle));
            var sink = new ChannelSink(this, handle);
            sinks.Add(handle, sink);
            return sink.Connected;
        }

        /// <summary>Ends every call and connection. Their tasks fail as cancelled.</summary>
        public void Dispose()
        {
            if (runtime == null)
            {
                return;
            }

            TrevrpcRuntime* disposed = Runtime;
            runtime = null;
            NativeMethods.trevrpc_runtime_free(disposed);

            var pending = new List<EventSink>(sinks.Values);
            sinks.Clear();
            foreach (EventSink sink in pending)
            {
                sink.Abandon();
            }
        }

        internal ulong StartCall(ulong channel, string method, byte[]? request, CallOptions? options, bool bidi)
        {
            options ??= new CallOptions();
            using var arena = new Arena();
            var native = new TrevrpcCallOptions
            {
                method = arena.Text(method),
                request_delivery = (uint)options.Requests,
                response_delivery = (uint)options.Responses,
                timeout_ms = Milliseconds(options.Timeout),
                metadata = arena.Metadata(options.Metadata, out nuint metadata),
                metadata_len = metadata,
            };
            ulong handle;
            Check(bidi
                ? NativeMethods.trevrpc_call_bidi(Runtime, channel, &native, &handle)
                : NativeMethods.trevrpc_call_unary(Runtime, channel, &native, arena.Bytes(request), &handle));
            return handle;
        }

        internal void Add(ulong handle, EventSink sink) => sinks.Add(handle, sink);

        internal void Remove(ulong handle) => sinks.Remove(handle);

        internal static void Check(TrevrpcResult result)
        {
            switch (result)
            {
                case TrevrpcResult.Ok:
                    return;
                case TrevrpcResult.InvalidArgument:
                    throw new ArgumentException("TrevRPC refused an argument.");
                default:
                    throw new InvalidOperationException("TrevRPC: " + result);
            }
        }

        private static uint Milliseconds(TimeSpan? time)
        {
            if (time == null)
            {
                return 0;
            }

            // 0 would mean none.
            return checked((uint)Math.Max(1, Math.Ceiling(time.Value.TotalMilliseconds)));
        }
    }

    /// <summary>What takes the events of a channel or a call.</summary>
    internal abstract unsafe class EventSink
    {
        internal abstract void Handle(TrevrpcEvent* received);

        /// <summary>Ends it without an event, because the client was disposed.</summary>
        internal abstract void Abandon();

        protected static RpcException Failure(TrevrpcEvent* ended)
        {
            var details = new StatusDetail[(int)ended->details_len];
            for (int i = 0; i < details.Length; i++)
            {
                TrevrpcBytes name, value;
                Client.Check(NativeMethods.trevrpc_event_detail(ended, (nuint)i, &name, &value));
                details[i] = new StatusDetail(Text(name), Span(value).ToArray());
            }

            string message = Text(new TrevrpcBytes { data = ended->data, len = ended->len });
            return new RpcException((StatusCode)ended->code, message, Metadata(ended), details);
        }

        protected static Dictionary<string, byte[]> Metadata(TrevrpcEvent* received)
        {
            var metadata = new Dictionary<string, byte[]>();
            for (nuint i = 0; i < received->metadata_len; i++)
            {
                TrevrpcBytes key, value;
                Client.Check(NativeMethods.trevrpc_event_metadata(received, i, &key, &value));
                metadata[Text(key)] = Span(value).ToArray();
            }

            return metadata;
        }

        protected static RpcException Disposed() =>
            new RpcException(StatusCode.Cancelled, "the client was disposed");

        private static ReadOnlySpan<byte> Span(TrevrpcBytes bytes) =>
            new ReadOnlySpan<byte>(bytes.data, (int)bytes.len);

        // Through a span, since GetString refuses the null pointer of an empty text.
        private static string Text(TrevrpcBytes bytes) => Encoding.UTF8.GetString(Span(bytes));
    }
}
