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
        private readonly Dictionary<(string, bool, Delivery, Delivery), IntPtr> methods =
            new Dictionary<(string, bool, Delivery, Delivery), IntPtr>();
        private TrevrpcRuntime* runtime;
        private TrevrpcQueue* queue;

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

            queue = NativeMethods.trevrpc_queue_new(runtime);
        }

        internal TrevrpcQueue* Queue
        {
            get
            {
                if (Thread.CurrentThread.ManagedThreadId != thread)
                {
                    throw new InvalidOperationException("A TrevRPC client belongs to the thread that made it.");
                }

                if (queue == null)
                {
                    throw new ObjectDisposedException(nameof(Client));
                }

                return queue;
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
                Check(NativeMethods.trevrpc_queue_poll(Queue, events, Batch, 0, &count));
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

                if (count < Batch || queue == null)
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
                transport = (uint)(options.QuicOnly ? Transport.Quic : Transport.Auto),
                congestion_control = (uint)options.CongestionControl,
                metadata = arena.Metadata(options.Metadata, out nuint metadata),
                metadata_len = metadata,
            };
            ulong handle;
            Check(NativeMethods.trevrpc_channel_connect(Queue, &native, &handle));
            var sink = new ChannelSink(this, handle);
            sinks.Add(handle, sink);
            return sink.Connected;
        }

        /// <summary>Ends every call and connection. Their tasks fail as cancelled.</summary>
        public void Dispose()
        {
            if (queue == null)
            {
                return;
            }

            TrevrpcQueue* disposed = Queue;
            queue = null;
            NativeMethods.trevrpc_queue_free(disposed);
            NativeMethods.trevrpc_runtime_free(runtime);
            runtime = null;
            foreach (IntPtr method in methods.Values)
            {
                NativeMethods.trevrpc_method_free((TrevrpcMethod*)method);
            }

            methods.Clear();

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
            TrevrpcMethod* called = Method(method, bidi, options.Requests, options.Responses);
            using var arena = new Arena();
            var native = new TrevrpcCallOptions
            {
                timeout_ms = Milliseconds(options.Timeout),
                metadata = arena.Metadata(options.Metadata, out nuint metadata),
                metadata_len = metadata,
            };
            ulong handle;
            Check(NativeMethods.trevrpc_call_start(Queue, channel, called, arena.Bytes(request), &native, &handle));
            return handle;
        }

        // A game has few methods, which it calls again and again.
        private TrevrpcMethod* Method(string path, bool bidi, Delivery requests, Delivery responses)
        {
            var key = (path, bidi, requests, responses);
            if (methods.TryGetValue(key, out IntPtr known))
            {
                return (TrevrpcMethod*)known;
            }

            using var arena = new Arena();
            var native = new TrevrpcMethodOptions
            {
                path = arena.Text(path),
                kind = (uint)(bidi ? MethodKind.BidirectionalStreaming : MethodKind.Unary),
                request_delivery = (uint)requests,
                response_delivery = (uint)responses,
            };
            TrevrpcMethod* made;
            Check(NativeMethods.trevrpc_method_new(&native, &made));
            methods.Add(key, (IntPtr)made);
            return made;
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
                TrevrpcMetadata detail = ended->details[i];
                details[i] = new StatusDetail(Text(detail.key), Span(detail.value).ToArray());
            }

            Dictionary<string, byte[]> trailers = Metadata(ended->trailers, ended->trailers_len);
            return new RpcException((StatusCode)ended->code, Text(ended->text), trailers, details);
        }

        protected static Dictionary<string, byte[]> Metadata(TrevrpcMetadata* entries, nuint count)
        {
            var metadata = new Dictionary<string, byte[]>();
            for (nuint i = 0; i < count; i++)
            {
                metadata[Text(entries[i].key)] = Span(entries[i].value).ToArray();
            }

            return metadata;
        }

        protected static RpcException Disposed() =>
            new RpcException(StatusCode.Cancelled, "the client was disposed");

        protected static ReadOnlySpan<byte> Span(TrevrpcBytes bytes) =>
            new ReadOnlySpan<byte>(bytes.data, (int)bytes.len);

        // Through a span, since GetString refuses the null pointer of an empty text.
        private static string Text(TrevrpcBytes bytes) => Encoding.UTF8.GetString(Span(bytes));
    }
}
