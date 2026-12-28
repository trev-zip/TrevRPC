#nullable enable

using System;
using System.Collections.Generic;
using System.Runtime.ExceptionServices;
using System.Threading.Tasks;
using TrevRpc.Native;

namespace TrevRpc
{
    /// <summary>A bidirectional-streaming call, whose handlers <see cref="Client.Poll"/> runs.</summary>
    public sealed unsafe class BidiCall
    {
        private readonly Client client;
        private readonly ulong handle;
        private readonly CallSink sink;
        private bool ended;

        internal BidiCall(Client client, ulong handle)
        {
            this.client = client;
            this.handle = handle;
            sink = new CallSink(this);
        }

        /// <summary>A message arrived.</summary>
        public event MessageHandler? Message;

        /// <summary>
        /// The call took messages again after <see cref="TrySend"/> returned false. It may be full
        /// again since.
        /// </summary>
        public event Action? SendReady;

        /// <summary>The server sent response headers, before its first message.</summary>
        public event Action<IReadOnlyDictionary<string, byte[]>>? Headers;

        /// <summary>
        /// Ends with the call: with its trailing metadata, or with an <see cref="RpcException"/>
        /// when the call failed or was cancelled.
        /// </summary>
        public Task<IReadOnlyDictionary<string, byte[]>> Completion => sink.Completion.Task;

        internal EventSink Sink => sink;

        /// <summary>
        /// Sends an encoded message, which is copied, and never waits: it returns false when the
        /// call has not opened yet, which takes a moment, has no room for the message, or has ended.
        /// </summary>
        public bool TrySend(ReadOnlySpan<byte> message, MessageOptions options = default)
        {
            var native = new TrevrpcMessageOptions
            {
                group = options.Group,
                layer = options.Layer,
                has_urgency = options.Urgency.HasValue ? 1u : 0u,
                urgency = options.Urgency.GetValueOrDefault(),
            };
            TrevrpcResult result;
            fixed (byte* data = message)
            {
                var bytes = new TrevrpcBytes { data = data, len = (nuint)message.Length };
                result = NativeMethods.trevrpc_call_send(client.Queue, handle, bytes, &native);
            }

            if (result == TrevrpcResult.WouldBlock || result == TrevrpcResult.Ended)
            {
                return false;
            }

            Client.Check(result);
            return true;
        }

        /// <summary>
        /// Abandons the droppable messages of the groups below <paramref name="beforeGroup"/> that
        /// are not fully sent yet. Call it before sending newer state, and give every message of
        /// the call a group.
        /// </summary>
        public void Supersede(ulong beforeGroup) =>
            NativeMethods.trevrpc_call_supersede(client.Queue, handle, beforeGroup, 0);

        /// <summary>Finishes the requests, after the messages that were sent.</summary>
        public void Finish() => NativeMethods.trevrpc_call_finish(client.Queue, handle);

        public void Cancel()
        {
            ended = true;
            NativeMethods.trevrpc_call_cancel(client.Queue, handle);
        }

        private sealed class CallSink : EventSink
        {
            private readonly BidiCall call;

            internal CallSink(BidiCall call) => this.call = call;

            internal TaskCompletionSource<IReadOnlyDictionary<string, byte[]>> Completion { get; } =
                new TaskCompletionSource<IReadOnlyDictionary<string, byte[]>>();

            internal override void Handle(TrevrpcEvent* received)
            {
                switch (received->kind)
                {
                    case TrevrpcEventKind.Readable:
                        Receive();
                        break;
                    case TrevrpcEventKind.SendReady:
                        call.SendReady?.Invoke();
                        break;
                    case TrevrpcEventKind.Headers:
                        call.Headers?.Invoke(Metadata(received->headers, received->headers_len));
                        break;
                    case TrevrpcEventKind.CallEnded:
                        call.client.Remove(call.handle);
                        if (received->code == 0)
                        {
                            Completion.TrySetResult(Metadata(received->trailers, received->trailers_len));
                        }
                        else
                        {
                            Completion.TrySetException(Failure(received));
                        }

                        break;
                }
            }

            private void Receive()
            {
                TrevrpcMessages messages;
                Client.Check(NativeMethods.trevrpc_call_receive(call.client.Queue, call.handle, &messages));
                ExceptionDispatchInfo? failure = null;
                try
                {
                    // A handler may dispose the client or cancel the call, after which it hears no more.
                    for (nuint i = 0; i < messages.len && !call.ended; i++)
                    {
                        try
                        {
                            call.Message?.Invoke(Span(messages.items[i].body));
                        }
                        catch (Exception exception)
                        {
                            failure ??= ExceptionDispatchInfo.Capture(exception);
                        }
                    }
                }
                finally
                {
                    NativeMethods.trevrpc_messages_release(&messages);
                }

                failure?.Throw();
            }

            internal override void Abandon()
            {
                call.ended = true;
                Completion.TrySetException(Disposed());
            }
        }
    }
}
