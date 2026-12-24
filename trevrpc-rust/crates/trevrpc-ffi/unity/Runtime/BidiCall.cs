#nullable enable

using System;
using System.Collections.Generic;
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
        /// call has no room for it, or has ended.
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
                result = NativeMethods.trevrpc_call_send(client.Runtime, handle, bytes, &native);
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
            NativeMethods.trevrpc_call_supersede(client.Runtime, handle, beforeGroup, 0);

        /// <summary>Finishes the requests, after the messages that were sent.</summary>
        public void Finish() => NativeMethods.trevrpc_call_finish(client.Runtime, handle);

        public void Cancel() => NativeMethods.trevrpc_call_cancel(client.Runtime, handle);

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
                    case TrevrpcEventKind.Message:
                        call.Message?.Invoke(new ReadOnlySpan<byte>(received->data, (int)received->len));
                        break;
                    case TrevrpcEventKind.SendReady:
                        call.SendReady?.Invoke();
                        break;
                    case TrevrpcEventKind.Headers:
                        call.Headers?.Invoke(Metadata(received));
                        break;
                    case TrevrpcEventKind.CallEnded:
                        call.client.Remove(call.handle);
                        if (received->code == 0)
                        {
                            Completion.TrySetResult(Metadata(received));
                        }
                        else
                        {
                            Completion.TrySetException(Failure(received));
                        }

                        break;
                }
            }

            internal override void Abandon() => Completion.TrySetException(Disposed());
        }
    }
}
