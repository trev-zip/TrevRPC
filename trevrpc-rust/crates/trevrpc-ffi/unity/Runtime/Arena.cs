#nullable enable

using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Text;
using TrevRpc.Native;

namespace TrevRpc
{
    /// <summary>Native memory for the arguments of one native call.</summary>
    internal sealed unsafe class Arena : IDisposable
    {
        private readonly List<IntPtr> blocks = new List<IntPtr>();

        public TrevrpcBytes Bytes(byte[]? value)
        {
            if (value == null || value.Length == 0)
            {
                return default;
            }

            IntPtr block = Allocate(value.Length);
            Marshal.Copy(value, 0, block, value.Length);
            return new TrevrpcBytes { data = (byte*)block, len = (nuint)value.Length };
        }

        public TrevrpcBytes Text(string? value) =>
            Bytes(value == null ? null : Encoding.UTF8.GetBytes(value));

        public TrevrpcMetadata* Metadata(IReadOnlyDictionary<string, byte[]>? metadata, out nuint count)
        {
            count = 0;
            if (metadata == null || metadata.Count == 0)
            {
                return null;
            }

            var entries = (TrevrpcMetadata*)Allocate(sizeof(TrevrpcMetadata) * metadata.Count);
            foreach (KeyValuePair<string, byte[]> entry in metadata)
            {
                entries[count++] = new TrevrpcMetadata { key = Text(entry.Key), value = Bytes(entry.Value) };
            }

            return entries;
        }

        public void Dispose()
        {
            foreach (IntPtr block in blocks)
            {
                Marshal.FreeHGlobal(block);
            }

            blocks.Clear();
        }

        private IntPtr Allocate(int size)
        {
            IntPtr block = Marshal.AllocHGlobal(size);
            blocks.Add(block);
            return block;
        }
    }
}
