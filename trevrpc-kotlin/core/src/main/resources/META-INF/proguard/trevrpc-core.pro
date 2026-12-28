# The native library looks these up by name.
-keep class zip.trev.trevrpc.Native { native <methods>; }
-keep interface zip.trev.trevrpc.UnaryCallback { *; }
-keep interface zip.trev.trevrpc.SignalCallback { *; }
-keep interface zip.trev.trevrpc.DoneCallback { *; }
-keep interface zip.trev.trevrpc.ServerVerifier { java.lang.String verify(byte[][], java.lang.String); }
