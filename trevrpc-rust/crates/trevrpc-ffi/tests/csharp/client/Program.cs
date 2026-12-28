// Drives the Unity package's API against an Echo server (interop/proto), as a game would: a loop of
// frames on one thread, which polls once per frame.
//
// usage: Client URL ROOTS.pem

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using TrevRpc;

const string Echo = "/trevrpc.interop.v1.Echo/";
const string Droppable = "/trevrpc.interop.v1.DroppableEcho/Bidi";
int mainThread = Environment.CurrentManagedThreadId;

var client = new Client();
var options = new ChannelOptions
{
    ServerName = "localhost",
    RootCertificates = File.ReadAllBytes(args[1]),
    QuicOnly = true,
    // The C client sends with Cubic, the default.
    CongestionControl = CongestionControl.Bbr3,
};

Expect(Fails(client.ConnectAsync("http://nowhere")).Code == StatusCode.InvalidArgument);

// An await in the game's code resumes on the game's thread, inside a poll.
var channel = Run(Connect());
async Task<Channel> Connect()
{
    Channel connected = await client.ConnectAsync(args[0], options);
    Expect(Environment.CurrentManagedThreadId == mainThread);
    return connected;
}

Expect(Text(Run(channel.UnaryAsync(Echo + "Unary", Request("hello")))) == "hello");
Expect(Fails(channel.UnaryAsync(Echo + "Missing", Request(""))).Code == StatusCode.Unimplemented);

// `fail_code: 8`, which the server answers with a RetryInfo.
RpcException exhausted = Fails(channel.UnaryAsync(Echo + "Unary", new byte[] { 0x18, 8 }));
Expect(exhausted.Code == StatusCode.ResourceExhausted);
Expect(exhausted.Details.Single().TypeName == "google.rpc.RetryInfo");

// Metadata, on a call that streams.
var metadata = new Dictionary<string, byte[]> { ["interop-header"] = Encoding.UTF8.GetBytes("h") };
BidiCall call = channel.Bidi(Echo + "Bidi", new CallOptions { Metadata = metadata });
var received = new List<string>();
string? header = null;
call.Headers += headers => header = Encoding.UTF8.GetString(headers["interop-header"]);
call.Message += message => received.Add(Text(message));
for (int i = 0; i < 10; i++)
{
    Send(call, Request("message " + i));
}

call.Finish();
IReadOnlyDictionary<string, byte[]> trailers = Run(call.Completion);
Expect(header == "h" && Encoding.UTF8.GetString(trailers["interop-trailer"]) == "h");
Expect(received.SequenceEqual(Enumerable.Range(0, 10).Select(i => "message " + i)));
Expect(!call.TrySend(Request("late")));

// Game state, where each frame's replaces the one before.
var delivery = new CallOptions { Requests = Delivery.Droppable, Responses = Delivery.Droppable };
BidiCall state = channel.Bidi(Droppable, delivery);
ulong newest = 0;
int states = 0;
state.Message += message =>
{
    newest = Math.Max(newest, ulong.Parse(Text(message)));
    states++;
};
const ulong Frames = 120;
for (ulong tick = 1; tick <= Frames; tick++)
{
    state.Supersede(tick);

    // Refused while the call opens, for example.
    while (!state.TrySend(Request(tick.ToString()), new MessageOptions { Group = tick }))
    {
        Expect(!state.Completion.IsCompleted);
        Frame();
    }

    Frame();
}

state.Finish();
Run(state.Completion);
Expect(newest == Frames);
Console.WriteLine($"state: {states} of {Frames} frames arrived, the newest included");

// A handler that throws reaches the game loop, and breaks nothing.
BidiCall throwing = channel.Bidi(Echo + "Bidi");
throwing.Message += _ => throw new InvalidDataException("from the handler");
Send(throwing, Request("x"));
bool thrown = false;
var waiting = Stopwatch.StartNew();
while (!thrown)
{
    Expect(waiting.Elapsed < TimeSpan.FromSeconds(10));
    try
    {
        Frame();
    }
    catch (InvalidDataException)
    {
        thrown = true;
    }
}

Expect(thrown);
throwing.Cancel();
Expect(Fails(throwing.Completion).Code == StatusCode.Cancelled);

// Another thread is told off instead of racing.
Expect(Task.Run(() => Throws<InvalidOperationException>(() => channel.Bidi(Echo + "Bidi"))).Result);

// Disposed in the middle of a call, from a handler, as when the game leaves the scene.
BidiCall last = channel.Bidi(Echo + "Bidi");
last.Message += _ => client.Dispose();
Send(last, Request("bye"));
Expect(Fails(last.Completion).Code == StatusCode.Cancelled);
Expect(Throws<ObjectDisposedException>(() => client.Poll()));
client.Dispose();
Console.WriteLine("ok");
return 0;

// Sends a message once the call has opened and has room.
void Send(BidiCall to, byte[] message)
{
    while (!to.TrySend(message))
    {
        Expect(!to.Completion.IsCompleted);
        Frame();
    }
}

void Frame()
{
    client.Poll();
    Thread.Sleep(2);
}

T Run<T>(Task<T> task)
{
    var watch = Stopwatch.StartNew();
    while (!task.IsCompleted)
    {
        Expect(watch.Elapsed < TimeSpan.FromSeconds(10));
        Frame();
    }

    return task.GetAwaiter().GetResult();
}

RpcException Fails<T>(Task<T> task)
{
    try
    {
        Run(task);
    }
    catch (RpcException exception)
    {
        return exception;
    }

    throw new InvalidOperationException("the call succeeded");
}

static bool Throws<T>(Action action)
    where T : Exception
{
    try
    {
        action();
        return false;
    }
    catch (T)
    {
        return true;
    }
}

// An EchoRequest {message, count: 1}, whose message is short.
static byte[] Request(string message)
{
    byte[] text = Encoding.UTF8.GetBytes(message);
    return new byte[] { 0x0a, (byte)text.Length }.Concat(text).Concat(new byte[] { 0x10, 1 }).ToArray();
}

// The message of an EchoResponse, which is short.
static string Text(ReadOnlySpan<byte> response) =>
    response.Length == 0 ? "" : Encoding.UTF8.GetString(response.Slice(2, response[1]));

static void Expect(
    bool condition,
    [System.Runtime.CompilerServices.CallerArgumentExpression(nameof(condition))] string what = "")
{
    if (!condition)
    {
        throw new InvalidOperationException("failed: " + what);
    }
}
