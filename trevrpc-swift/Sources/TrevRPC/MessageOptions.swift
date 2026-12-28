// The tags of the messages a call sends on message streams, and the filters a supersede selects
// them by. See Message Streams in the protocol specification.

internal import TrevRPCNative

/// The options of one request message of a droppable or unreliable direction: a tag, its group and
/// layer, by which a supersede can abandon some of the unfinished messages instead of all of them
/// (see ``SupersedeFilter``), and a priority of its own. They stay with the sender and are never
/// sent. The default value, which every message has unless it is sent with others, is group 0 and
/// layer 0, with the call's priority.
///
/// Send a message with options with `send(_:options:)` on a client-streaming or bidirectional call.
public struct MessageOptions: Sendable, Hashable {
    /// Says which independently usable run of messages the message belongs to, such as a group of
    /// pictures, which begins with a keyframe that nothing before it is needed to decode. Groups are
    /// meant to increase: ``SupersedeFilter/beforeGroup(_:)`` abandons the messages of the groups
    /// below one.
    public var group: UInt64
    /// Says how much the other messages depend on the message: 0 for the base, which the others
    /// need, and higher for messages fewer others need, such as the frames of a temporal layer that
    /// no other frame refers to. ``SupersedeFilter/fromLayer(_:)`` abandons the messages of a layer
    /// and above.
    public var layer: UInt8
    /// Gives the message's stream an urgency of its own instead of the call's, from 0, most urgent,
    /// to 7, least urgent, with the meaning of ``Priority/urgency``: larger values count as 7. Use
    /// it for a message that should go ahead of the ones the call queued before it, such as a
    /// keyframe or an audio frame among video frames. The stream keeps the call's incremental flag
    /// (incremental for a call without a priority, as RFC 9218 ranks it), so the messages of one
    /// urgency still take turns or go one at a time as the call's would. Nil, the default, takes the
    /// call's priority.
    ///
    /// The call's priority is read when the message's stream opens, so a ``ServerStreamingCall/setPriority(_:)``
    /// made while the message waits moves the messages without an urgency of their own, and never
    /// one with it.
    ///
    /// It matters only to a message that goes on a message stream: datagrams, and the messages on the
    /// call's own stream, ignore it.
    public var urgency: UInt8?

    public init(group: UInt64 = 0, layer: UInt8 = 0, urgency: UInt8? = nil) {
        self.group = group
        self.layer = layer
        self.urgency = urgency
    }

    var native: TrvMessageOptions {
        TrvMessageOptions(
            group: group, layer: layer, has_urgency: urgency != nil, urgency: min(urgency ?? 0, 7))
    }
}

/// Selects which unfinished request messages a supersede abandons, by their ``MessageOptions``. A
/// supersede given several abandons the messages that any of them selects, and one given none
/// abandons every unfinished message, whatever its tag.
public enum SupersedeFilter: Sendable, Hashable {
    /// Selects the messages whose group is below the given one. Superseding with it right before the
    /// first message of a new group, such as a keyframe, abandons what is left of the older groups
    /// without touching the messages of that group, or of later groups, that are still being written.
    ///
    /// Unlike the other filters, it lasts: the call also drops every message of a group below the
    /// given one that it sends on a message stream afterwards, so a message of an older group that
    /// the application held back, in a buffer or a queue of its own, does not go out after the
    /// supersede either. A send of such a message succeeds as if it went out, since a superseded
    /// message is not an error. A call that supersedes by group should therefore tag every message:
    /// an untagged one is group 0, which any `.beforeGroup` above 0 drops. A lower `.beforeGroup`
    /// later does not lower what an earlier one set. Messages that go out as datagrams, or on the
    /// call's stream, are not affected.
    case beforeGroup(UInt64)
    /// Selects the messages whose layer is the given one or higher, in every group. Superseding with
    /// it sheds the messages that fewer others depend on and keeps the lower layers, such as the base
    /// layer of a video, decodable. `.fromLayer(0)` selects every message.
    case fromLayer(UInt8)

    var native: TrvFilter {
        switch self {
        case .beforeGroup(let group): TrvFilter(layer: false, value: group)
        case .fromLayer(let layer): TrvFilter(layer: true, value: UInt64(layer))
        }
    }
}
