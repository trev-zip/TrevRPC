package zip.trev.trevrpc

/**
 * Options of one message of a [Delivery.DROPPABLE] or [Delivery.UNRELIABLE] direction. They stay with
 * the sender and are never sent.
 *
 * [group] and [layer] are the message's tag, by which a [SupersedeFilter] picks messages to abandon.
 * A group is an independently usable run of messages, such as a group of pictures that begins with a
 * keyframe, and groups are meant to increase. A layer, from 0 to 255, says how much the other messages
 * depend on this one: 0 for the base, and more for messages that fewer others need.
 *
 * [urgency] is that of the message's own stream, as [Priority.urgency]; null takes the call's, and
 * follows it when that changes.
 */
data class MessageOptions(
    val group: ULong = 0uL,
    val layer: Int = 0,
    val urgency: Int? = null,
) {
    init {
        require(layer in 0..MAX_LAYER) { "layer $layer is not in 0..$MAX_LAYER" }
        require(urgency == null || urgency >= 0) { "urgency $urgency is negative" }
    }

    companion object {
        /** The highest layer. */
        const val MAX_LAYER = 255

        /** Group 0 and layer 0, with the call's priority. */
        val NONE = MessageOptions()
    }
}

/** Selects which unfinished messages superseding abandons, by their [MessageOptions]. */
class SupersedeFilter private constructor(
    internal val kind: Long,
    internal val value: Long,
) {
    companion object {
        /**
         * Selects the messages whose group is below [group]. Superseding with it right before the first
         * message of a new group abandons what is left of the older ones.
         *
         * Unlike [fromLayer] it lasts: the sender also drops every message of an older group that it is
         * given afterwards. A call that supersedes by group should therefore tag every message.
         */
        fun beforeGroup(group: ULong) = SupersedeFilter(0, group.toLong())

        /**
         * Selects the messages whose layer is [layer] or higher, in every group, which sheds those that
         * fewer others depend on.
         */
        fun fromLayer(layer: Int): SupersedeFilter {
            require(layer in 0..MessageOptions.MAX_LAYER) { "layer $layer is not in 0..${MessageOptions.MAX_LAYER}" }
            return SupersedeFilter(1, layer.toLong())
        }
    }
}
