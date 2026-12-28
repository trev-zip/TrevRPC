package zip.trev.trevrpc

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network

/**
 * Calls [RpcChannel.networkChanged] whenever the device's default network changes, such as from Wi-Fi to
 * mobile data, until the channel or the returned object is closed. The application needs the permission
 * `android.permission.ACCESS_NETWORK_STATE`.
 */
fun RpcChannel.followNetwork(context: Context): AutoCloseable = NetworkFollower(context, this).also(::own)

private class NetworkFollower(
    context: Context,
    private val channel: RpcChannel,
) : ConnectivityManager.NetworkCallback(),
    AutoCloseable {
    private val connectivity = context.getSystemService(ConnectivityManager::class.java)
    private var network: Network? = null
    private var isClosed = false

    init {
        connectivity.registerDefaultNetworkCallback(this)
    }

    /** The first is the network there was already, and one network may be reported more than once. */
    override fun onAvailable(network: Network) {
        val previous = this.network
        this.network = network
        if (previous != null && previous != network) channel.networkChanged()
    }

    @Synchronized
    override fun close() {
        if (isClosed) return
        isClosed = true
        connectivity.unregisterNetworkCallback(this)
    }
}
