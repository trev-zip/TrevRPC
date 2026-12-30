package zip.trev.trevrpc

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest

/**
 * Calls [RpcChannel.networkChanged] whenever the device's default network changes, such as from Wi-Fi to
 * mobile data, until the channel or the returned object is closed. The application needs the permission
 * `android.permission.ACCESS_NETWORK_STATE`.
 *
 * With [RpcChannelOptions.multipath], it also asks Android to keep mobile data up while another network is
 * the default, and has the channel keep a backup path over it (see [RpcChannel.setBackupNetworks]). That
 * needs the permission `android.permission.CHANGE_NETWORK_STATE` too. Under a VPN that the application may
 * not bypass, Android refuses it the backup path, and the channel goes on without one.
 */
fun RpcChannel.followNetwork(context: Context): AutoCloseable = NetworkFollower(context, this).also(::own)

private val MOBILE_DATA: NetworkRequest by lazy {
    NetworkRequest
        .Builder()
        .addTransportType(NetworkCapabilities.TRANSPORT_CELLULAR)
        .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
        .build()
}

private class NetworkFollower(
    context: Context,
    private val channel: RpcChannel,
) : ConnectivityManager.NetworkCallback(),
    AutoCloseable {
    private val connectivity = context.getSystemService(ConnectivityManager::class.java)
    private var network: Network? = null
    private val mobileData = if (channel.multipath) MobileData() else null
    private var isClosed = false

    init {
        // First, as it throws without its permission.
        mobileData?.let { connectivity.requestNetwork(MOBILE_DATA, it) }
        try {
            connectivity.registerDefaultNetworkCallback(this)
        } catch (error: RuntimeException) {
            mobileData?.let(connectivity::unregisterNetworkCallback)
            throw error
        }
    }

    /** The first is the network there was already, and one network may be reported more than once. */
    @Synchronized
    override fun onAvailable(network: Network) {
        val previous = this.network
        this.network = network
        if (previous == network || isClosed) return
        if (previous != null) channel.networkChanged()
        updateBackup()
    }

    /** Mobile data is no backup for itself, and none is kept once this is closed. */
    @Synchronized
    private fun updateBackup() {
        if (isClosed) return
        val backup = mobileData?.network?.takeIf { it != network }
        if (mobileData != null) {
            channel.setBackupNetworks(*listOfNotNull(backup?.networkHandle).toLongArray())
        }
    }

    /** Keeps mobile data up for as long as it is registered. */
    private inner class MobileData : ConnectivityManager.NetworkCallback() {
        var network: Network? = null
            private set

        override fun onAvailable(network: Network) = update(network)

        override fun onLost(network: Network) {
            if (this.network == network) update(null)
        }

        private fun update(network: Network?) =
            synchronized(this@NetworkFollower) {
                this.network = network
                updateBackup()
            }
    }

    @Synchronized
    override fun close() {
        if (isClosed) return
        isClosed = true
        connectivity.unregisterNetworkCallback(this)
        if (mobileData != null) {
            connectivity.unregisterNetworkCallback(mobileData)
            // Android no longer tells when it is lost. A channel that is closing may need its path to tell
            // the server so, and ends it by itself.
            if (!channel.isClosed) channel.setBackupNetworks()
        }
    }
}
