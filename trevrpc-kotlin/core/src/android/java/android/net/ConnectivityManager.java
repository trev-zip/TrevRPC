package android.net;

public class ConnectivityManager {
    public static class NetworkCallback {
        public void onAvailable(Network network) {}

        public void onLost(Network network) {}
    }

    public void requestNetwork(NetworkRequest request, NetworkCallback networkCallback) {
        throw new UnsupportedOperationException();
    }

    public void registerDefaultNetworkCallback(NetworkCallback networkCallback) {
        throw new UnsupportedOperationException();
    }

    public void unregisterNetworkCallback(NetworkCallback networkCallback) {
        throw new UnsupportedOperationException();
    }
}
