package zip.trev.trevrpc

import android.net.http.X509TrustManagerExtensions
import java.io.ByteArrayInputStream
import java.security.KeyStore
import java.security.cert.CertificateException
import java.security.cert.CertificateFactory
import java.security.cert.X509Certificate
import javax.net.ssl.TrustManagerFactory
import javax.net.ssl.X509TrustManager

/** Decides which servers a channel trusts. */
fun interface ServerVerifier {
    /**
     * Returns null to trust [chain], the server's certificate and those it sent with it, in DER, or
     * else why not. The caller has checked that the certificate is for [host]. It must not throw, and
     * holds up a network thread while it runs.
     */
    fun verify(
        chain: Array<ByteArray>,
        host: String,
    ): String?

    companion object {
        /**
         * Trusts the servers that the platform does. On Android that follows the application's
         * [network security configuration](https://developer.android.com/privacy-and-security/security-config),
         * with its certificates and pins.
         */
        val PLATFORM: ServerVerifier =
            object : ServerVerifier {
                // Reading the platform's certificates takes a while, so the first connection does it.
                private val verifier by lazy { platform() }

                override fun verify(
                    chain: Array<ByteArray>,
                    host: String,
                ): String? = verifier.verify(chain, host)
            }

        /** Trusts the servers that [trustManager] does, which does not get to know their names. */
        fun of(trustManager: X509TrustManager): ServerVerifier = verifier { chain, _ -> trustManager.checkServerTrusted(chain, AUTH_TYPE) }

        /** Trusts only servers whose certificate one of [certificates] issued, or is. */
        fun trusting(vararg certificates: X509Certificate): ServerVerifier {
            val store = KeyStore.getInstance(KeyStore.getDefaultType())
            store.load(null, null)
            certificates.forEachIndexed { index, certificate -> store.setCertificateEntry("$index", certificate) }
            return of(trustManager(store))
        }
    }
}

/** TLS 1.3 names no key exchange with the certificate, for which Java says this. */
private const val AUTH_TYPE = "UNKNOWN"

private fun platform(): ServerVerifier {
    val trustManager = trustManager(null)
    val isAndroid = System.getProperty("java.vm.name") == "Dalvik"
    return if (isAndroid) AndroidVerifier(trustManager) else ServerVerifier.of(trustManager)
}

/** The trust manager for the certificates of [store], or for the platform's. */
private fun trustManager(store: KeyStore?): X509TrustManager {
    val factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm())
    factory.init(store)
    return factory.trustManagers.filterIsInstance<X509TrustManager>().first()
}

/** Only this checks the domains and pins of a network security configuration, as it gets the host. */
private class AndroidVerifier(
    trustManager: X509TrustManager,
) : ServerVerifier {
    private val extensions = X509TrustManagerExtensions(trustManager)
    private val verifier = verifier { chain, host -> extensions.checkServerTrusted(chain, AUTH_TYPE, host) }

    override fun verify(
        chain: Array<ByteArray>,
        host: String,
    ): String? = verifier.verify(chain, host)
}

/** A verifier that trusts the chains for which [check] does not throw. */
private fun verifier(check: (Array<X509Certificate>, String) -> Unit): ServerVerifier =
    ServerVerifier { chain, host ->
        try {
            val factory = CertificateFactory.getInstance("X.509")
            val certificates = chain.map { factory.generateCertificate(ByteArrayInputStream(it)) as X509Certificate }
            check(certificates.toTypedArray(), host)
            null
        } catch (error: CertificateException) {
            error.message ?: error.toString()
        } catch (error: RuntimeException) {
            error.message ?: error.toString()
        }
    }
