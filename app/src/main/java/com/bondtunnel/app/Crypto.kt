package com.bondtunnel.app

import java.security.SecureRandom
import javax.crypto.Cipher
import javax.crypto.SecretKeyFactory
import javax.crypto.spec.IvParameterSpec
import javax.crypto.spec.PBEKeySpec
import javax.crypto.spec.SecretKeySpec

/** Must match bond.py: PBKDF2-HMAC-SHA256(passphrase, "bondtunnel-v1", 20000, 32 bytes). */
object KeyDerivation {
    private val SALT = "bondtunnel-v1".toByteArray(Charsets.UTF_8)

    fun derive(passphrase: String): ByteArray {
        val spec = PBEKeySpec(passphrase.toCharArray(), SALT, 20000, 256)
        return SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).encoded
    }
}

/**
 * Wire format (matches bond.py):  nonce(12) | ChaCha20-Poly1305(plain) | tag(16)
 * Nonce = role byte + 3 random bytes + 8-byte big-endian counter.
 * Not thread-safe: use from the single protocol thread only.
 */
class PacketCrypto(passphrase: String, private val role: Byte) {
    companion object {
        const val NONCE_LEN = 12
        const val TAG_LEN = 16
        const val OVERHEAD = NONCE_LEN + TAG_LEN

        private fun newCipher(): Cipher = try {
            Cipher.getInstance("ChaCha20-Poly1305")
        } catch (e: Exception) {
            Cipher.getInstance("ChaCha20/Poly1305/NoPadding")
        }
    }

    private val key = SecretKeySpec(KeyDerivation.derive(passphrase), "ChaCha20")
    private val enc = newCipher()
    private val dec = newCipher()
    private val random = ByteArray(3).also { SecureRandom().nextBytes(it) }
    private var counter = 0L

    fun seal(plain: ByteArray): ByteArray {
        counter++
        val nonce = ByteArray(NONCE_LEN)
        nonce[0] = role
        nonce[1] = random[0]
        nonce[2] = random[1]
        nonce[3] = random[2]
        for (i in 0 until 8) {
            nonce[4 + i] = (counter ushr (56 - 8 * i)).toByte()
        }
        enc.init(Cipher.ENCRYPT_MODE, key, IvParameterSpec(nonce))
        val ct = enc.doFinal(plain)
        val out = ByteArray(NONCE_LEN + ct.size)
        System.arraycopy(nonce, 0, out, 0, NONCE_LEN)
        System.arraycopy(ct, 0, out, NONCE_LEN, ct.size)
        return out
    }

    /** Returns the plaintext, or null if the packet is forged, corrupted or uses another key. */
    fun open(data: ByteArray, len: Int): ByteArray? {
        if (len < OVERHEAD + Wire.HDR_LEN) return null
        return try {
            dec.init(Cipher.DECRYPT_MODE, key, IvParameterSpec(data.copyOfRange(0, NONCE_LEN)))
            dec.doFinal(data, NONCE_LEN, len - NONCE_LEN)
        } catch (e: Exception) {
            null
        }
    }
}
