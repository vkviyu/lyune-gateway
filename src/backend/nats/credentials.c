// nats.c owns NKey decoding and credential file handling. Use OpenSSL for
// the Ed25519 nonce signature so every build uses the same crypto provider.
#include "crypto.h"
#include <openssl/crypto.h>
#include <openssl/evp.h>

natsStatus natsCrypto_Init(void) {
    return OPENSSL_init_crypto(0, NULL) == 1 ? NATS_OK : NATS_ERR;
}

natsStatus natsCrypto_Sign(const unsigned char *seed,
                           const unsigned char *input, int input_len,
                           unsigned char signature[NATS_CRYPTO_SIGN_BYTES]) {
    if (!seed || !input || input_len < 0 || !signature)
        return NATS_INVALID_ARG;

    // Ed25519 uses a 32-byte raw private seed and a one-shot operation.
    EVP_PKEY *key = EVP_PKEY_new_raw_private_key_ex(NULL, "ED25519", NULL, seed, 32);
    if (!key)
        return NATS_ERR;

    EVP_MD_CTX *ctx = EVP_MD_CTX_new();
    size_t len = NATS_CRYPTO_SIGN_BYTES;
    int ok = ctx &&
             EVP_DigestSignInit(ctx, NULL, NULL, NULL, key) == 1 &&
             EVP_DigestSign(ctx, signature, &len, input, (size_t)input_len) == 1 &&
             len == NATS_CRYPTO_SIGN_BYTES;
    EVP_MD_CTX_free(ctx);
    EVP_PKEY_free(key);
    return ok ? NATS_OK : NATS_ERR;
}

void natsCrypto_Clear(void *mem, int len) {
    if (mem && len > 0)
        OPENSSL_cleanse(mem, (size_t)len);
}
