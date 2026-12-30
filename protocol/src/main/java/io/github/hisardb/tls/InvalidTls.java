package io.github.hisardb.tls;

import java.security.GeneralSecurityException;

/** The files with a certificate, its key and the CAs cannot be used. The message says why, and nothing of the key. */
public final class InvalidTls extends GeneralSecurityException {
    private static final long serialVersionUID = 1;

    public InvalidTls(String message) {
        super(message);
    }
}
