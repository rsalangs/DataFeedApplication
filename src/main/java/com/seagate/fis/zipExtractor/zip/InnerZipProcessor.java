package com.seagate.fis.zipExtractor.zip;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Encodes bytes from an inner ZIP stream as Base64 text.
 *
 * <p>The text representation allows binary archive data to be carried
 * in a JSON payload.</p>
 *
 * @author Rolando Salangsang
 * @since 0.3.0
 */
public class InnerZipProcessor {

    public static String encodeZipToBase64(InputStream zipStream) throws IOException {
        try (ByteArrayOutputStream out = new ByteArrayOutputStream();
             OutputStream base64Out = Base64.getEncoder().wrap(out)) {

            byte[] buffer = new byte[8192];
            int bytesRead;
            while ((bytesRead = zipStream.read(buffer)) != -1) {
                base64Out.write(buffer, 0, bytesRead);
            }
            base64Out.flush();
            return out.toString(StandardCharsets.UTF_8);
        }
    }
}

