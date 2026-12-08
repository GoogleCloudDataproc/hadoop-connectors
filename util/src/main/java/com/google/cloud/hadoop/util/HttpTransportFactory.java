/*
 * Copyright 2015 Google Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.hadoop.util;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Strings.isNullOrEmpty;
import static java.util.Objects.requireNonNullElseGet;

import com.google.api.client.googleapis.GoogleUtils;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.flogger.GoogleLogger;
import java.io.IOException;
import java.io.InputStream;
import java.net.Authenticator;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.Proxy;
import java.net.Socket;
import java.net.SocketException;
import java.net.URI;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.time.Duration;
import javax.annotation.Nullable;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLSocketFactory;

/** Factory for creating HttpTransport types. */
public class HttpTransportFactory {
  private static final GoogleLogger logger = GoogleLogger.forEnclosingClass();

  /**
   * Create an {@link HttpTransport} with socketKeepAlive true
   *
   * @return The resulting HttpTransport.
   * @throws IllegalArgumentException If the proxy address is invalid.
   * @throws IOException If there is an issue connecting to Google's Certification server.
   */
  public static HttpTransport createHttpTransport() throws IOException {
    return createHttpTransport(
        /* proxyAddress= */ null, /* proxyUsername= */ null, /* proxyPassword= */ null);
  }

  /**
   * Create an {@link HttpTransport} based on a type class and an optional HTTP proxy.
   *
   * @param proxyAddress The HTTP proxy to use with the transport. Of the form hostname:port. If
   *     empty no proxy will be used.
   * @param proxyUsername The HTTP proxy username to use with the transport. If empty no proxy
   *     username will be used.
   * @param proxyPassword The HTTP proxy password to use with the transport. If empty no proxy
   *     password will be used.
   * @return The resulting HttpTransport.
   * @throws IllegalArgumentException If the proxy address is invalid.
   * @throws IOException If there is an issue connecting to Google's Certification server.
   */
  public static HttpTransport createHttpTransport(
      @Nullable String proxyAddress,
      @Nullable RedactedString proxyUsername,
      @Nullable RedactedString proxyPassword)
      throws IOException {
    return createHttpTransport(proxyAddress, proxyUsername, proxyPassword, /* readTimeout= */ null);
  }

  /**
   * Create an {@link HttpTransport} based on a type class, optional HTTP proxy and optional socket
   * read timeout.
   *
   * @param proxyAddress The HTTP proxy to use with the transport. Of the form hostname:port. If
   *     empty no proxy will be used.
   * @param proxyUsername The HTTP proxy username to use with the transport. If empty no proxy
   *     username will be used.
   * @param proxyPassword The HTTP proxy password to use with the transport. If empty no proxy
   *     password will be used.
   * @param readTimeout The socket read timeout to apply immediately on all HTTP requests. If empty,
   *     no socket read timeout will be applied.
   * @return The resulting HttpTransport.
   * @throws IllegalArgumentException If the proxy address is invalid.
   * @throws IOException If there is an issue connecting to Google's Certification server.
   */
  public static HttpTransport createHttpTransport(
      @Nullable String proxyAddress,
      @Nullable RedactedString proxyUsername,
      @Nullable RedactedString proxyPassword,
      @Nullable Duration readTimeout)
      throws IOException {
    return createHttpTransport(
        proxyAddress,
        proxyUsername,
        proxyPassword,
        readTimeout,
        /* useSystemDefaultTrustStore= */ false);
  }

  /**
   * Create an {@link HttpTransport} based on a type class, optional HTTP proxy, optional socket
   * read timeout and a choice of certificate trust store.
   *
   * @param proxyAddress The HTTP proxy to use with the transport. Of the form hostname:port. If
   *     empty no proxy will be used.
   * @param proxyUsername The HTTP proxy username to use with the transport. If empty no proxy
   *     username will be used.
   * @param proxyPassword The HTTP proxy password to use with the transport. If empty no proxy
   *     password will be used.
   * @param readTimeout The socket read timeout to apply immediately on all HTTP requests. If empty,
   *     no socket read timeout will be applied.
   * @param useSystemDefaultTrustStore When {@code true}, validate TLS certificates against the
   *     JVM's default trust store instead of Google's bundled certificate trust store. This is
   *     required for custom endpoints (e.g. Trusted Partner Cloud / non-default universe domains)
   *     whose CA is not part of Google's bundle. Default Google endpoints should pass {@code
   *     false}.
   * @return The resulting HttpTransport.
   * @throws IllegalArgumentException If the proxy address is invalid.
   * @throws IOException If there is an issue connecting to Google's Certification server.
   */
  public static HttpTransport createHttpTransport(
      @Nullable String proxyAddress,
      @Nullable RedactedString proxyUsername,
      @Nullable RedactedString proxyPassword,
      @Nullable Duration readTimeout,
      boolean useSystemDefaultTrustStore)
      throws IOException {
    logger.atFiner().log(
        "createHttpTransport(%s, %s, %s, %s, %s)",
        proxyAddress, proxyUsername, proxyPassword, readTimeout, useSystemDefaultTrustStore);
    checkArgument(
        proxyAddress != null || (proxyUsername == null && proxyPassword == null),
        "if proxyAddress is null then proxyUsername and proxyPassword should be null too");
    checkArgument(
        (proxyUsername == null) == (proxyPassword == null),
        "both proxyUsername and proxyPassword should be null or not null together");
    URI proxyUri = parseProxyAddress(proxyAddress);
    try {
      PasswordAuthentication proxyAuth =
          proxyUsername != null
              ? new PasswordAuthentication(
                  proxyUsername.value(), proxyPassword.value().toCharArray())
              : null;
      return createNetHttpTransport(proxyUri, proxyAuth, readTimeout, useSystemDefaultTrustStore);
    } catch (GeneralSecurityException e) {
      throw new IOException(e);
    }
  }

  /**
   * Create an {@link NetHttpTransport} for calling Google APIs with an optional HTTP proxy.
   *
   * @param proxyUri Optional HTTP proxy URI to use with the transport.
   * @param proxyAuth Optional HTTP proxy credentials to authenticate with the transport proxy.
   * @param readTimeout Optional socket read timeout to apply immediately on all HTTP requests.
   * @return The resulting HttpTransport.
   * @throws IllegalArgumentException If the proxy URI is invalid or uses an unsupported scheme.
   * @throws IOException If there is an issue connecting to Google's certification server.
   * @throws GeneralSecurityException If there is a security issue with the keystore.
   */
  public static NetHttpTransport createNetHttpTransport(
      @Nullable URI proxyUri,
      @Nullable PasswordAuthentication proxyAuth,
      @Nullable Duration readTimeout)
      throws IOException, GeneralSecurityException {
    return createNetHttpTransport(
        proxyUri, proxyAuth, readTimeout, /* useSystemDefaultTrustStore= */ false);
  }

  /**
   * Create an {@link NetHttpTransport} for calling Google APIs with an optional HTTP proxy and a
   * choice of certificate trust store.
   *
   * @param proxyUri Optional HTTP proxy URI to use with the transport.
   * @param proxyAuth Optional HTTP proxy credentials to authenticate with the transport proxy.
   * @param readTimeout Optional socket read timeout to apply immediately on all HTTP requests.
   * @param useSystemDefaultTrustStore When {@code true}, validate TLS certificates against the
   *     JVM's default trust store instead of Google's bundled certificate trust store.
   * @return The resulting HttpTransport.
   * @throws IllegalArgumentException If the proxy URI is invalid or uses an unsupported scheme.
   * @throws IOException If there is an issue connecting to Google's certification server.
   * @throws GeneralSecurityException If there is a security issue with the keystore.
   */
  public static NetHttpTransport createNetHttpTransport(
      @Nullable URI proxyUri,
      @Nullable PasswordAuthentication proxyAuth,
      @Nullable Duration readTimeout,
      boolean useSystemDefaultTrustStore)
      throws IOException, GeneralSecurityException {
    checkArgument(
        proxyUri != null || proxyAuth == null,
        "if proxyUri is null than proxyAuth should be null too");
    NetHttpTransport transport =
        createNetHttpTransportBuilder(proxyUri, readTimeout, useSystemDefaultTrustStore).build();

    if (proxyAuth != null) {
      // Enable "Basic" authentication on JDK 8+
      System.setProperty("jdk.http.auth.tunneling.disabledSchemes", "");
      Authenticator.setDefault(
          new Authenticator() {
            @Nullable
            @Override
            protected PasswordAuthentication getPasswordAuthentication() {
              if (getRequestorType() == RequestorType.PROXY
                  && getRequestingHost().equalsIgnoreCase(proxyUri.getHost())
                  && getRequestingPort() == proxyUri.getPort()) {
                return proxyAuth;
              }
              return null;
            }
          });
    }
    return transport;
  }

  @VisibleForTesting
  static NetHttpTransport.Builder createNetHttpTransportBuilder(
      @Nullable URI proxyUri, @Nullable Duration readTimeout)
      throws IOException, GeneralSecurityException {
    return createNetHttpTransportBuilder(
        proxyUri, readTimeout, /* useSystemDefaultTrustStore= */ false);
  }

  @VisibleForTesting
  static NetHttpTransport.Builder createNetHttpTransportBuilder(
      @Nullable URI proxyUri, @Nullable Duration readTimeout, boolean useSystemDefaultTrustStore)
      throws IOException, GeneralSecurityException {
    validateProxyUri(proxyUri);
    // Default Google endpoints pin to Google's bundled certificate trust store. Custom endpoints
    // (e.g. Trusted Partner Cloud / non-default universe domains) use a CA that is not part of that
    // bundle, so fall back to the JVM's default trust store for them.
    NetHttpTransport.Builder builder = new NetHttpTransport.Builder();
    if (!useSystemDefaultTrustStore) {
      builder.trustCertificates(GoogleUtils.getCertificateTrustStore());
    }
    SSLSocketFactory wrappedSslSocketFactory =
        requireNonNullElseGet(
            builder.getSslSocketFactory(), HttpsURLConnection::getDefaultSSLSocketFactory);
    return builder
        .setSslSocketFactory(new CustomSslSocketFactory(wrappedSslSocketFactory, readTimeout))
        .setProxy(
            proxyUri == null
                ? null
                : new Proxy(
                    Proxy.Type.HTTP,
                    new InetSocketAddress(proxyUri.getHost(), proxyUri.getPort())));
  }

  /**
   * Parses and validates an HTTP proxy address.
   *
   * @param proxyAddress The proxy address in the form {@code HOST:PORT} or {@code
   *     http://HOST:PORT}, or {@code null}/empty if no proxy is configured.
   * @return The parsed proxy {@link URI}, or {@code null} when {@code proxyAddress} is {@code null}
   *     or empty.
   * @throws IllegalArgumentException If {@code proxyAddress} is not a valid URI, uses an {@code
   *     https} or other non-{@code http} scheme, is missing a host or port, or contains any extra
   *     URI component (user info, path, query, or fragment). A password supplied as URI user info
   *     is never included in the exception message or its cause.
   */
  @Nullable
  public static URI parseProxyAddress(@Nullable String proxyAddress) {
    if (isNullOrEmpty(proxyAddress)) {
      return null;
    }
    boolean addedLeadingSlashes = !proxyAddress.contains("//");
    String uriString = (addedLeadingSlashes ? "//" : "") + proxyAddress;
    try {
      URI uri = new URI(uriString);
      String safeProxyUri = formatProxyUriForError(uri);
      if (addedLeadingSlashes && safeProxyUri.startsWith("//")) {
        safeProxyUri = safeProxyUri.substring(2);
      }
      String scheme = uri.getScheme();
      String host = uri.getHost();
      int port = uri.getPort();
      validateProxyScheme(scheme, safeProxyUri);
      checkArgument(!isNullOrEmpty(host), "Proxy address '%s' has no host.", safeProxyUri);
      checkArgument(port != -1, "Proxy address '%s' has no port.", safeProxyUri);
      checkArgument(
          uri.equals(new URI(scheme, null, host, port, null, null, null)),
          "Invalid proxy address '%s'.",
          safeProxyUri);
      return uri;
    } catch (URISyntaxException e) {
      // URISyntaxException's message echoes the raw input, so omit it as cause if '@' is present.
      throw new IllegalArgumentException(
          String.format("Invalid proxy address '%s'.", redactProxyAddressForError(proxyAddress)),
          proxyAddress.contains("@") ? null : e);
    }
  }

  private static void validateProxyUri(@Nullable URI proxyUri) {
    if (proxyUri == null) {
      return;
    }
    String safeProxyUri = formatProxyUriForError(proxyUri);
    validateProxyScheme(proxyUri.getScheme(), safeProxyUri);
    checkArgument(
        !isNullOrEmpty(proxyUri.getHost()), "Proxy address '%s' has no host.", safeProxyUri);
    checkArgument(proxyUri.getPort() != -1, "Proxy address '%s' has no port.", safeProxyUri);
  }

  private static String redactProxyAddressForError(String proxyAddress) {
    return proxyAddress.contains("@") ? "<redacted>" : proxyAddress;
  }

  private static String formatProxyUriForError(URI proxyUri) {
    String uriString = proxyUri.toString();
    if (!uriString.contains("@")) {
      return uriString;
    }
    if (proxyUri.getRawUserInfo() != null) {
      try {
        String stripped =
            new URI(
                    proxyUri.getScheme(),
                    /* userInfo= */ null,
                    proxyUri.getHost(),
                    proxyUri.getPort(),
                    proxyUri.getPath(),
                    proxyUri.getQuery(),
                    proxyUri.getFragment())
                .toString();
        if (!stripped.contains("@")) {
          return stripped;
        }
      } catch (URISyntaxException ignored) {
        // Fall through to redacted placeholder below.
      }
    }
    String scheme = proxyUri.getScheme();
    return scheme != null ? String.format("%s://<redacted>", scheme) : "<redacted>";
  }

  private static void validateProxyScheme(@Nullable String scheme, Object proxyTarget) {
    if (isNullOrEmpty(scheme)) {
      return;
    }
    checkArgument(
        !"https".equalsIgnoreCase(scheme),
        "HTTPS proxy address '%s' is not supported; only HTTP proxies are supported.",
        proxyTarget);
    checkArgument(
        "http".equalsIgnoreCase(scheme),
        "HTTP proxy address '%s' has invalid scheme '%s'.",
        proxyTarget,
        scheme);
  }

  /** Wrapper class to have socketKeepAlive property while creating the socket */
  @VisibleForTesting
  static final class CustomSslSocketFactory extends SSLSocketFactory {

    private final SSLSocketFactory wrappedSockedFactory;
    private final Integer readTimeoutMillis;

    public CustomSslSocketFactory(SSLSocketFactory wrappedSocketFactory, Duration readTimeout) {
      this.wrappedSockedFactory = wrappedSocketFactory;
      this.readTimeoutMillis = readTimeout != null ? Math.toIntExact(readTimeout.toMillis()) : null;
    }

    @Override
    public String[] getDefaultCipherSuites() {
      return wrappedSockedFactory.getDefaultCipherSuites();
    }

    @Override
    public String[] getSupportedCipherSuites() {
      return wrappedSockedFactory.getSupportedCipherSuites();
    }

    @Override
    public Socket createSocket() throws IOException {
      return customizeSocket(wrappedSockedFactory.createSocket());
    }

    @Override
    public Socket createSocket(Socket s, InputStream consumed, boolean autoClose)
        throws IOException {
      return customizeSocket(wrappedSockedFactory.createSocket(s, consumed, autoClose));
    }

    @Override
    public Socket createSocket(Socket s, String host, int port, boolean autoClose)
        throws IOException {
      return customizeSocket(wrappedSockedFactory.createSocket(s, host, port, autoClose));
    }

    public Socket createSocket(String host, int port) throws IOException {
      return customizeSocket(wrappedSockedFactory.createSocket(host, port));
    }

    public Socket createSocket(InetAddress address, int port) throws IOException {
      return customizeSocket(wrappedSockedFactory.createSocket(address, port));
    }

    public Socket createSocket(String host, int port, InetAddress clientAddress, int clientPort)
        throws IOException {
      return customizeSocket(
          wrappedSockedFactory.createSocket(host, port, clientAddress, clientPort));
    }

    public Socket createSocket(
        InetAddress address, int port, InetAddress clientAddress, int clientPort)
        throws IOException {
      return customizeSocket(
          wrappedSockedFactory.createSocket(address, port, clientAddress, clientPort));
    }

    private Socket customizeSocket(Socket socket) throws SocketException {
      // Enable TCP keep-alive.
      socket.setKeepAlive(true);

      // Set socket read timeout. This shouldn't be necessary, because we generally set the timeout
      // through other layers, such as com.google.api.client.http.HttpRequest#setReadTimeout(int).
      // However, setting it here guarantees that the timeout is enforced during TLS handshake when
      // using Conscrypt as the security provider. (See discussion in
      // https://github.com/google/conscrypt/issues/864 .)
      if (readTimeoutMillis != null) {
        socket.setSoTimeout(readTimeoutMillis);
      }

      return socket;
    }
  }
}
