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
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.flogger.GoogleLogger;
import java.io.IOException;
import java.io.InputStream;
import java.net.Authenticator;
import java.net.HttpURLConnection;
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
  private static final int MAX_CACHED_PROXY_AUTHENTICATORS = 64;
  private static final String SHOULD_USE_PROXY_PROPERTY = "com.google.api.client.should_use_proxy";

  // Bounded cache of proxy Authenticators keyed by credentials. Reusing one Authenticator per
  // credential set across transports provides two benefits on JDK 17:
  // 1. Bounds growth of the JDK's static AuthCacheValue cache (up to 64 active credential sets).
  // 2. Enables preemptive CONNECT proxy auth across new transports (note that HTTPS
  //    KeepAliveCache entries are still not shared across transports because KeepAliveKey
  //    compares SSLSocketFactory by identity and each transport allocates a new
  //    CustomSslSocketFactory).
  @VisibleForTesting
  static final Cache<ProxyAuthenticatorKey, Authenticator> PROXY_AUTHENTICATOR_CACHE =
      CacheBuilder.newBuilder().maximumSize(MAX_CACHED_PROXY_AUTHENTICATORS).build();

  private static final int MIN_PROXY_PORT = 1;
  private static final int MAX_PROXY_PORT = 65535;
  private static final String EMBEDDED_CREDENTIALS_ERROR =
      "Proxy address must not contain '@' or embedded credentials; configure credentials using the"
          + " proxy username and password properties instead.";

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
        proxyAddress != null && proxyAddress.contains("@") ? "<redacted>" : proxyAddress,
        proxyUsername,
        proxyPassword,
        readTimeout,
        useSystemDefaultTrustStore);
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
    boolean shouldUseProxy = isShouldUseProxyPropertySet();
    NetHttpTransport transport =
        createNetHttpTransportBuilder(
                proxyUri, proxyAuth, readTimeout, useSystemDefaultTrustStore, shouldUseProxy)
            .build();
    if (proxyAuth != null && !shouldUseProxy) {
      // Best-effort enablement of "Basic" proxy tunneling on JDK 8+: mutates a JVM-wide
      // networking property read once during HttpURLConnection class initialization, so callers
      // requiring Basic HTTPS proxy tunneling after an earlier HTTP connection should pass
      // -Djdk.http.auth.tunneling.disabledSchemes= at JVM startup.
      System.setProperty("jdk.http.auth.tunneling.disabledSchemes", "");
    }
    return transport;
  }

  @VisibleForTesting
  static NetHttpTransport.Builder createNetHttpTransportBuilder(
      @Nullable URI proxyUri, @Nullable Duration readTimeout)
      throws IOException, GeneralSecurityException {
    return createNetHttpTransportBuilder(
        proxyUri,
        /* proxyAuth= */ null,
        readTimeout,
        /* useSystemDefaultTrustStore= */ false,
        isShouldUseProxyPropertySet());
  }

  @VisibleForTesting
  static NetHttpTransport.Builder createNetHttpTransportBuilder(
      @Nullable URI proxyUri, @Nullable Duration readTimeout, boolean useSystemDefaultTrustStore)
      throws IOException, GeneralSecurityException {
    return createNetHttpTransportBuilder(
        proxyUri,
        /* proxyAuth= */ null,
        readTimeout,
        useSystemDefaultTrustStore,
        isShouldUseProxyPropertySet());
  }

  private static boolean isShouldUseProxyPropertySet() {
    return System.getProperty(SHOULD_USE_PROXY_PROPERTY) != null;
  }

  private static NetHttpTransport.Builder createNetHttpTransportBuilder(
      @Nullable URI proxyUri,
      @Nullable PasswordAuthentication proxyAuth,
      @Nullable Duration readTimeout,
      boolean useSystemDefaultTrustStore,
      boolean shouldUseProxy)
      throws IOException, GeneralSecurityException {
    checkArgument(
        proxyUri != null || proxyAuth == null,
        "if proxyUri is null than proxyAuth should be null too");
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
    builder.setSslSocketFactory(new CustomSslSocketFactory(wrappedSslSocketFactory, readTimeout));
    if (proxyUri != null) {
      InetSocketAddress proxySocketAddress =
          new InetSocketAddress(proxyUri.getHost(), proxyUri.getPort());
      Proxy proxy = new Proxy(Proxy.Type.HTTP, proxySocketAddress);
      if (shouldUseProxy) {
        logger.atWarning().log(
            "System property %s is set; any non-null value"
                + " causes NetHttpTransport to use https.proxyHost/https.proxyPort and ignore"
                + " both the configured proxy address and any proxy credentials.",
            SHOULD_USE_PROXY_PROPERTY);
        builder.setProxy(proxy);
      } else if (proxyAuth != null) {
        Authenticator proxyAuthenticator = getOrCreateProxyAuthenticator(proxyAuth);
        // Leave builder.setProxy unset because NetHttpTransport.Builder.build() ignores
        // connectionFactory whenever proxy is non-null.
        builder.setConnectionFactory(
            url -> {
              HttpURLConnection connection = (HttpURLConnection) url.openConnection(proxy);
              try {
                connection.setAuthenticator(proxyAuthenticator);
              } catch (UnsupportedOperationException e) {
                connection.disconnect();
                throw new IOException(
                    "Per-connection proxy authentication is not supported by the active"
                        + " HttpURLConnection handler: "
                        + connection.getClass().getName(),
                    e);
              }
              return connection;
            });
      } else {
        builder.setProxy(proxy);
      }
    }
    return builder;
  }

  @VisibleForTesting
  static Authenticator getOrCreateProxyAuthenticator(PasswordAuthentication proxyAuth) {
    return PROXY_AUTHENTICATOR_CACHE
        .asMap()
        .computeIfAbsent(
            ProxyAuthenticatorKey.from(proxyAuth), HttpTransportFactory::createProxyAuthenticator);
  }

  private static Authenticator createProxyAuthenticator(ProxyAuthenticatorKey key) {
    return new Authenticator() {
      @Nullable
      @Override
      protected PasswordAuthentication getPasswordAuthentication() {
        if (getRequestorType() == RequestorType.PROXY) {
          return new PasswordAuthentication(key.username(), key.password().toCharArray());
        }
        return null;
      }
    };
  }

  @VisibleForTesting
  record ProxyAuthenticatorKey(@Nullable String username, String password) {
    static ProxyAuthenticatorKey from(PasswordAuthentication proxyAuth) {
      char[] rawPassword = proxyAuth.getPassword();
      return new ProxyAuthenticatorKey(
          proxyAuth.getUserName(), rawPassword != null ? new String(rawPassword) : "");
    }

    @Override
    public String toString() {
      return "ProxyAuthenticatorKey[username=" + username + ", password=<redacted>]";
    }
  }

  /**
   * Parses and validates an HTTP proxy address, trimming leading and trailing whitespace.
   *
   * @param proxyAddress The proxy address in the form {@code HOST:PORT} or {@code
   *     http://HOST:PORT}, or {@code null}/blank if no proxy is configured.
   * @return The parsed proxy {@link URI}, or {@code null} when {@code proxyAddress} is {@code null}
   *     or blank after trimming.
   * @throws IllegalArgumentException If {@code proxyAddress} is not a valid URI, contains {@code
   *     '@'} or embedded credentials, uses an {@code https} or other non-{@code http} scheme, is
   *     missing a host or port, has a port outside {@code 1..65535}, or contains any extra URI
   *     component (path, query, or fragment).
   */
  @Nullable
  public static URI parseProxyAddress(@Nullable String proxyAddress) {
    if (proxyAddress == null) {
      return null;
    }
    String trimmed = proxyAddress.trim();
    if (trimmed.isEmpty()) {
      return null;
    }
    checkArgument(trimmed.indexOf('@') < 0, EMBEDDED_CREDENTIALS_ERROR);
    String uriString = (trimmed.contains("//") ? "" : "//") + trimmed;
    try {
      URI uri = new URI(uriString);
      validateProxyUri(uri, trimmed);
      return uri;
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException(String.format("Invalid proxy address '%s'.", trimmed), e);
    }
  }

  private static void validateProxyUri(@Nullable URI proxyUri) {
    if (proxyUri == null) {
      return;
    }
    validateProxyUri(proxyUri, proxyUri.toString());
  }

  private static void validateProxyUri(URI proxyUri, String proxyTarget) {
    checkArgument(
        proxyUri.getRawUserInfo() == null
            && proxyUri.toString().indexOf('@') < 0
            && proxyTarget.indexOf('@') < 0,
        EMBEDDED_CREDENTIALS_ERROR);
    validateProxyScheme(proxyUri.getScheme(), proxyTarget);
    checkArgument(
        !isNullOrEmpty(proxyUri.getHost()), "Proxy address '%s' has no host.", proxyTarget);
    int port = proxyUri.getPort();
    checkArgument(port != -1, "Proxy address '%s' has no port.", proxyTarget);
    checkArgument(
        port >= MIN_PROXY_PORT && port <= MAX_PROXY_PORT,
        "Proxy address '%s' has invalid port %s; port must be between %s and %s.",
        proxyTarget,
        port,
        MIN_PROXY_PORT,
        MAX_PROXY_PORT);
    checkArgument(
        isNullOrEmpty(proxyUri.getRawPath())
            && proxyUri.getRawQuery() == null
            && proxyUri.getRawFragment() == null,
        "Invalid proxy address '%s'.",
        proxyTarget);
  }

  private static void validateProxyScheme(@Nullable String scheme, String proxyTarget) {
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
