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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpResponse;
import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.cloud.hadoop.util.HttpTransportFactory.CustomSslSocketFactory;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.Authenticator;
import java.net.InetAddress;
import java.net.PasswordAuthentication;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLSocketFactory;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class HttpTransportFactoryTest {

  private static final FakeSslSocketFactory FAKE_SOCKET_FACTORY = new FakeSslSocketFactory();
  private static final String[] SUPPORTED_CIPHER_SUITES = {"testSuite"};
  private static final String[] DEFAULT_CIPHER_SUITES = {"testDefaultCipherSuite"};

  @Test
  public void testParseProxyAddress() throws Exception {
    String address = "foo-host:1234";
    URI expectedUri = getURI(null, "foo-host", 1234);
    URI uri = HttpTransportFactory.parseProxyAddress(address);
    assertThat(uri).isEqualTo(expectedUri);
  }

  @Test
  public void testParseProxyAddressHttp() throws Exception {
    String address = "http://foo-host:1234";
    URI expectedUri = getURI("http", "foo-host", 1234);
    URI uri = HttpTransportFactory.parseProxyAddress(address);
    assertThat(uri).isEqualTo(expectedUri);
  }

  @Test
  public void testParseProxyAddressHttps() throws Exception {
    String address = "https://foo-host:1234";
    URI expectedUri = getURI("https", "foo-host", 1234);
    URI uri = HttpTransportFactory.parseProxyAddress(address);
    assertThat(uri).isEqualTo(expectedUri);
  }

  @Test
  public void testParseProxyAddressInvalidScheme() throws Exception {
    String address = "socks5://foo-host:1234";

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class, () -> HttpTransportFactory.parseProxyAddress(address));
    assertThat(thrown)
        .hasMessageThat()
        .contains("HTTP proxy address 'socks5://foo-host:1234' has invalid scheme 'socks5'.");
  }

  @Test
  public void testParseProxyAddressNoHost() throws Exception {
    String address = ":1234";

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class, () -> HttpTransportFactory.parseProxyAddress(address));
    assertThat(thrown).hasMessageThat().contains("Proxy address ':1234' has no host.");
  }

  @Test
  public void testParseProxyAddressNoPort() throws Exception {
    String address = "foo-host";

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class, () -> HttpTransportFactory.parseProxyAddress(address));
    assertThat(thrown).hasMessageThat().contains("Proxy address 'foo-host' has no port.");
  }

  @Test
  public void testParseProxyAddressInvalidSyntax() throws Exception {
    String address = "foo-host-with-illegal-char^:1234";

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class, () -> HttpTransportFactory.parseProxyAddress(address));
    assertThat(thrown)
        .hasMessageThat()
        .contains("Invalid proxy address 'foo-host-with-illegal-char^:1234'.");
  }

  @Test
  public void testParseProxyAddressWithPath() throws Exception {
    String address = "foo-host:1234/some/path";

    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class, () -> HttpTransportFactory.parseProxyAddress(address));
    assertThat(thrown)
        .hasMessageThat()
        .contains("Invalid proxy address 'foo-host:1234/some/path'.");
  }

  @Test
  public void testCustomSslSocketFactoryDefaultCipherSuites() {
    CustomSslSocketFactory customSslSocketFactory =
        new CustomSslSocketFactory(FAKE_SOCKET_FACTORY, null);

    assertThat(customSslSocketFactory.getDefaultCipherSuites()).isEqualTo(DEFAULT_CIPHER_SUITES);
  }

  @Test
  public void testCustomSslSocketFactorySupportedCipherSuites() {
    CustomSslSocketFactory customSslSocketFactory =
        new CustomSslSocketFactory(FAKE_SOCKET_FACTORY, null);

    assertThat(customSslSocketFactory.getSupportedCipherSuites())
        .isEqualTo(SUPPORTED_CIPHER_SUITES);
  }

  @Test
  public void testCustomSslSocketFactoryIsNotCorrupted()
      throws GeneralSecurityException, IOException {
    NetHttpTransport.Builder builder =
        HttpTransportFactory.createNetHttpTransportBuilder(
            /* proxyUri= */ null, /* readTimeout= */ null);

    assertThat(builder.getSslSocketFactory()).isInstanceOf(CustomSslSocketFactory.class);
  }

  @Test
  public void createNetHttpTransportBuilder_defaultTrustStore_doesNotUseSystemDefault()
      throws GeneralSecurityException, IOException {
    NetHttpTransport.Builder builder =
        HttpTransportFactory.createNetHttpTransportBuilder(
            /* proxyUri= */ null, /* readTimeout= */ null, /* useSystemDefaultTrustStore= */ false);

    // Google's bundled trust store yields a dedicated SSLSocketFactory, not the JVM default.
    assertThat(builder.getSslSocketFactory()).isInstanceOf(CustomSslSocketFactory.class);
    assertThat(unwrap((CustomSslSocketFactory) builder.getSslSocketFactory()))
        .isNotSameInstanceAs(HttpsURLConnection.getDefaultSSLSocketFactory());
  }

  @Test
  public void createNetHttpTransportBuilder_systemDefaultTrustStore_usesSystemDefault()
      throws GeneralSecurityException, IOException {
    NetHttpTransport.Builder builder =
        HttpTransportFactory.createNetHttpTransportBuilder(
            /* proxyUri= */ null, /* readTimeout= */ null, /* useSystemDefaultTrustStore= */ true);

    // For custom/TPC endpoints we fall back to the JVM's default trust store.
    assertThat(builder.getSslSocketFactory()).isInstanceOf(CustomSslSocketFactory.class);
    assertThat(unwrap((CustomSslSocketFactory) builder.getSslSocketFactory()))
        .isSameInstanceAs(HttpsURLConnection.getDefaultSSLSocketFactory());
  }

  /** Returns the {@link SSLSocketFactory} wrapped inside a {@link CustomSslSocketFactory}. */
  private static SSLSocketFactory unwrap(CustomSslSocketFactory factory) {
    try {
      Field field = CustomSslSocketFactory.class.getDeclaredField("wrappedSockedFactory");
      field.setAccessible(true);
      return (SSLSocketFactory) field.get(factory);
    } catch (ReflectiveOperationException e) {
      throw new AssertionError("Failed to read wrapped SSLSocketFactory", e);
    }
  }

  @Test
  public void testCustomSslSocketFactoryKeepAliveTrue() throws IOException {
    CustomSslSocketFactory customSslSocketFactory =
        new CustomSslSocketFactory(FAKE_SOCKET_FACTORY, null);

    checkSocket(customSslSocketFactory, socket -> assertThat(socket.getKeepAlive()).isTrue());
  }

  @Test
  public void testCustomSslSocketFactoryNoReadTimeout() throws IOException {
    CustomSslSocketFactory customSslSocketFactory =
        new CustomSslSocketFactory(FAKE_SOCKET_FACTORY, null);

    checkSocket(customSslSocketFactory, socket -> assertThat(socket.getSoTimeout()).isEqualTo(0));
  }

  @Test
  public void testCustomSslSocketFactorySetReadTimeout() throws IOException {
    Duration readTimeout = Duration.ofSeconds(20);
    CustomSslSocketFactory customSslSocketFactory =
        new CustomSslSocketFactory(FAKE_SOCKET_FACTORY, readTimeout);

    checkSocket(
        customSslSocketFactory,
        socket ->
            assertThat(socket.getSoTimeout()).isEqualTo(Math.toIntExact(readTimeout.toMillis())));
  }

  private static class FakeSslSocketFactory extends SSLSocketFactory {

    @Override
    public String[] getDefaultCipherSuites() {
      return DEFAULT_CIPHER_SUITES;
    }

    @Override
    public String[] getSupportedCipherSuites() {
      return SUPPORTED_CIPHER_SUITES;
    }

    @Override
    public Socket createSocket() {
      return new Socket();
    }

    @Override
    public Socket createSocket(Socket socket, String s, int i, boolean b) throws IOException {
      return createSocket();
    }

    @Override
    public Socket createSocket(Socket socket, InputStream inputStream, boolean b)
        throws IOException {
      return createSocket();
    }

    @Override
    public Socket createSocket(String s, int i) {
      return createSocket();
    }

    @Override
    public Socket createSocket(String s, int i, InetAddress inetAddress, int i1) {
      return createSocket();
    }

    @Override
    public Socket createSocket(InetAddress inetAddress, int i) throws IOException {
      return createSocket();
    }

    @Override
    public Socket createSocket(InetAddress inetAddress, int i, InetAddress inetAddress1, int i1)
        throws IOException {
      return createSocket();
    }
  }

  /**
   * Similar to {@link java.util.function.Consumer}, but supports calling {@link Socket} methods
   * that declare a checked {@link IOException}.
   */
  @FunctionalInterface
  private interface SocketAssertion {

    void accept(Socket socket) throws IOException;
  }

  /**
   * Performs an assertion on sockets returned from an {@link SSLSocketFactory}, making sure to
   * check the assertion against all overloads of the {@code createSocket} method.
   *
   * @param sslSocketFactory the socket factory to check
   * @param assertion the assertion to perform on created sockets
   * @throws IOException for any socket error
   */
  private static void checkSocket(SSLSocketFactory sslSocketFactory, SocketAssertion assertion)
      throws IOException {
    assertion.accept(sslSocketFactory.createSocket());

    assertion.accept(sslSocketFactory.createSocket(null, "localhost", 80, false));

    assertion.accept(sslSocketFactory.createSocket(null, null, false));

    assertion.accept(sslSocketFactory.createSocket("localhost", 80));

    assertion.accept(sslSocketFactory.createSocket("localhost", 80, null, 443));

    InetAddress fakeInet = InetAddress.getByName("10.0.0.0");
    assertion.accept(sslSocketFactory.createSocket(fakeInet, 443));

    assertion.accept(sslSocketFactory.createSocket(fakeInet, 443, fakeInet, 80));
  }

  private static URI getURI(String scheme, String host, int port) throws URISyntaxException {
    return new URI(scheme, null, host, port, null, null, null);
  }

  @Test
  public void createHttpTransport_isolatesProxyCredentialsPerTransport() throws Exception {
    Authenticator savedDefault = Authenticator.getDefault();
    String savedDisabledSchemes = System.getProperty("jdk.http.auth.tunneling.disabledSchemes");
    try {
      Authenticator.setDefault(null);
      try (TestProxyServer proxyServer = new TestProxyServer(InetAddress.getByName("127.0.0.1"))) {
        String proxyAddress = "127.0.0.1:" + proxyServer.getPort();
        HttpTransport transport1 =
            HttpTransportFactory.createHttpTransport(
                proxyAddress, RedactedString.create("user1"), RedactedString.create("pass1"));
        HttpTransport transport3 =
            HttpTransportFactory.createHttpTransport(
                proxyAddress, RedactedString.create("user2"), RedactedString.create("pass2"));
        HttpTransport transport2 =
            HttpTransportFactory.createHttpTransport(proxyAddress, null, null);

        HttpResponse response1 = executeProxyGet(transport1, "http://example.invalid/one");
        try {
          assertThat(response1.getStatusCode()).isEqualTo(200);
        } finally {
          response1.disconnect();
        }

        HttpResponse response3 = executeProxyGet(transport3, "http://example.invalid/three");
        try {
          assertThat(response3.getStatusCode()).isEqualTo(200);
        } finally {
          response3.disconnect();
        }

        HttpResponseException thrown =
            assertThrows(
                HttpResponseException.class,
                () -> executeProxyGet(transport2, "http://example.invalid/two"));
        assertThat(thrown.getStatusCode()).isEqualTo(407);

        String expectedAuth1 =
            "Basic "
                + Base64.getEncoder()
                    .encodeToString("user1:pass1".getBytes(StandardCharsets.UTF_8));
        String expectedAuth3 =
            "Basic "
                + Base64.getEncoder()
                    .encodeToString("user2:pass2".getBytes(StandardCharsets.UTF_8));

        List<String> authForOne = new ArrayList<>();
        List<String> authForThree = new ArrayList<>();
        List<String> authForTwo = new ArrayList<>();
        for (RecordedProxyRequest request : proxyServer.getRecordedRequestsSnapshot()) {
          if (request.requestLine.contains("/one ")) {
            authForOne.add(request.proxyAuthorization);
          } else if (request.requestLine.contains("/three ")) {
            authForThree.add(request.proxyAuthorization);
          } else if (request.requestLine.contains("/two ")) {
            authForTwo.add(request.proxyAuthorization);
          }
        }

        assertThat(authForOne).contains(expectedAuth1);
        assertThat(authForOne).doesNotContain(expectedAuth3);
        assertThat(authForThree).contains(expectedAuth3);
        assertThat(authForThree).doesNotContain(expectedAuth1);
        assertThat(authForTwo).isNotEmpty();
        for (String authHeader : authForTwo) {
          assertThat(authHeader).isNull();
        }
        assertThat(Authenticator.getDefault()).isNull();
      }
    } finally {
      restoreProxyTunnelingProperty(savedDisabledSchemes);
      Authenticator.setDefault(savedDefault);
    }
  }

  @Test
  public void createHttpTransport_authenticatesIpv6LiteralProxy() throws Exception {
    InetAddress ipv6Loopback = InetAddress.getByName("::1");
    Authenticator savedDefault = Authenticator.getDefault();
    String savedDisabledSchemes = System.getProperty("jdk.http.auth.tunneling.disabledSchemes");
    try {
      Authenticator.setDefault(null);
      TestProxyServer proxyServer;
      try {
        proxyServer = new TestProxyServer(ipv6Loopback);
      } catch (IOException e) {
        Assume.assumeNoException("IPv6 loopback ::1 is unavailable in this environment", e);
        return;
      }
      try (TestProxyServer server = proxyServer) {
        String proxyAddress = "[::1]:" + server.getPort();
        HttpTransport transport =
            HttpTransportFactory.createHttpTransport(
                proxyAddress, RedactedString.create("ipv6user"), RedactedString.create("ipv6pass"));

        assertThat(Authenticator.getDefault()).isNull();

        HttpResponse response = executeProxyGet(transport, "http://example.invalid/ipv6");
        try {
          assertThat(response.getStatusCode()).isEqualTo(200);
        } finally {
          response.disconnect();
        }

        String expectedAuth =
            "Basic "
                + Base64.getEncoder()
                    .encodeToString("ipv6user:ipv6pass".getBytes(StandardCharsets.UTF_8));
        List<String> authHeaders = new ArrayList<>();
        for (RecordedProxyRequest request : server.getRecordedRequestsSnapshot()) {
          if (request.requestLine.contains("/ipv6 ")) {
            authHeaders.add(request.proxyAuthorization);
          }
        }
        assertThat(authHeaders).contains(expectedAuth);
      }
    } finally {
      restoreProxyTunnelingProperty(savedDisabledSchemes);
      Authenticator.setDefault(savedDefault);
    }
  }

  @Test
  public void getOrCreateProxyAuthenticator_reusesEquivalentAndIsolatesDifferent()
      throws Exception {
    PasswordAuthentication auth1 = new PasswordAuthentication("user1", "pass1".toCharArray());
    PasswordAuthentication auth1Copy = new PasswordAuthentication("user1", "pass1".toCharArray());
    PasswordAuthentication auth2 = new PasswordAuthentication("user2", "pass1".toCharArray());
    PasswordAuthentication auth3 = new PasswordAuthentication("user1", "pass2".toCharArray());

    Authenticator hostLower =
        HttpTransportFactory.getOrCreateProxyAuthenticator(
            new URI("http://proxy.example.com:8080"), auth1);
    Authenticator hostUpper =
        HttpTransportFactory.getOrCreateProxyAuthenticator(
            new URI("http://PROXY.EXAMPLE.COM:8080"), auth1Copy);
    assertThat(hostUpper).isSameInstanceAs(hostLower);

    Authenticator ipv6Short =
        HttpTransportFactory.getOrCreateProxyAuthenticator(new URI("http://[::1]:8080"), auth1);
    Authenticator ipv6Expanded =
        HttpTransportFactory.getOrCreateProxyAuthenticator(
            new URI("http://[0:0:0:0:0:0:0:1]:8080"), auth1Copy);
    assertThat(ipv6Expanded).isSameInstanceAs(ipv6Short);

    assertThat(
            HttpTransportFactory.getOrCreateProxyAuthenticator(
                new URI("http://proxy.example.com:8080"), auth2))
        .isNotSameInstanceAs(hostLower);
    assertThat(
            HttpTransportFactory.getOrCreateProxyAuthenticator(
                new URI("http://proxy.example.com:8080"), auth3))
        .isNotSameInstanceAs(hostLower);
    assertThat(
            HttpTransportFactory.getOrCreateProxyAuthenticator(
                new URI("http://proxy.example.com:8081"), auth1))
        .isNotSameInstanceAs(hostLower);
  }

  @Test
  public void getOrCreateProxyAuthenticator_clonesPasswordAndBoundsCache() throws Exception {
    URI proxyUri = new URI("http://clone-test.invalid:8080");
    Authenticator authenticator =
        HttpTransportFactory.getOrCreateProxyAuthenticator(
            proxyUri, new PasswordAuthentication("user", "secret".toCharArray()));

    PasswordAuthentication first =
        Authenticator.requestPasswordAuthentication(
            authenticator,
            "CLONE-TEST.INVALID",
            null,
            8080,
            "http",
            "test",
            "Basic",
            null,
            Authenticator.RequestorType.PROXY);
    assertThat(first.getPassword()).isEqualTo("secret".toCharArray());
    Arrays.fill(first.getPassword(), '\0');

    PasswordAuthentication second =
        Authenticator.requestPasswordAuthentication(
            authenticator,
            "clone-test.invalid",
            null,
            8080,
            "http",
            "test",
            "Basic",
            null,
            Authenticator.RequestorType.PROXY);
    assertThat(second.getPassword()).isEqualTo("secret".toCharArray());

    PasswordAuthentication serverRequest =
        Authenticator.requestPasswordAuthentication(
            authenticator,
            "clone-test.invalid",
            null,
            8080,
            "http",
            "test",
            "Basic",
            null,
            Authenticator.RequestorType.SERVER);
    assertThat(serverRequest).isNull();

    // Inserting 64 additional distinct entries evicts the oldest entry from the 64-entry LRU cache.
    PasswordAuthentication auth = new PasswordAuthentication("u", "p".toCharArray());
    for (int i = 0; i < 64; i++) {
      HttpTransportFactory.getOrCreateProxyAuthenticator(
          new URI("http://lru-" + i + ".invalid:8080"), auth);
    }
    assertThat(
            HttpTransportFactory.getOrCreateProxyAuthenticator(
                proxyUri, new PasswordAuthentication("user", "secret".toCharArray())))
        .isNotSameInstanceAs(authenticator);
  }

  @Test
  public void getOrCreateProxyAuthenticator_rejectsInvalidUriAndNonMatchingChallenges()
      throws Exception {
    PasswordAuthentication auth = new PasswordAuthentication("user", "pass".toCharArray());
    assertThat(
            assertThrows(
                IllegalArgumentException.class,
                () ->
                    HttpTransportFactory.getOrCreateProxyAuthenticator(
                        new URI("http:///path"), auth)))
        .hasMessageThat()
        .contains("has no host");
    assertThat(
            assertThrows(
                IllegalArgumentException.class,
                () ->
                    HttpTransportFactory.getOrCreateProxyAuthenticator(
                        new URI("http://proxy.invalid"), auth)))
        .hasMessageThat()
        .contains("has no port");

    Authenticator authenticator =
        HttpTransportFactory.getOrCreateProxyAuthenticator(
            new URI("http://scope-test.invalid:8080"), auth);
    assertThat(requestProxyAuth(authenticator, null, 8080)).isNull();
    assertThat(requestProxyAuth(authenticator, "other-proxy.invalid", 8080)).isNull();
    assertThat(requestProxyAuth(authenticator, "scope-test.invalid", 9090)).isNull();
  }

  @Test
  public void createHttpTransport_whenShouldUseProxyPropertySet_buildsTransport() throws Exception {
    Authenticator savedDefault = Authenticator.getDefault();
    String savedDisabledSchemes = System.getProperty("jdk.http.auth.tunneling.disabledSchemes");
    String savedShouldUseProxy = System.getProperty("com.google.api.client.should_use_proxy");
    String savedProxyHost = System.getProperty("https.proxyHost");
    String savedProxyPort = System.getProperty("https.proxyPort");
    try {
      Authenticator.setDefault(null);
      System.setProperty("com.google.api.client.should_use_proxy", "true");
      System.setProperty("https.proxyHost", "127.0.0.1");
      System.setProperty("https.proxyPort", "8080");

      assertThat(
              HttpTransportFactory.createHttpTransport(
                  "127.0.0.1:8080", RedactedString.create("user"), RedactedString.create("pass")))
          .isNotNull();
      assertThat(Authenticator.getDefault()).isNull();
    } finally {
      restoreProxyTunnelingProperty(savedDisabledSchemes);
      restoreSystemProperty("com.google.api.client.should_use_proxy", savedShouldUseProxy);
      restoreSystemProperty("https.proxyHost", savedProxyHost);
      restoreSystemProperty("https.proxyPort", savedProxyPort);
      Authenticator.setDefault(savedDefault);
    }
  }

  private static PasswordAuthentication requestProxyAuth(
      Authenticator authenticator, String host, int port) {
    return Authenticator.requestPasswordAuthentication(
        authenticator,
        host,
        null,
        port,
        "http",
        "test",
        "Basic",
        null,
        Authenticator.RequestorType.PROXY);
  }

  private static void restoreSystemProperty(String key, String savedValue) {
    if (savedValue != null) {
      System.setProperty(key, savedValue);
    } else {
      System.clearProperty(key);
    }
  }

  private static void restoreProxyTunnelingProperty(String savedDisabledSchemes) {
    if (savedDisabledSchemes != null) {
      System.setProperty("jdk.http.auth.tunneling.disabledSchemes", savedDisabledSchemes);
    } else {
      System.clearProperty("jdk.http.auth.tunneling.disabledSchemes");
    }
  }

  private static HttpResponse executeProxyGet(HttpTransport transport, String url)
      throws IOException {
    HttpRequest request = transport.createRequestFactory().buildGetRequest(new GenericUrl(url));
    request.setConnectTimeout(5000);
    request.setReadTimeout(5000);
    return request.execute();
  }

  private static void handleProxyConnection(
      Socket client, List<RecordedProxyRequest> recordedRequests) throws IOException {
    client.setSoTimeout(5000);
    BufferedReader reader =
        new BufferedReader(new InputStreamReader(client.getInputStream(), StandardCharsets.UTF_8));
    String requestLine = reader.readLine();
    if (requestLine == null) {
      return;
    }
    String proxyAuthorization = null;
    String line;
    while ((line = reader.readLine()) != null && !line.isEmpty()) {
      int colonIndex = line.indexOf(':');
      if (colonIndex > 0) {
        String headerName = line.substring(0, colonIndex).trim().toLowerCase(Locale.ROOT);
        if ("proxy-authorization".equals(headerName)) {
          proxyAuthorization = line.substring(colonIndex + 1).trim();
        }
      }
    }
    recordedRequests.add(new RecordedProxyRequest(requestLine, proxyAuthorization));

    String response =
        proxyAuthorization == null || proxyAuthorization.isEmpty()
            ? "HTTP/1.1 407 Proxy Authentication Required\r\n"
                + "Proxy-Authenticate: Basic realm=\"test\"\r\n"
                + "Content-Length: 0\r\n"
                + "Connection: close\r\n"
                + "\r\n"
            : "HTTP/1.1 200 OK\r\n"
                + "Content-Length: 2\r\n"
                + "Connection: close\r\n"
                + "\r\n"
                + "ok";
    OutputStream outputStream = client.getOutputStream();
    outputStream.write(response.getBytes(StandardCharsets.UTF_8));
    outputStream.flush();
  }

  private static final class TestProxyServer implements AutoCloseable {
    private final ServerSocket serverSocket;
    private final Thread thread;
    private final List<RecordedProxyRequest> recordedRequests =
        Collections.synchronizedList(new ArrayList<>());

    TestProxyServer(InetAddress bindAddress) throws IOException {
      this.serverSocket = new ServerSocket(0, 50, bindAddress);
      this.thread =
          new Thread(
              () -> {
                while (!serverSocket.isClosed()) {
                  try (Socket client = serverSocket.accept()) {
                    handleProxyConnection(client, recordedRequests);
                  } catch (IOException e) {
                    if (serverSocket.isClosed()) {
                      break;
                    }
                  }
                }
              },
              "test-http-proxy");
      this.thread.setDaemon(true);
      try {
        this.thread.start();
      } catch (RuntimeException | Error e) {
        try {
          this.serverSocket.close();
        } catch (IOException ignored) {
          // Ignore close failures during constructor cleanup.
        }
        throw e;
      }
    }

    int getPort() {
      return serverSocket.getLocalPort();
    }

    List<RecordedProxyRequest> getRecordedRequestsSnapshot() {
      synchronized (recordedRequests) {
        return new ArrayList<>(recordedRequests);
      }
    }

    @Override
    public void close() {
      try {
        serverSocket.close();
      } catch (IOException ignored) {
        // Ignore close failures during test cleanup.
      }
      try {
        thread.join(5000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (thread.isAlive()) {
        thread.interrupt();
      }
    }
  }

  private static final class RecordedProxyRequest {
    final String requestLine;
    final String proxyAuthorization;

    RecordedProxyRequest(String requestLine, String proxyAuthorization) {
      this.requestLine = requestLine;
      this.proxyAuthorization = proxyAuthorization;
    }
  }
}
