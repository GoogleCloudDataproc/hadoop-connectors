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
import static com.google.common.truth.Truth.assertWithMessage;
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
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.SSLSocketFactory;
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
  public void testParseProxyAddressHttps() {
    for (String address : new String[] {"https://foo-host:1234", "HTTPS://foo-host:1234"}) {
      IllegalArgumentException thrown =
          assertThrows(
              address,
              IllegalArgumentException.class,
              () -> HttpTransportFactory.parseProxyAddress(address));
      assertThat(thrown).hasMessageThat().contains("HTTPS proxy address");
      assertThat(thrown).hasMessageThat().contains("not supported");
    }
  }

  @Test
  public void parseProxyAddress_trimsWhitespaceAndTreatsBlankAsUnset() throws Exception {
    assertThat(HttpTransportFactory.parseProxyAddress("  http://foo-host:1234  "))
        .isEqualTo(getURI("http", "foo-host", 1234));
    assertThat(HttpTransportFactory.parseProxyAddress("  foo-host:1234  "))
        .isEqualTo(getURI(null, "foo-host", 1234));
    assertThat(HttpTransportFactory.parseProxyAddress("")).isNull();
    assertThat(HttpTransportFactory.parseProxyAddress("   ")).isNull();
    assertThat(HttpTransportFactory.parseProxyAddress(null)).isNull();
  }

  @Test
  public void parseProxyAddress_rejectsOutOfRangePort() {
    for (String address : new String[] {"foo-host:0", "http://foo-host:70000"}) {
      IllegalArgumentException thrown =
          assertThrows(
              address,
              IllegalArgumentException.class,
              () -> HttpTransportFactory.parseProxyAddress(address));
      assertThat(thrown).hasMessageThat().contains("port must be between 1 and 65535");
    }
  }

  @Test
  public void parseProxyAddress_acceptsUppercaseHttpScheme() throws Exception {
    URI uri = HttpTransportFactory.parseProxyAddress("HTTP://127.0.0.1:1234");
    assertThat(uri).isEqualTo(getURI("HTTP", "127.0.0.1", 1234));

    HttpTransport transport =
        HttpTransportFactory.createHttpTransport(
            "HTTP://127.0.0.1:1234",
            /* proxyUsername= */ null,
            /* proxyPassword= */ null,
            /* readTimeout= */ null,
            /* useSystemDefaultTrustStore= */ true);
    assertThat(transport).isInstanceOf(NetHttpTransport.class);
  }

  @Test
  public void createHttpTransport_rejectsHttpsProxyAddress() {
    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                HttpTransportFactory.createHttpTransport(
                    "https://foo-host:1234", /* proxyUsername= */ null, /* proxyPassword= */ null));
    assertThat(thrown).hasMessageThat().contains("HTTPS proxy address");
  }

  @Test
  public void createNetHttpTransport_rejectsHttpsProxyUri() {
    IllegalArgumentException thrown =
        assertCreateNetHttpTransportRejectsWithoutGlobalMutation(
            URI.create("https://127.0.0.1:1234"));
    assertThat(thrown).hasMessageThat().contains("HTTPS proxy address");
  }

  @Test
  public void createNetHttpTransport_outOfRangePort_doesNotMutateGlobalState() {
    assertCreateNetHttpTransportRejectsWithoutGlobalMutation(URI.create("http://127.0.0.1:70000"));
  }

  @Test
  public void createNetHttpTransportAndBuilder_rejectInvalidProxyUris() {
    String embeddedCredentialsMessage =
        "Proxy address must not contain '@' or embedded credentials; configure credentials using"
            + " the proxy username and password properties instead.";
    String[][] cases = {
      {
        "https://127.0.0.1:1234",
        "HTTPS proxy address 'https://127.0.0.1:1234' is not supported; "
            + "only HTTP proxies are supported."
      },
      {
        "HTTPS://127.0.0.1:1234",
        "HTTPS proxy address 'HTTPS://127.0.0.1:1234' is not supported; "
            + "only HTTP proxies are supported."
      },
      {"https://user:secret@127.0.0.1:1234", embeddedCredentialsMessage},
      {"http://user:secret@127.0.0.1:1234", embeddedCredentialsMessage},
      {"https:user:secret@127.0.0.1:1234", embeddedCredentialsMessage},
      {"http://user%40:secret@127.0.0.1:1234", embeddedCredentialsMessage},
      {
        "socks5://127.0.0.1:1234",
        "HTTP proxy address 'socks5://127.0.0.1:1234' has invalid scheme 'socks5'."
      },
      {"http:///path", "Proxy address 'http:///path' has no host."},
      {"http://127.0.0.1", "Proxy address 'http://127.0.0.1' has no port."},
      {
        "http://127.0.0.1:0",
        "Proxy address 'http://127.0.0.1:0' has invalid port 0; port must be between 1 and 65535."
      },
      {
        "http://127.0.0.1:70000",
        "Proxy address 'http://127.0.0.1:70000' has invalid port 70000; "
            + "port must be between 1 and 65535."
      },
      {"http://127.0.0.1:1234/path", "Invalid proxy address 'http://127.0.0.1:1234/path'."},
      {"http://127.0.0.1:1234?q=1", "Invalid proxy address 'http://127.0.0.1:1234?q=1'."},
      {"http://127.0.0.1:1234#frag", "Invalid proxy address 'http://127.0.0.1:1234#frag'."}
    };

    for (String[] testCase : cases) {
      URI proxyUri = URI.create(testCase[0]);
      String expectedMessage = testCase[1];

      IllegalArgumentException transportThrown =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  HttpTransportFactory.createNetHttpTransport(
                      proxyUri,
                      /* proxyAuth= */ null,
                      /* readTimeout= */ null,
                      /* useSystemDefaultTrustStore= */ true));
      assertWithMessage("proxyUri=%s", proxyUri)
          .that(transportThrown)
          .hasMessageThat()
          .isEqualTo(expectedMessage);

      IllegalArgumentException builderThrown =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  HttpTransportFactory.createNetHttpTransportBuilder(
                      proxyUri, /* readTimeout= */ null, /* useSystemDefaultTrustStore= */ true));
      assertWithMessage("proxyUri=%s", proxyUri)
          .that(builderThrown)
          .hasMessageThat()
          .isEqualTo(expectedMessage);
    }
  }

  private static IllegalArgumentException assertCreateNetHttpTransportRejectsWithoutGlobalMutation(
      URI proxyUri) {
    String originalDisabledSchemes = System.getProperty("jdk.http.auth.tunneling.disabledSchemes");
    Authenticator originalAuthenticator = Authenticator.getDefault();
    Authenticator sentinelAuthenticator = new Authenticator() {};
    try {
      System.setProperty("jdk.http.auth.tunneling.disabledSchemes", "Basic");
      Authenticator.setDefault(sentinelAuthenticator);
      PasswordAuthentication proxyAuth = new PasswordAuthentication("user", "pass".toCharArray());
      IllegalArgumentException thrown =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  HttpTransportFactory.createNetHttpTransport(
                      proxyUri,
                      proxyAuth,
                      /* readTimeout= */ null,
                      /* useSystemDefaultTrustStore= */ true));
      assertThat(System.getProperty("jdk.http.auth.tunneling.disabledSchemes")).isEqualTo("Basic");
      assertThat(Authenticator.getDefault()).isSameInstanceAs(sentinelAuthenticator);
      return thrown;
    } finally {
      Authenticator.setDefault(originalAuthenticator);
      if (originalDisabledSchemes == null) {
        System.clearProperty("jdk.http.auth.tunneling.disabledSchemes");
      } else {
        System.setProperty("jdk.http.auth.tunneling.disabledSchemes", originalDisabledSchemes);
      }
    }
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
  public void testParseProxyAddressRejectsEmbeddedCredentials() {
    for (String address :
        new String[] {
          "https://user:secret@foo-host:1234",
          "http://user:secret@foo-host:1234",
          "user:secret@foo-host:1234",
          "https://user:secret@bad^host:1234",
          "http:/user:secret@foo-host:1234",
          "foo-host:1234/user:secret@other"
        }) {
      IllegalArgumentException thrown =
          assertThrows(
              address,
              IllegalArgumentException.class,
              () -> HttpTransportFactory.parseProxyAddress(address));
      assertThat(thrown).hasMessageThat().contains("proxy username and password properties");
      assertThat(thrown).hasMessageThat().doesNotContain("user:secret");
      assertThat(thrown).hasMessageThat().doesNotContain("secret");
      assertThat(thrown).hasCauseThat().isNull();
    }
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
  public void createHttpTransport_authenticatesHttpsConnectTunnel() throws Exception {
    Authenticator savedDefault = Authenticator.getDefault();
    String savedDisabledSchemes = System.getProperty("jdk.http.auth.tunneling.disabledSchemes");
    try {
      Authenticator.setDefault(null);
      try (TestProxyServer proxyServer = new TestProxyServer(InetAddress.getByName("127.0.0.1"))) {
        String proxyAddress = "127.0.0.1:" + proxyServer.getPort();
        HttpTransport transport =
            HttpTransportFactory.createHttpTransport(
                proxyAddress,
                RedactedString.create("connectuser"),
                RedactedString.create("connectpass"));

        IOException thrown =
            assertThrows(
                IOException.class,
                () -> executeProxyGet(transport, "https://example.invalid/connect"));
        assertThat(thrown).hasMessageThat().contains("502");

        String expectedAuth =
            "Basic "
                + Base64.getEncoder()
                    .encodeToString("connectuser:connectpass".getBytes(StandardCharsets.UTF_8));
        List<String> connectAuthHeaders = new ArrayList<>();
        for (RecordedProxyRequest request : proxyServer.getRecordedRequestsSnapshot()) {
          if (request.requestLine.startsWith("CONNECT ")) {
            connectAuthHeaders.add(request.proxyAuthorization);
          }
        }
        assertThat(connectAuthHeaders).containsExactly(null, expectedAuth).inOrder();
        assertThat(Authenticator.getDefault()).isNull();
      }
    } finally {
      restoreProxyTunnelingProperty(savedDisabledSchemes);
      Authenticator.setDefault(savedDefault);
    }
  }

  @Test
  public void createHttpTransport_preservesExistingDefaultAuthenticator() throws Exception {
    Authenticator savedDefault = Authenticator.getDefault();
    String savedDisabledSchemes = System.getProperty("jdk.http.auth.tunneling.disabledSchemes");
    AtomicInteger sentinelCalls = new AtomicInteger();
    Authenticator sentinel =
        new Authenticator() {
          @Override
          protected PasswordAuthentication getPasswordAuthentication() {
            sentinelCalls.incrementAndGet();
            return new PasswordAuthentication("sentineluser", "sentinelpass".toCharArray());
          }
        };
    try {
      Authenticator.setDefault(sentinel);
      try (TestProxyServer proxyServer = new TestProxyServer(InetAddress.getByName("127.0.0.1"))) {
        String proxyAddress = "127.0.0.1:" + proxyServer.getPort();
        HttpTransport transport =
            HttpTransportFactory.createHttpTransport(
                proxyAddress,
                RedactedString.create("scopeduser"),
                RedactedString.create("scopedpass"));

        HttpResponse response = executeProxyGet(transport, "http://example.invalid/sentinel");
        try {
          assertThat(response.getStatusCode()).isEqualTo(200);
        } finally {
          response.disconnect();
        }

        String expectedScopedAuth =
            "Basic "
                + Base64.getEncoder()
                    .encodeToString("scopeduser:scopedpass".getBytes(StandardCharsets.UTF_8));
        String sentinelAuth =
            "Basic "
                + Base64.getEncoder()
                    .encodeToString("sentineluser:sentinelpass".getBytes(StandardCharsets.UTF_8));
        List<String> authHeaders = new ArrayList<>();
        for (RecordedProxyRequest request : proxyServer.getRecordedRequestsSnapshot()) {
          if (request.requestLine.contains("/sentinel ")) {
            authHeaders.add(request.proxyAuthorization);
          }
        }
        assertThat(authHeaders).contains(expectedScopedAuth);
        assertThat(authHeaders).doesNotContain(sentinelAuth);
        assertThat(sentinelCalls.get()).isEqualTo(0);
        assertThat(Authenticator.getDefault()).isSameInstanceAs(sentinel);
      }
    } finally {
      restoreProxyTunnelingProperty(savedDisabledSchemes);
      Authenticator.setDefault(savedDefault);
    }
  }

  @Test
  public void getOrCreateProxyAuthenticator_reusesEquivalentAndIsolatesDifferent() {
    PasswordAuthentication auth1 = new PasswordAuthentication("user1", "pass1".toCharArray());
    PasswordAuthentication auth1Copy = new PasswordAuthentication("user1", "pass1".toCharArray());
    PasswordAuthentication auth2 = new PasswordAuthentication("user2", "pass1".toCharArray());
    PasswordAuthentication auth3 = new PasswordAuthentication("user1", "pass2".toCharArray());

    Authenticator first = HttpTransportFactory.getOrCreateProxyAuthenticator(auth1);
    assertThat(HttpTransportFactory.getOrCreateProxyAuthenticator(auth1Copy))
        .isSameInstanceAs(first);
    assertThat(HttpTransportFactory.getOrCreateProxyAuthenticator(auth2))
        .isNotSameInstanceAs(first);
    assertThat(HttpTransportFactory.getOrCreateProxyAuthenticator(auth3))
        .isNotSameInstanceAs(first);
  }

  @Test
  public void getOrCreateProxyAuthenticator_clonesPasswordRejectsServerAndRedactsKey() {
    Authenticator authenticator =
        HttpTransportFactory.getOrCreateProxyAuthenticator(
            new PasswordAuthentication("user", "secret".toCharArray()));

    PasswordAuthentication first =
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

    assertThat(new HttpTransportFactory.ProxyAuthenticatorKey("user", "super-secret").toString())
        .doesNotContain("super-secret");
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
      try (TestProxyServer proxyServer = new TestProxyServer(InetAddress.getByName("127.0.0.1"))) {
        System.setProperty("com.google.api.client.should_use_proxy", "false");
        System.setProperty("https.proxyHost", "127.0.0.1");
        System.setProperty("https.proxyPort", String.valueOf(proxyServer.getPort()));
        System.setProperty("jdk.http.auth.tunneling.disabledSchemes", "Digest");

        HttpTransport transport =
            HttpTransportFactory.createHttpTransport(
                "127.0.0.1:" + proxyServer.getPort(),
                RedactedString.create("should-use-proxy-user"),
                RedactedString.create("should-use-proxy-pass"));

        assertThat(
                HttpTransportFactory.PROXY_AUTHENTICATOR_CACHE.getIfPresent(
                    new HttpTransportFactory.ProxyAuthenticatorKey(
                        "should-use-proxy-user", "should-use-proxy-pass")))
            .isNull();
        assertThat(System.getProperty("jdk.http.auth.tunneling.disabledSchemes"))
            .isEqualTo("Digest");

        HttpResponseException thrown =
            assertThrows(
                HttpResponseException.class,
                () -> executeProxyGet(transport, "http://example.invalid/should-use-proxy"));
        assertThat(thrown.getStatusCode()).isEqualTo(407);

        List<String> authHeaders = new ArrayList<>();
        for (RecordedProxyRequest request : proxyServer.getRecordedRequestsSnapshot()) {
          if (request.requestLine.contains("/should-use-proxy ")) {
            authHeaders.add(request.proxyAuthorization);
          }
        }
        assertThat(authHeaders).isNotEmpty();
        for (String authHeader : authHeaders) {
          assertThat(authHeader).isNull();
        }
        assertThat(Authenticator.getDefault()).isNull();
      }
    } finally {
      restoreProxyTunnelingProperty(savedDisabledSchemes);
      restoreSystemProperty("com.google.api.client.should_use_proxy", savedShouldUseProxy);
      restoreSystemProperty("https.proxyHost", savedProxyHost);
      restoreSystemProperty("https.proxyPort", savedProxyPort);
      Authenticator.setDefault(savedDefault);
    }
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

    String response;
    if (proxyAuthorization == null || proxyAuthorization.isEmpty()) {
      response =
          "HTTP/1.1 407 Proxy Authentication Required\r\n"
              + "Proxy-Authenticate: Basic realm=\"test\"\r\n"
              + "Content-Length: 0\r\n"
              + "Connection: close\r\n"
              + "\r\n";
    } else if (requestLine.startsWith("CONNECT ")) {
      response =
          "HTTP/1.1 502 Bad Gateway\r\n"
              + "Content-Length: 0\r\n"
              + "Connection: close\r\n"
              + "\r\n";
    } else {
      response =
          "HTTP/1.1 200 OK\r\n" + "Content-Length: 2\r\n" + "Connection: close\r\n" + "\r\n" + "ok";
    }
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
