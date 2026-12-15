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

import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.cloud.hadoop.util.HttpTransportFactory.CustomSslSocketFactory;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.net.Authenticator;
import java.net.InetAddress;
import java.net.PasswordAuthentication;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.security.GeneralSecurityException;
import java.time.Duration;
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
}
