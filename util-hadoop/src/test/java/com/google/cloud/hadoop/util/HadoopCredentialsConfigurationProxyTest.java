/*
 * Copyright 2026 Google LLC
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

import static com.github.stefanbirkner.systemlambda.SystemLambda.withEnvironmentVariable;
import static com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AUTHENTICATION_TYPE_SUFFIX;
import static com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.PROXY_ADDRESS_SUFFIX;
import static com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.SERVICE_ACCOUNT_JSON_KEYFILE_SUFFIX;
import static com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.TOKEN_SERVER_URL_SUFFIX;
import static com.google.common.truth.Truth.assertThat;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.github.stefanbirkner.systemlambda.SystemLambda.WithEnvironmentVariables;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.hadoop.util.HadoopCredentialsConfiguration.AuthenticationType;
import com.google.common.io.Resources;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.hadoop.conf.Configuration;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Tests which token requests of {@link HadoopCredentialsConfiguration} credentials go through the
 * configured proxy. The proxy and the metadata server are local fake servers.
 */
@RunWith(JUnit4.class)
public class HadoopCredentialsConfigurationProxyTest {

  private static final String LOCAL_ADDRESS = "127.0.0.1";
  private static final String METADATA_SERVER_TOKEN_PATH =
      "/computeMetadata/v1/instance/service-accounts/default/token";
  private static final String PROXY_TOKEN = "token-from-proxy";
  private static final String METADATA_SERVER_TOKEN = "token-from-metadata-server";

  @Rule public final TemporaryFolder emptyGcloudConfigDir = new TemporaryFolder();

  private final List<String> proxyRequestPaths = new CopyOnWriteArrayList<>();
  private final List<String> metadataServerRequestPaths = new CopyOnWriteArrayList<>();

  private HttpServer proxy;
  private HttpServer metadataServer;
  private Configuration configuration;

  @Before
  public void setUp() throws IOException {
    proxy = startFakeTokenServer(PROXY_TOKEN, proxyRequestPaths);
    metadataServer = startFakeTokenServer(METADATA_SERVER_TOKEN, metadataServerRequestPaths);
    configuration = new Configuration();
    configuration.set(getConfigKey(PROXY_ADDRESS_SUFFIX), getAddress(proxy));
  }

  @After
  public void tearDown() {
    proxy.stop(/* delay= */ 0);
    metadataServer.stop(/* delay= */ 0);
  }

  @Test
  public void computeEngine_tokenRequestDoesNotGoThroughProxy() throws Exception {
    configuration.setEnum(
        getConfigKey(AUTHENTICATION_TYPE_SUFFIX), AuthenticationType.COMPUTE_ENGINE);

    GoogleCredentials credentials = withFakeMetadataServer().execute(this::getRefreshedCredentials);

    assertThat(credentials.getAccessToken().getTokenValue()).isEqualTo(METADATA_SERVER_TOKEN);
    assertThat(metadataServerRequestPaths).contains(METADATA_SERVER_TOKEN_PATH);
    assertThat(proxyRequestPaths).isEmpty();
  }

  @Test
  public void applicationDefault_computeEngineTokenRequestDoesNotGoThroughProxy() throws Exception {
    configuration.setEnum(
        getConfigKey(AUTHENTICATION_TYPE_SUFFIX), AuthenticationType.APPLICATION_DEFAULT);

    GoogleCredentials credentials =
        withFakeMetadataServer()
            .and("GOOGLE_APPLICATION_CREDENTIALS", null)
            .and("CLOUDSDK_CONFIG", emptyGcloudConfigDir.getRoot().getPath())
            .and("DEVSHELL_CLIENT_PORT", null)
            .and("NO_GCE_CHECK", null)
            .execute(this::getRefreshedCredentials);

    assertThat(credentials.getAccessToken().getTokenValue()).isEqualTo(METADATA_SERVER_TOKEN);
    assertThat(metadataServerRequestPaths).contains(METADATA_SERVER_TOKEN_PATH);
    // Only the Compute Engine detection of the Application Default Credentials uses the proxy.
    assertThat(proxyRequestPaths).doesNotContain(METADATA_SERVER_TOKEN_PATH);
  }

  @Test
  public void serviceAccountKeyFile_tokenRequestGoesThroughProxy() throws Exception {
    configuration.setEnum(
        getConfigKey(AUTHENTICATION_TYPE_SUFFIX), AuthenticationType.SERVICE_ACCOUNT_JSON_KEYFILE);
    configuration.set(
        getConfigKey(SERVICE_ACCOUNT_JSON_KEYFILE_SUFFIX),
        Paths.get(Resources.getResource("test-credentials.json").toURI()).toString());
    configuration.set(getConfigKey(TOKEN_SERVER_URL_SUFFIX), "http://token-server.invalid/token");

    GoogleCredentials credentials = getRefreshedCredentials();

    assertThat(credentials.getAccessToken().getTokenValue()).isEqualTo(PROXY_TOKEN);
    assertThat(proxyRequestPaths).containsExactly("/token");
  }

  private GoogleCredentials getRefreshedCredentials() throws IOException {
    GoogleCredentials credentials = HadoopCredentialsConfiguration.getCredentials(configuration);
    credentials.refresh();
    return credentials;
  }

  private WithEnvironmentVariables withFakeMetadataServer() {
    return withEnvironmentVariable("GCE_METADATA_HOST", getAddress(metadataServer));
  }

  private static String getConfigKey(HadoopConfigurationProperty<?> suffixProperty) {
    return HadoopCredentialsConfiguration.BASE_KEY_PREFIX + suffixProperty.getKey();
  }

  private static String getAddress(HttpServer server) {
    return LOCAL_ADDRESS + ":" + server.getAddress().getPort();
  }

  /** Starts a server that records the path of every request and answers it with a token. */
  private static HttpServer startFakeTokenServer(String token, List<String> requestPaths)
      throws IOException {
    byte[] tokenResponse =
        String.format(
                "{\"access_token\": \"%s\", \"expires_in\": 3600, \"token_type\": \"Bearer\"}",
                token)
            .getBytes(UTF_8);
    HttpServer server =
        HttpServer.create(new InetSocketAddress(LOCAL_ADDRESS, /* port= */ 0), /* backlog= */ 0);
    server.createContext(
        "/",
        exchange -> {
          requestPaths.add(exchange.getRequestURI().getPath());
          exchange.getResponseHeaders().add("Metadata-Flavor", "Google");
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(/* rCode= */ 200, tokenResponse.length);
          try (OutputStream responseBody = exchange.getResponseBody()) {
            responseBody.write(tokenResponse);
          }
        });
    server.start();
    return server;
  }
}
