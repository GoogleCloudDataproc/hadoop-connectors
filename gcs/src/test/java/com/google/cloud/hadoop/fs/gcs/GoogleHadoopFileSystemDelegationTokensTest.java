/*
 * Copyright 2019 Google LLC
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

package com.google.cloud.hadoop.fs.gcs;

import static com.google.cloud.hadoop.fs.gcs.GhfsStatistic.DELEGATION_TOKENS_ISSUED;
import static com.google.cloud.hadoop.fs.gcs.GhfsStatistic.INVOCATION_GET_DELEGATION_TOKEN;
import static com.google.common.truth.Truth.assertThat;
import static com.google.common.truth.Truth.assertWithMessage;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertThrows;

import com.google.cloud.hadoop.fs.gcs.auth.AbstractDelegationTokenBinding;
import com.google.cloud.hadoop.fs.gcs.auth.DelegationTokenIOException;
import com.google.cloud.hadoop.fs.gcs.auth.GcsDelegationTokens;
import com.google.cloud.hadoop.fs.gcs.auth.TestDelegationTokenBindingImpl;
import com.google.cloud.hadoop.fs.gcs.auth.TestTokenIdentifierImpl;
import com.google.cloud.hadoop.util.AccessTokenProvider;
import com.google.common.base.Throwables;
import java.io.DataOutput;
import java.io.IOException;
import java.net.URI;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StorageStatistics;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.Token;
import org.apache.hadoop.security.token.TokenIdentifier;
import org.apache.hadoop.security.token.delegation.web.DelegationTokenIdentifier;
import org.apache.hadoop.service.ServiceStateException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for GoogleHadoopFileSystemDelegationTokens class. */
@RunWith(JUnit4.class)
public class GoogleHadoopFileSystemDelegationTokensTest {

  /** Verifies that a configured delegation token binding is correctly loaded and employed */
  @Test
  public void testDelegationTokenBinding() throws IOException {
    URI initUri = new Path("gs://test/").toUri();
    Text expectedKind = TestTokenIdentifierImpl.KIND;

    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();
    fs.initialize(initUri, loadConfig());

    // Request a delegation token
    Token<?> dt = fs.getDelegationToken(null);
    assertWithMessage("Expected a delegation token").that(dt).isNotNull();
    assertWithMessage("Unexpected delegation token service")
        .that(dt.getService().toString())
        .isEqualTo("gs://test/");
    assertWithMessage("Unexpected delegation token kind")
        .that(dt.getKind())
        .isEqualTo(expectedKind);

    // Validate the associated identifier
    TokenIdentifier decoded = dt.decodeIdentifier();
    assertWithMessage("Failed to decode token identifier").that(decoded).isNotNull();
    assertWithMessage("Unexpected delegation token identifier type")
        .that(decoded)
        .isInstanceOf(TestTokenIdentifierImpl.class);

    DelegationTokenIdentifier identifier = (DelegationTokenIdentifier) decoded;
    assertWithMessage("Unexpected delegation token identifier kind")
        .that(identifier.getKind())
        .isEqualTo(expectedKind);
  }

  @Test
  public void testTokensInitializationWhenConfigurationIsMissing_throwsRuntimeException()
      throws IOException {
    Configuration config = new Configuration();
    GcsDelegationTokens delegationTokens = new GcsDelegationTokens();

    assertThrows(IllegalStateException.class, () -> delegationTokens.init(config));
  }

  @Test
  public void testTokensInitializationWhenFsIsMissing_throwsRuntimeException() throws IOException {
    Configuration config = new Configuration();
    config.setClass(
        "fs.gs.delegation.token.binding",
        TestDelegationTokenBindingImpl.class,
        AbstractDelegationTokenBinding.class);

    GcsDelegationTokens delegationTokens = new GcsDelegationTokens();

    assertThrows(RuntimeException.class, () -> delegationTokens.init(config));
  }

  @Test
  public void testAccessTokensProvidersValidation() throws IOException {
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();
    fs.initialize(new Path("gs://test/").toUri(), loadConfig());

    Token<?> dt = fs.getDelegationToken("current-user");
    assertThrows(
        "GCP Delegation tokens has already been bound/deployed",
        IllegalStateException.class,
        () -> fs.delegationTokens.bindToAnyDelegationToken());

    Token<DelegationTokenIdentifier> boundDT = fs.delegationTokens.getBoundDT();
    assertThrows(
        "GCP Delegation tokens has already been bound/deployed",
        IllegalStateException.class,
        () -> fs.delegationTokens.bindToDelegationToken(boundDT));

    Token<?> dt1 = fs.getDelegationToken("current-user");
    assertWithMessage("Tokens should be the same").that(dt1).isEqualTo(dt);
  }

  @Test
  public void testTokenAuthValue() throws IOException {
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();
    fs.initialize(new Path("gs://test/").toUri(), loadConfig());

    AccessTokenProvider tokenProvider = fs.delegationTokens.getAccessTokenProvider();
    AccessTokenProvider.AccessToken token = tokenProvider.getAccessToken();

    assertThat(token.getToken()).isEqualTo("qWDAWFA3WWFAWFAWFAW3FAWF3AWF3WFAF33GR5G5");
  }

  @Test
  public void testDelegationTokenStatistics() throws IOException {
    GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();
    StorageStatistics stats = TestUtils.getStorageStatistics();
    fs.initialize(new Path("gs://test/").toUri(), loadConfig());

    Token<?> dt = fs.getDelegationToken("current-user");

    assertThat(fs.getIOStatistics().counters().get(INVOCATION_GET_DELEGATION_TOKEN.getSymbol()))
        .isEqualTo(1);
    assertThat(fs.getIOStatistics().counters().get(DELEGATION_TOKENS_ISSUED.getSymbol()))
        .isEqualTo(1);

    TestUtils.verifyCounter(
        (GhfsGlobalStorageStatistics) stats, INVOCATION_GET_DELEGATION_TOKEN, 1);
    fs.close();
  }

  private static final String SECRET_SENTINEL = "SECRET-SESSION-CREDENTIAL";
  private static final byte[] SECRET_BYTES = SECRET_SENTINEL.getBytes(UTF_8);
  private static final byte[] DUMMY_PASSWORD = "not-a-password".getBytes(UTF_8);
  private static final Text UNREGISTERED_KIND = new Text("GCPDelegationToken/Unregistered");
  private static final String SAFE_IDENTIFIER_SUMMARY = "safe-identifier-summary";

  @Test
  public void extractIdentifier_unregisteredKind_doesNotLeakIdentifierBytes() {
    Text service = new Text("gs://test-bucket/");
    Token<DelegationTokenIdentifier> token =
        new Token<>(SECRET_BYTES, DUMMY_PASSWORD, UNREGISTERED_KIND, service);
    String secretHex = toSpaceSeparatedHex(SECRET_BYTES);
    assertThat(token.toString()).contains(secretHex);

    DelegationTokenIOException thrown =
        assertThrows(
            DelegationTokenIOException.class, () -> GcsDelegationTokens.extractIdentifier(token));

    assertThat(thrown)
        .hasMessageThat()
        .isEqualTo(
            "Failed to unmarshall token of kind GCPDelegationToken/Unregistered for service"
                + " gs://test-bucket/: no TokenIdentifier implementation could be loaded for this"
                + " kind");
    assertDoesNotContainSecret(thrown.getMessage(), secretHex);
  }

  @Test
  public void extractIdentifier_nullKindAndService_doesNotThrowNpeOrLeakIdentifierBytes() {
    Token<DelegationTokenIdentifier> token =
        new Token<>(SECRET_BYTES, DUMMY_PASSWORD, UNREGISTERED_KIND, new Text("gs://test-bucket/"));
    token.setKind(null);
    token.setService(null);
    String secretHex = toSpaceSeparatedHex(SECRET_BYTES);

    DelegationTokenIOException thrown =
        assertThrows(
            DelegationTokenIOException.class, () -> GcsDelegationTokens.extractIdentifier(token));

    assertThat(thrown)
        .hasMessageThat()
        .isEqualTo(
            "Failed to unmarshall token of kind null for service null: no TokenIdentifier"
                + " implementation could be loaded for this kind");
    assertDoesNotContainSecret(thrown.getMessage(), secretHex);
  }

  @Test
  public void extractIdentifier_nullToken_throwsIllegalArgumentException() {
    IllegalArgumentException thrown =
        assertThrows(
            IllegalArgumentException.class, () -> GcsDelegationTokens.extractIdentifier(null));
    assertThat(thrown).hasMessageThat().isEqualTo("null token");
  }

  @Test
  public void extractIdentifier_registeredKind_returnsDecodedIdentifier() throws IOException {
    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem()) {
      fs.initialize(new Path("gs://test/").toUri(), loadConfig());
      Token<DelegationTokenIdentifier> token = fs.delegationTokens.getBoundOrNewDT(null);

      DelegationTokenIdentifier identifier = GcsDelegationTokens.extractIdentifier(token);

      assertThat(identifier).isInstanceOf(TestTokenIdentifierImpl.class);
      assertThat(identifier.getKind()).isEqualTo(TestTokenIdentifierImpl.KIND);
    }
  }

  @Test
  public void initialize_unregisteredTokenInCredentials_doesNotLeakIdentifierBytesInCauseChain()
      throws Exception {
    URI initUri = new Path("gs://test/").toUri();
    Text service = new Text("gs://test/");
    Token<DelegationTokenIdentifier> token =
        new Token<>(SECRET_BYTES, DUMMY_PASSWORD, UNREGISTERED_KIND, service);
    String secretHex = toSpaceSeparatedHex(SECRET_BYTES);
    assertThat(token.toString()).contains(secretHex);

    UserGroupInformation ugi = UserGroupInformation.createRemoteUser("dt-test-user");
    ugi.addToken(service, token);
    Configuration config = loadConfigForBinding(UnregisteredDelegationTokenBinding.class);

    ServiceStateException thrown =
        ugi.doAs(
            (PrivilegedExceptionAction<ServiceStateException>)
                () -> {
                  try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem()) {
                    return assertThrows(
                        ServiceStateException.class, () -> fs.initialize(initUri, config));
                  }
                });

    assertThat(Throwables.getRootCause(thrown)).isInstanceOf(DelegationTokenIOException.class);
    for (Throwable current = thrown; current != null; current = current.getCause()) {
      if (current.getMessage() != null) {
        assertDoesNotContainSecret(current.getMessage(), secretHex);
      }
      assertDoesNotContainSecret(current.toString(), secretHex);
    }
  }

  @Test
  public void createAndGetDelegationToken_finestLogging_doesNotLogRawToken() throws IOException {
    URI initUri = new Path("gs://test/").toUri();
    Configuration config = loadConfigForBinding(UnregisteredDelegationTokenBinding.class);
    String secretHex = toSpaceSeparatedHex(SECRET_BYTES);

    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();
        LogCapture bindingLogs = LogCapture.capture(AbstractDelegationTokenBinding.class);
        LogCapture fsLogs = LogCapture.capture(GoogleHadoopFileSystem.class)) {
      fs.initialize(initUri, config);
      Token<?> token = fs.getDelegationToken("renewer");

      assertThat(token.toString()).contains(secretHex);
      assertThat(bindingLogs.messages)
          .contains(
              "Created token of kind GCPDelegationToken/Unregistered for service gs://test/ with"
                  + " token identifier safe-identifier-summary");
      for (String message : bindingLogs.messages) {
        assertDoesNotContainSecret(message, secretHex);
      }
      assertThat(fsLogs.messages)
          .contains(
              "getDelegationToken(renewer: renewer): kind=GCPDelegationToken/Unregistered,"
                  + " service=gs://test/");
      for (String message : fsLogs.messages) {
        assertDoesNotContainSecret(message, secretHex);
      }
    }
  }

  @Test
  public void getDelegationToken_withoutBinding_logsNullAtFiner() throws IOException {
    URI initUri = new Path("gs://test/").toUri();
    Configuration config = new Configuration();
    config.set("fs.gs.project.id", "test_project");
    config.setBoolean("fs.gs.lazy.init.enable", true);

    try (GoogleHadoopFileSystem fs = new GoogleHadoopFileSystem();
        LogCapture fsLogs = LogCapture.capture(GoogleHadoopFileSystem.class)) {
      fs.initialize(initUri, config);

      assertThat(fs.getDelegationToken("renewer")).isNull();
      assertThat(fsLogs.messages).contains("getDelegationToken(renewer: renewer): null");
    }
  }

  private static void assertDoesNotContainSecret(String text, String spaceSeparatedHex) {
    assertThat(text).doesNotContain(SECRET_SENTINEL);
    assertThat(text).doesNotContain(spaceSeparatedHex);
    assertThat(text).doesNotContain(spaceSeparatedHex.replace(" ", ""));
    assertThat(text).doesNotContain("Ident:");
  }

  private static String toSpaceSeparatedHex(byte[] bytes) {
    StringBuilder builder = new StringBuilder();
    for (int i = 0; i < bytes.length; i++) {
      if (i > 0) {
        builder.append(' ');
      }
      builder.append(String.format("%02x", bytes[i] & 0xff));
    }
    return builder.toString();
  }

  private Configuration loadConfig() {
    return loadConfigForBinding(TestDelegationTokenBindingImpl.class);
  }

  private Configuration loadConfigForBinding(
      Class<? extends AbstractDelegationTokenBinding> bindingClass) {
    Configuration config = new Configuration();

    config.set("fs.gs.project.id", "test_project");
    config.setLong("fs.gs.block.size", 1024);

    // Token binding config
    config.setClass(
        "fs.gs.delegation.token.binding", bindingClass, AbstractDelegationTokenBinding.class);
    config.set(
        TestDelegationTokenBindingImpl.TestAccessTokenProviderImpl.TOKEN_CONFIG_PROPERTY_NAME,
        "qWDAWFA3WWFAWFAWFAW3FAWF3AWF3WFAF33GR5G5"); // Bogus auth token

    return config;
  }

  public static final class UnregisteredDelegationTokenBinding
      extends AbstractDelegationTokenBinding {

    public UnregisteredDelegationTokenBinding() {
      super(UNREGISTERED_KIND);
    }

    @Override
    public AccessTokenProvider deployUnbonded() {
      return new TestDelegationTokenBindingImpl.TestAccessTokenProviderImpl();
    }

    @Override
    public AccessTokenProvider bindToTokenIdentifier(
        DelegationTokenIdentifier retrievedIdentifier) {
      return deployUnbonded();
    }

    @Override
    public DelegationTokenIdentifier createTokenIdentifier(Text renewer) {
      return new UnregisteredTokenIdentifier(renewer);
    }

    @Override
    public DelegationTokenIdentifier createTokenIdentifier() {
      return new UnregisteredTokenIdentifier(null);
    }

    @Override
    public DelegationTokenIdentifier createEmptyIdentifier() {
      return new UnregisteredTokenIdentifier(null);
    }
  }

  private static final class UnregisteredTokenIdentifier extends DelegationTokenIdentifier {

    UnregisteredTokenIdentifier(Text renewer) {
      super(UNREGISTERED_KIND, new Text("owner"), renewer, null);
    }

    @Override
    public void write(DataOutput out) throws IOException {
      super.write(out);
      out.write(SECRET_BYTES);
    }

    @Override
    public String toString() {
      return SAFE_IDENTIFIER_SUMMARY;
    }
  }

  private static final class LogCapture implements AutoCloseable {
    private final Logger logger;
    private final Handler handler;
    private final Level previousLevel;
    private final boolean previousUseParentHandlers;
    private final List<String> messages = new ArrayList<>();

    private LogCapture(Class<?> targetClass) {
      this.logger = Logger.getLogger(targetClass.getName());
      this.previousLevel = logger.getLevel();
      this.previousUseParentHandlers = logger.getUseParentHandlers();
      this.handler =
          new Handler() {
            @Override
            public void publish(LogRecord record) {
              if (record.getMessage() != null) {
                messages.add(record.getMessage());
              }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
          };
      logger.setUseParentHandlers(false);
      logger.setLevel(Level.FINEST);
      logger.addHandler(handler);
    }

    static LogCapture capture(Class<?> targetClass) {
      return new LogCapture(targetClass);
    }

    @Override
    public void close() {
      logger.removeHandler(handler);
      logger.setLevel(previousLevel);
      logger.setUseParentHandlers(previousUseParentHandlers);
    }
  }
}
