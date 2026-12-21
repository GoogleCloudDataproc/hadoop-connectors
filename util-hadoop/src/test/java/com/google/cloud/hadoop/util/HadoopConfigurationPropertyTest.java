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

package com.google.cloud.hadoop.util;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.hadoop.util.testing.logging.ExpectedLogMessages;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.util.Collection;
import java.util.Map;
import java.util.logging.Level;
import org.apache.hadoop.conf.Configuration;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class HadoopConfigurationPropertyTest {

  @Rule
  public final ExpectedLogMessages logged =
      ExpectedLogMessages.forLogger(HadoopConfigurationProperty.class);

  @Test
  public void propertyCreation_withNullDeprecationKey() {
    logged.setMinimumLevel(Level.FINE);

    HadoopConfigurationProperty<Integer> newKeyWithoutDeprecatedKey =
        new HadoopConfigurationProperty<>("actual.key", 0, (String[]) null);

    assertThat(newKeyWithoutDeprecatedKey.getDefault()).isEqualTo(0);
  }

  @Test
  public void getStringCollection_withCollectionProperty() {
    logged.setMinimumLevel(Level.FINE);

    Configuration config = new Configuration();

    HadoopConfigurationProperty<Collection<String>> configKey =
        new HadoopConfigurationProperty<>("collection.key", ImmutableList.of("key1", "key2"));

    assertThat(configKey.getStringCollection(config)).containsExactly("key1", "key2").inOrder();

    logged.expect("collection.key = \\[key1, key2\\]");
  }

  @Test
  public void getStringCollection_withNonCollectionProperties() {
    logged.setMinimumLevel(Level.FINE);

    Configuration config = new Configuration();

    HadoopConfigurationProperty<String> stringKey =
        new HadoopConfigurationProperty<>("actual.key", "default-string");
    HadoopConfigurationProperty<Integer> integerKey =
        new HadoopConfigurationProperty<>("actual.key", 1);

    assertThrows(IllegalStateException.class, () -> stringKey.getStringCollection(config));
    assertThrows(IllegalStateException.class, () -> integerKey.getStringCollection(config));
  }

  @Test
  public void getPassword_defaultValue() {
    logged.setMinimumLevel(Level.FINE);

    Configuration config = new Configuration();

    HadoopConfigurationProperty<String> configKey =
        new HadoopConfigurationProperty<>("secret.key", "default-secret");

    assertThat(configKey.getPassword(config).value()).isEqualTo("default-secret");

    logged.expect("secret.key = <redacted>");
  }

  @Test
  public void getPassword_customValue() {
    logged.setMinimumLevel(Level.FINE);

    Configuration config = new Configuration();
    config.set("secret.key", "custom-secret");

    HadoopConfigurationProperty<String> configKey =
        new HadoopConfigurationProperty<>("secret.key", "default-secret");

    assertThat(configKey.getPassword(config).value()).isEqualTo("custom-secret");

    logged.expect("secret.key = <redacted>");
  }

  @Test
  public void getPropsWithPrefix_logsNamesWithoutValues() {
    logged.setMinimumLevel(Level.FINE);

    Configuration config = new Configuration();
    config.set("fs.gs.storage.http.headers.x-fake-token", "fake-header-value");

    HadoopConfigurationProperty<Map<String, String>> configKey =
        new HadoopConfigurationProperty<>("fs.gs.storage.http.headers.", ImmutableMap.of());

    assertThat(configKey.getPropsWithPrefix(config))
        .containsExactly("x-fake-token", "fake-header-value");

    logged.expect("^FINE: fs\\.gs\\.storage\\.http\\.headers\\. = \\[x-fake-token\\]$");
  }

  @Test
  public void get_proxyAddressWithUserInfo_logsHostAndPortWithoutUserInfo() {
    logged.setMinimumLevel(Level.FINE);

    Configuration config = new Configuration();
    config.set("fs.gs.proxy.address", "fake-user:fake-password@proxy-host:8080");

    HadoopConfigurationProperty<String> configKey =
        new HadoopConfigurationProperty<>("fs.gs.proxy.address");

    assertThat(configKey.get(config, config::get))
        .isEqualTo("fake-user:fake-password@proxy-host:8080");

    logged.expect("^FINE: fs\\.gs\\.proxy\\.address = <redacted>@proxy-host:8080$");
  }

  @Test
  public void get_urlWithUserInfo_logsUrlWithoutUserInfo() {
    logged.setMinimumLevel(Level.FINE);

    Configuration config = new Configuration();
    config.set(
        "fs.gs.token.server.url", "https://fake-user:fake-p@ss/word@token-host:8443/token?a=b");

    HadoopConfigurationProperty<String> configKey =
        new HadoopConfigurationProperty<>("fs.gs.token.server.url");

    assertThat(configKey.get(config, config::get))
        .isEqualTo("https://fake-user:fake-p@ss/word@token-host:8443/token?a=b");

    logged.expect(
        "^FINE: fs\\.gs\\.token\\.server\\.url = https://<redacted>@token-host:8443/token\\?a=b$");
  }

  @Test
  public void get_valuesWithoutUserInfo_logsValues() {
    logged.setMinimumLevel(Level.FINE);

    Configuration config = new Configuration();
    config.set("fs.gs.storage.root.url", "https://storage-host:8443/");
    config.set("fs.gs.proxy.address", "proxy-host:8080");
    config.set("service.account", "fake-account@fake-project.iam.gserviceaccount.com");

    assertThat(getString(config, "fs.gs.storage.root.url")).isEqualTo("https://storage-host:8443/");
    assertThat(getString(config, "fs.gs.proxy.address")).isEqualTo("proxy-host:8080");
    assertThat(getString(config, "service.account"))
        .isEqualTo("fake-account@fake-project.iam.gserviceaccount.com");

    logged.expect("^FINE: fs\\.gs\\.storage\\.root\\.url = https://storage-host:8443/$");
    logged.expect("^FINE: fs\\.gs\\.proxy\\.address = proxy-host:8080$");
    logged.expect(
        "^FINE: service\\.account = fake-account@fake-project\\.iam\\.gserviceaccount\\.com$");
  }

  private static String getString(Configuration config, String key) {
    return new HadoopConfigurationProperty<String>(key).get(config, config::get);
  }
}
