/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.gobblin.util;

import java.util.HashMap;
import java.util.Map;

import javax.net.SocketFactory;

import org.testng.Assert;
import org.testng.annotations.Test;

import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;


public class LdapUtilsTest {

  private Config baseLdapConfig() {
    Map<String, Object> props = new HashMap<>();
    props.put(LdapUtils.LDAP_HOST_KEY, "ldap.example.com");
    props.put(LdapUtils.LDAP_PORT_KEY, "636");
    props.put(LdapUtils.LDAP_USER_KEY, "testuser");
    props.put(LdapUtils.LDAP_PASSWORD_KEY, "testpass");
    props.put(LdapUtils.LDAP_BASE_DN_KEY, "dc=example,dc=com");
    return ConfigFactory.parseMap(props);
  }

  @Test
  public void testDefaultTrustManagerEnabled() {
    LdapUtils ldapUtils = new LdapUtils(baseLdapConfig());
    Assert.assertTrue(ldapUtils.isUseSecureTrustManager());
  }

  @Test
  public void testSecureTrustManagerExplicitDisable() {
    Config config = ConfigFactory.parseString(LdapUtils.LDAP_USE_SECURE_TRUSTMANAGER + " = false")
        .withFallback(baseLdapConfig());
    LdapUtils ldapUtils = new LdapUtils(config);
    Assert.assertFalse(ldapUtils.isUseSecureTrustManager());
  }

  @Test
  public void testTrustManagerSecureSocketFactoryInitializes() {
    SocketFactory factory = TrustManagerSecureSocketFactory.getDefault();
    Assert.assertTrue(factory instanceof TrustManagerSecureSocketFactory);
    TrustManagerSecureSocketFactory secureFactory = (TrustManagerSecureSocketFactory) factory;
    Assert.assertTrue(secureFactory.getDefaultCipherSuites().length > 0);
  }
}
