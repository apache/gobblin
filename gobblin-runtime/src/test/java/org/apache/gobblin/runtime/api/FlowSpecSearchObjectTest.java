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

package org.apache.gobblin.runtime.api;

import java.sql.PreparedStatement;

import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;


public class FlowSpecSearchObjectTest {

  @Test
  public void testPropertyFilterUsesPreparedStatementParameters() throws Exception {
    FlowSpecSearchObject searchObject = FlowSpecSearchObject.builder()
        .flowGroup("fg1")
        .propertyFilter("key=val'test,existingKey")
        .start(5)
        .count(10)
        .build();

    String sql = searchObject.augmentBaseGetStatement("SELECT * FROM gobblin_flow_spec WHERE ");
    Assert.assertEquals(sql,
        "SELECT * FROM gobblin_flow_spec WHERE flow_group = ? AND JSON_EXTRACT(spec_json, ?) LIKE ? "
            + "AND JSON_EXTRACT(spec_json, ?) IS NOT NULL ORDER BY spec_uri ASC LIMIT ?  OFFSET ?");

    PreparedStatement ps = Mockito.mock(PreparedStatement.class);
    searchObject.completePreparedStatement(ps);

    Mockito.verify(ps).setString(1, "fg1");
    Mockito.verify(ps).setString(2, "$.configAsProperties.\"key\"");
    Mockito.verify(ps).setString(3, "%val'test%");
    Mockito.verify(ps).setString(4, "$.configAsProperties.\"existingKey\"");
    Mockito.verify(ps).setInt(5, 10);
    Mockito.verify(ps).setInt(6, 5);
    Mockito.verifyNoMoreInteractions(ps);
  }

  @Test
  public void testModifiedTimestampParameterBinding() throws Exception {
    FlowSpecSearchObject searchObject = FlowSpecSearchObject.builder()
        .schedule("0 0 * * * ?")
        .modifiedTimestamp("2026-01-01 00:00:00")
        .isRunImmediately(true)
        .build();

    String sql = searchObject.augmentBaseGetStatement("SELECT * FROM gobblin_flow_spec WHERE ");
    Assert.assertEquals(sql,
        "SELECT * FROM gobblin_flow_spec WHERE schedule = ? AND modified_time = ? AND isRunImmediately = ?");

    PreparedStatement ps = Mockito.mock(PreparedStatement.class);
    searchObject.completePreparedStatement(ps);

    Mockito.verify(ps).setString(1, "0 0 * * * ?");
    Mockito.verify(ps).setString(2, "2026-01-01 00:00:00");
    Mockito.verify(ps).setBoolean(3, true);
    Mockito.verifyNoMoreInteractions(ps);
  }
}
