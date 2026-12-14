<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one or more
  ~ contributor license agreements.  See the NOTICE file distributed with
  ~ this work for additional information regarding copyright ownership.
  ~ The ASF licenses this file to You under the Apache License, Version 2.0
  ~ (the "License"); you may not use this file except in compliance with
  ~ the License.  You may obtain a copy of the License at
  ~
  ~    http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing, software
  ~ distributed under the License is distributed on an "AS IS" BASIS,
  ~ WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  ~ See the License for the specific language governing permissions and
  ~ limitations under the License.
  -->

# Security Policy

## Reporting a Vulnerability

If you believe you have found a security vulnerability in Apache Gobblin, **please do not open a public GitHub issue, pull request, or Jira ticket**.

Report it privately to the Apache Security Team:

- **Email:** [security@apache.org](mailto:security@apache.org)
- **Process:** [ASF Security Vulnerability Handling Process](https://www.apache.org/security/)

## Supported Versions

Security fixes are applied to `master` and the latest released minor version. Older releases are not actively maintained.

## Security Model

Apache Gobblin (including Gobblin-as-a-Service / GaaS) is designed for internal enterprise networks, not direct exposure to the public internet.

### Deployment Assumptions
- **Network & Auth:** Operators are responsible for network isolation, TLS, and authentication. Default development settings (such as `NoopRequesterService`) are not intended for untrusted environments.
- **No Code Sandboxing:** Like other distributed data engines (such as Apache Flink and Apache Spark), Gobblin does not sandbox user-supplied job code, JARs, or custom plugins.

### Trust Boundaries
- **Operators & Flow/Job Authors (Trusted):** Administrators, CI pipelines, and internal users permitted to author or modify flows/jobs, manage server configs/stores, or publish to internal control-plane messaging topics (such as Kafka job-spec topics) are trusted control-plane actors. Features such as `GroupOwnershipService` are intended for organizational ownership and preventing accidental cross-team edits rather than isolating mutually untrusted tenants. Issues requiring flow-author or operator privileges are treated as hardening rather than security vulnerabilities.
- **Read-Only API Callers & Network Attackers (In-Scope Boundary):** Unauthorized data disclosure, query injection, or authentication/TLS verification bypasses reachable by read-only API callers or network attackers are in scope as security vulnerabilities.
